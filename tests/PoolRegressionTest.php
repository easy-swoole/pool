<?php

namespace EasySwoole\Pool\Tests;

use EasySwoole\Pool\AbstractPool;
use EasySwoole\Pool\Config;
use EasySwoole\Pool\ObjectInterface;
use PHPUnit\Framework\TestCase;
use Swoole\Coroutine;
use Swoole\Coroutine\Channel;

class RegressionObject implements ObjectInterface
{
    public int $gcCount = 0;
    public int $checkCount = 0;
    public $checkCallback = null;
    public ?\Closure $beforeUseCallback = null;
    public ?\Closure $restoreCallback = null;

    public function gc() { $this->gcCount++; }
    public function objectRestore()
    {
        ($this->restoreCallback)?->__invoke();
    }

    public function beforeUse(): bool
    {
        ($this->beforeUseCallback)?->__invoke();
        return true;
    }
    public function intervalCheck(): bool
    {
        $this->checkCount++;
        return $this->checkCallback ? ($this->checkCallback)() : true;
    }
}

class RegressionPool extends AbstractPool
{
    public int $attempts = 0;
    public function checkNow(): void { $this->intervalCheck(); }
    public bool $failNext = false;
    public bool $slow = false;

    protected function createObject(): ObjectInterface
    {
        $this->attempts++;
        if ($this->slow) {
            Coroutine::sleep(0.02);
        }
        if ($this->failNext) {
            $this->failNext = false;
            throw new \RuntimeException('creation failed');
        }
        return new RegressionObject();
    }
}

class PoolRegressionTest extends TestCase
{
    private function pool(int $interval = 10000): RegressionPool
    {
        return new RegressionPool(new Config([
            'minObjectNum' => 0,
            'maxObjectNum' => 2,
            'intervalCheckTime' => $interval,
        ]));
    }

    private function assertPoolCounts(RegressionPool $pool, int $created, int $idle, int $busy): void
    {
        $status = $pool->status();
        $this->assertIsFloat($status['loadAverageTime']);
        unset($status['loadAverageTime']);
        $this->assertSame(['createdNum' => $created, 'idleNum' => $idle, 'busyNum' => $busy], $status);
    }

    public function testStatusDoesNotInitializePool(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool();
            $this->assertSame([
                'createdNum' => 0,
                'idleNum' => 0,
                'busyNum' => 0,
                'loadAverageTime' => 0.0,
            ], $pool->status());
            $this->assertSame(0, $pool->attempts);
            foreach (['poolChannel', 'intervalCheckTimerId', 'loadAverageTimerId'] as $property) {
                $this->assertNull((new \ReflectionProperty(AbstractPool::class, $property))->getValue($pool));
            }
        });
    }

    public function testStatusPreservesBorrowedObjectsAndQueueOrder(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool();
            try {
                $first = $pool->getObj();
                $this->assertPoolCounts($pool, 1, 0, 1);
                $this->assertTrue($pool->recycleObj($first));
                $this->assertPoolCounts($pool, 1, 1, 0);

                $this->assertSame($first, $pool->getObj());
                $second = $pool->getObj();
                $this->assertNotSame($first, $second);
                $this->assertPoolCounts($pool, 2, 0, 2);
                $this->assertTrue($pool->recycleObj($second));

                $this->assertPoolCounts($pool, 2, 1, 1);
                $this->assertSame($pool->status(), $pool->status());
                $this->assertTrue($pool->isPoolObject($first));
                $this->assertFalse($pool->isInPool($first));
                $this->assertTrue($pool->isInPool($second));
                $this->assertTrue($pool->recycleObj($first));

                $this->assertPoolCounts($pool, 2, 2, 0);
                $this->assertSame($second, $pool->getObj());
                $this->assertSame($first, $pool->getObj());
                $this->assertTrue($pool->recycleObj($second));
                $this->assertTrue($pool->recycleObj($first));

                $pool->reset();
                $this->assertPoolCounts($pool, 0, 0, 0);
                $next = $pool->getObj();
                $this->assertPoolCounts($pool, 1, 0, 1);
                $this->assertTrue($pool->recycleObj($next));
            } finally {
                $pool->destroy();
            }
        });
    }

    public function testStatusCountsSuspendedBorrowCheckAndRestoreAsBusy(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool();
            try {
                $object = $pool->getObj();
                $pool->recycleObj($object);
                $suspend = static function (): void {
                    Coroutine::suspend();
                };
                $object->beforeUseCallback = $suspend;
                $object->restoreCallback = $suspend;
                $borrowed = null;
                $recycled = null;
                $cid = Coroutine::create(function () use ($pool, &$borrowed, &$recycled) {
                    $borrowed = $pool->getObj();
                    $recycled = $pool->recycleObj($borrowed);
                });

                try {
                    $this->assertNull($borrowed);
                    $this->assertPoolCounts($pool, 1, 0, 1);
                } finally {
                    Coroutine::resume($cid);
                }
                try {
                    $this->assertSame($object, $borrowed);
                    $this->assertNull($recycled);
                    $this->assertPoolCounts($pool, 1, 0, 1);
                } finally {
                    Coroutine::resume($cid);
                }
                $this->assertTrue($recycled);
                $this->assertPoolCounts($pool, 1, 1, 0);
            } finally {
                $pool->destroy();
            }
        });
    }

    public function testStatusPreservesLoadAverageWindowAndRounding(): void
    {
        $pool = $this->pool();
        $now = time();
        $waitTimes = new \ReflectionProperty(AbstractPool::class, 'getObjWaitTimeInfo');
        $useTimes = new \ReflectionProperty(AbstractPool::class, 'objectUseTimesInfo');
        $waitTimes->setValue($pool, [$now => 0.012, $now - 1 => 0.04, $now - 15 => 5.0]);
        $useTimes->setValue($pool, [$now - 1 => 2, $now - 15 => 1]);

        // The current bucket has waiting time but no successful borrow.
        $this->assertSame(0.03, $pool->status()['loadAverageTime']);
        $this->assertSame(0.03, $pool->status()['loadAverageTime']);
    }

    public function testConcurrentCreationRespectsCapacity(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool();
            $pool->slow = true;
            $done = new Channel(6);
            $errors = [];
            for ($i = 0; $i < 6; $i++) {
                Coroutine::create(function () use ($pool, $done, &$errors) {
                    try {
                        $object = $pool->getObj(1);
                        Coroutine::sleep(0.02);
                        $pool->recycleObj($object);
                    } catch (\Throwable $error) {
                        $errors[] = $error;
                    } finally {
                        $done->push(true);
                    }
                });
            }
            for ($i = 0; $i < 6; $i++) {
                $this->assertTrue($done->pop(2));
            }
            try {
                $this->assertSame([], $errors);
                $this->assertSame(2, $pool->attempts);
                $this->assertSame(2, $pool->status()['createdNum']);
            } finally {
                $pool->destroy();
            }
        });
    }

    public function testFailedCreationReleasesReservedCapacity(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool();
            try {
                $pool->failNext = true;
                try {
                    $pool->getObj();
                    $this->fail('Expected creation failure');
                } catch (\RuntimeException $error) {
                    $this->assertSame('creation failed', $error->getMessage());
                }
                $this->assertSame(0, $pool->status()['createdNum']);
                $first = $pool->getObj();
                $second = $pool->getObj();
                $this->assertNotSame($first, $second);
                $pool->recycleObj($first);
                $pool->recycleObj($second);
            } finally {
                $pool->destroy();
            }
        });
    }

    public function testDestroyCollectsIdleObjectsExactlyOnce(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool();
            $object = $pool->getObj();
            $pool->recycleObj($object);
            $pool->destroy();
            $pool->destroy();
            $this->assertSame(1, $object->gcCount);
            $this->assertFalse($pool->isPoolObject($object));
            $this->assertPoolCounts($pool, 0, 0, 0);
            $pool->reset();
            $next = $pool->getObj();
            $pool->recycleObj($next);
            $pool->destroy();
            $this->assertSame(1, $next->gcCount);
        });
    }

    public function testDestroyBeforeInitializationAndWithoutIntervalTimer(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool();
            $pool->destroy();
            $pool->destroy();
            $this->assertSame(0, $pool->status()['createdNum']);
            $pool = $this->pool(0);
            $object = $pool->getObj();
            $pool->recycleObj($object);
            $pool->destroy();
            $this->assertSame(1, $object->gcCount);
        });
    }

    public function testLoadShrinkRemovesObjectRegistration(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool(0);
            try {
                $object = $pool->getObj();
                $pool->recycleObj($object);
                Coroutine::sleep(5.1);
                $this->assertSame(1, $object->gcCount);
                $this->assertFalse($pool->isPoolObject($object));
                $this->assertFalse($pool->isInPool($object));
                $this->assertPoolCounts($pool, 0, 0, 0);
                $this->assertFalse($pool->recycleObj($object));
                $next = $pool->getObj();
                $this->assertNotSame($object, $next);
                $pool->recycleObj($next);
            } finally {
                $pool->destroy();
            }
            $this->assertSame(1, $object->gcCount);
        });
    }

    public function testTimeoutOnlyStatisticsDoNotEmitWarnings(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool(0);
            $first = $pool->getObj();
            $second = $pool->getObj();
            try {
                // Keep successful borrows in an earlier second than the timeout.
                Coroutine::sleep(1.1);
                try {
                    $pool->getObj(0.001);
                    $this->fail('Expected pool exhaustion');
                } catch (\EasySwoole\Pool\Exception\PoolEmpty $error) {
                    $this->assertInstanceOf(\EasySwoole\Pool\Exception\PoolEmpty::class, $error);
                }
                set_error_handler(function ($severity, $message, $file, $line) {
                    throw new \ErrorException($message, 0, $severity, $file, $line);
                });
                try {
                    $status = $pool->status();
                    $this->assertSame(2, $status['createdNum']);
                    $this->assertGreaterThanOrEqual(0, $status['loadAverageTime']);
                    $this->assertSame($status, $pool->status());
                } finally {
                    restore_error_handler();
                }
            } finally {
                $pool->recycleObj($first);
                $pool->recycleObj($second);
                $pool->destroy();
            }
        });
    }

    public function testHealthChecksAreBoundedAndRotate(): void
    {
        Coroutine\run(function () {
            $pool = new RegressionPool(new Config([
                'minObjectNum' => 0, 'maxObjectNum' => 5,
                'intervalCheckTime' => 0, 'intervalCheckBatchSize' => 2,
            ]));
            $objects = [];
            try {
                for ($i = 0; $i < 4; $i++) { $objects[] = $pool->getObj(); }
                foreach ($objects as $object) { $pool->recycleObj($object); }
                $pool->checkNow();
                $this->assertSame([1, 1, 0, 0], array_column($objects, 'checkCount'));
                $pool->checkNow();
                $this->assertSame([1, 1, 1, 1], array_column($objects, 'checkCount'));
                $pool->getConfig()->setIntervalCheckBatchSize(10);
                $pool->checkNow();
                $this->assertSame([2, 2, 2, 2], array_column($objects, 'checkCount'));
            } finally { $pool->destroy(); }
        });
    }

    public function testSlowHealthChecksDoNotOverlap(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool(0);
            $object = $pool->getObj();
            $entered = new Channel(1);
            $release = new Channel(1);
            $done = new Channel(1);
            $object->checkCallback = function () use ($entered, $release) {
                $entered->push(true);
                $release->pop();
                return true;
            };
            $pool->recycleObj($object);
            Coroutine::create(function () use ($pool, $done) {
                try { $pool->checkNow(); } finally { $done->push(true); }
            });
            try {
                $this->assertTrue($entered->pop(1));
                $pool->checkNow();
                $this->assertSame(1, $object->checkCount);
                $this->assertSame(1, $pool->attempts);
            } finally {
                $release->push(true);
                $this->assertTrue($done->pop(1));
                $object->checkCallback = null;
                $pool->checkNow();
                $this->assertSame(2, $object->checkCount);
                $pool->destroy();
            }
        });
    }

    public function testFailedHealthCheckIsCollectedAndGuardReleased(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool(0);
            $object = $pool->getObj();
            $object->checkCallback = function () { throw new \RuntimeException('check failed'); };
            $pool->recycleObj($object);
            set_error_handler(function ($severity, $message) { return true; });
            try { $pool->checkNow(); } finally { restore_error_handler(); }
            try {
                $this->assertSame(1, $object->gcCount);
                $this->assertFalse($pool->isPoolObject($object));
                $next = $pool->getObj();
                $pool->recycleObj($next);
                $pool->checkNow();
                $this->assertSame(1, $next->checkCount);
            } finally { $pool->destroy(); }
        });
    }

    public function testHealthCheckBatchSizeMustBePositive(): void
    {
        foreach ([0, -1] as $invalid) {
            try {
                new Config(['intervalCheckBatchSize' => $invalid]);
                $this->fail('Expected invalid constructor configuration');
            } catch (\EasySwoole\Pool\Exception\Exception $error) {
                $this->assertSame('interval check batch size must be positive', $error->getMessage());
            }
            try {
                (new Config())->setIntervalCheckBatchSize($invalid);
                $this->fail('Expected invalid setter configuration');
            } catch (\EasySwoole\Pool\Exception\Exception $error) {
                $this->assertSame('interval check batch size must be positive', $error->getMessage());
            }
        }
    }

    public function testEqualMinimumAndMaximumConfiguration(): void
    {
        $config = new Config(['minObjectNum' => 1, 'maxObjectNum' => 1]);
        $this->assertSame(1, $config->getMinObjectNum());
        $this->assertSame(1, $config->getMaxObjectNum());
        $config = (new Config())->setMinObjectNum(1)->setMaxObjectNum(1);
        $this->assertSame(1, $config->getMaxObjectNum());
        $config->setMaxObjectNum(2)->setMinObjectNum(2);
        $this->assertSame(2, $config->getMinObjectNum());
    }

    public function testSingleConnectionPoolReusesItsOnlyObject(): void
    {
        Coroutine\run(function () {
            $pool = new RegressionPool(new Config([
                'minObjectNum' => 1, 'maxObjectNum' => 1, 'intervalCheckTime' => 0,
            ]));
            try {
                $this->assertSame(1, $pool->keepMin());
                $first = $pool->getObj();
                try {
                    $pool->getObj(0.001);
                    $this->fail('Expected pool exhaustion');
                } catch (\EasySwoole\Pool\Exception\PoolEmpty $error) {
                    $this->assertSame(1, $pool->attempts);
                }
                $this->assertTrue($pool->recycleObj($first));
                $second = $pool->defer();
                $this->assertSame($first, $second);
                $this->assertSame($second, $pool->defer());
                $pool->checkNow();
                $this->assertSame(1, $pool->attempts);
                $this->assertTrue($pool->recycleObj($second));
            } finally { $pool->destroy(); }
        });
    }

    public function testInvalidObjectCountConfigurationsRemainRejected(): void
    {
        $invalid = [
            fn () => new Config(['minObjectNum' => 2, 'maxObjectNum' => 1]),
            fn () => new Config(['minObjectNum' => 0, 'maxObjectNum' => 0]),
            fn () => new Config(['minObjectNum' => -1]),
            fn () => (new Config())->setMinObjectNum(17),
            fn () => (new Config())->setMaxObjectNum(7),
            fn () => (new Config())->setMinObjectNum(-1),
            fn () => (new Config())->setMaxObjectNum(0),
        ];
        foreach ($invalid as $makeConfig) {
            try {
                $makeConfig();
                $this->fail('Expected invalid object counts to be rejected');
            } catch (\EasySwoole\Pool\Exception\Exception $error) {
                $this->assertNotSame('', $error->getMessage());
            }
        }
    }

    public function testRepeatedManualDeferRecycleDoesNotAccumulateCallbacks(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool(0);
            $done = new Channel(1);
            $failure = null;
            $registration = new \ReflectionProperty(AbstractPool::class, 'deferRegistered');
            Coroutine::create(function () use ($pool, $done, &$failure, $registration) {
                // Runs after the pool callback because coroutine defers are LIFO.
                Coroutine::defer(function () use ($done) { $done->push(true); });
                try {
                    $pool->recycleObj($pool->defer());
                    $start = memory_get_usage();
                    for ($i = 0; $i < 10000; $i++) {
                        $pool->recycleObj($pool->defer());
                    }
                    $this->assertLessThan(512 * 1024, memory_get_usage() - $start);
                    $this->assertCount(1, $registration->getValue($pool));
                    // Leave an object borrowed for the single exit callback.
                    $object = $pool->defer();
                    $this->assertSame($object, $pool->defer());
                } catch (\Throwable $error) { $failure = $error; }
            });
            try {
                $this->assertTrue($done->pop(3));
                if ($failure) { throw $failure; }
                $this->assertSame([], $registration->getValue($pool));
                $object = $pool->getObj(0.01);
                $this->assertSame(1, $pool->attempts);
                $pool->recycleObj($object);
            } finally { $pool->destroy(); }
        });
    }

    public function testDeferRegistrationSurvivesUnsetAndReset(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool(0);
            $done = new Channel(1);
            $failure = null;
            Coroutine::create(function () use ($pool, $done, &$failure) {
                Coroutine::defer(function () use ($done) { $done->push(true); });
                try {
                    $first = $pool->defer();
                    $this->assertTrue($pool->unsetObj($first));
                    $second = $pool->defer();
                    $this->assertNotSame($first, $second);
                    $pool->recycleObj($second);
                    $pool->reset();
                    $pool->defer();
                    $registration = new \ReflectionProperty(AbstractPool::class, 'deferRegistered');
                    $this->assertCount(1, $registration->getValue($pool));
                } catch (\Throwable $error) { $failure = $error; }
            });
            try {
                $this->assertTrue($done->pop(3));
                if ($failure) { throw $failure; }
                $registration = new \ReflectionProperty(AbstractPool::class, 'deferRegistered');
                $this->assertSame([], $registration->getValue($pool));
                $object = $pool->getObj(0.01);
                $this->assertSame(3, $pool->attempts);
                $pool->recycleObj($object);
            } finally { $pool->destroy(); }
        });
    }

}
