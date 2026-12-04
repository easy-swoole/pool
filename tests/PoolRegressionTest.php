<?php

namespace EasySwoole\Pool\Tests;

use EasySwoole\Pool\AbstractPool;
use EasySwoole\Pool\Config;
use EasySwoole\Pool\Exception\Exception as PoolException;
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
    public ?\Closure $gcCallback = null;

    public function gc()
    {
        $this->gcCount++;
        ($this->gcCallback)?->__invoke();
    }
    public function objectRestore()
    {
        ($this->restoreCallback)?->__invoke();
    }

    public function beforeUse(): bool
    {
        return ($this->beforeUseCallback)?->__invoke() ?? true;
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
    public ?\Closure $createCallback = null;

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
        return ($this->createCallback)?->__invoke() ?? new RegressionObject();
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

    public function testBorrowCheckFailuresExhaustRetryBudget(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool(0);
            $rejected = [];
            $pool->createCallback = static function () use (&$rejected): RegressionObject {
                $object = new RegressionObject();
                $object->beforeUseCallback = static fn (): bool => false;
                $rejected[] = $object;
                return $object;
            };
            try {
                $pool->getObj(tryTimes: 2);
                $this->fail('Expected borrow check failure');
            } catch (PoolException $error) {
                $this->assertSame('pool object failed beforeUse check', $error->getMessage());
                $this->assertSame(3, $pool->attempts);
                $this->assertSame([1, 1, 1], array_column($rejected, 'gcCount'));
                $this->assertPoolCounts($pool, 0, 0, 0);
            } finally {
                $pool->destroy();
            }
        });
    }

    public function testBorrowRetryPropagatesCreationFailure(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool(0);
            $expected = new \RuntimeException('creation on retry failed');
            $pool->createCallback = static function () use ($pool, $expected): RegressionObject {
                if ($pool->attempts === 3) {
                    throw $expected;
                }
                $object = new RegressionObject();
                $object->beforeUseCallback = static fn (): bool => $pool->attempts > 3;
                return $object;
            };
            try {
                $pool->getObj(tryTimes: 3);
                $this->fail('Expected creation failure');
            } catch (\RuntimeException $error) {
                $this->assertSame($expected, $error);
                $this->assertSame(3, $pool->attempts);
                $this->assertPoolCounts($pool, 0, 0, 0);
            } finally {
                $pool->destroy();
            }
        });
    }

    public function testBorrowRetryChecksWhetherPoolWasDestroyed(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool(0);
            $object = new RegressionObject();
            $object->beforeUseCallback = static function () use ($pool): bool {
                $pool->destroy();
                return false;
            };
            $pool->createCallback = static fn (): RegressionObject => $object;

            try {
                $pool->getObj(tryTimes: 1);
                $this->fail('Expected destroyed pool exception on retry');
            } catch (PoolException $error) {
                $this->assertSame('pool is already destroyed', $error->getMessage());
                $this->assertSame(1, $pool->attempts);
                $this->assertSame(1, $object->gcCount);
            } finally {
                $pool->destroy();
            }
        });
    }

    public function testBorrowWaitingPopThrowsDestroyedWhenPoolIsDestroyed(): void
    {
        Coroutine\run(function () {
            $pool = new RegressionPool(new Config([
                'minObjectNum' => 0, 'maxObjectNum' => 1, 'intervalCheckTime' => 0,
            ]));
            $borrowed = $pool->getObj();
            $done = new Channel(1);
            $error = null;
            Coroutine::create(static function () use ($pool, $done, &$error): void {
                try {
                    $pool->getObj(1.0);
                } catch (\Throwable $caught) {
                    $error = $caught;
                } finally {
                    $done->push(true);
                }
            });
            try {
                $pool->destroy();
                $this->assertTrue($done->pop(1.0));
                $this->assertInstanceOf(PoolException::class, $error);
                $this->assertNotInstanceOf(\EasySwoole\Pool\Exception\PoolEmpty::class, $error);
                $this->assertSame('pool is already destroyed', $error->getMessage());
            } finally {
                $pool->unsetObj($borrowed);
                $pool->destroy();
            }
        });
    }

    public function testBorrowCheckPropagatesFinalException(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool(0);
            $expected = new \RuntimeException('last check failed');
            $pool->createCallback = static function () use ($pool, $expected): RegressionObject {
                $object = new RegressionObject();
                $object->beforeUseCallback = static function () use ($pool, $expected): bool {
                    if ($pool->attempts === 2) {
                        throw $expected;
                    }
                    return false;
                };
                return $object;
            };
            try {
                $pool->getObj(tryTimes: 1);
                $this->fail('Expected borrow check exception');
            } catch (\RuntimeException $error) {
                $this->assertSame($expected, $error);
                $this->assertSame(2, $pool->attempts);
                $this->assertPoolCounts($pool, 0, 0, 0);
            } finally {
                $pool->destroy();
            }
        });
    }

    public function testKeepMinRespectsZeroAndConcurrentReservations(): void
    {
        Coroutine\run(function () {
            $pool = new RegressionPool(new Config([
                'minObjectNum' => 2, 'maxObjectNum' => 4, 'intervalCheckTime' => 0,
            ]));
            $firstAdded = null;
            try {
                $this->assertSame(0, $pool->keepMin(0));
                $this->assertSame(0, $pool->attempts);
                $pool->createCallback = static function () use ($pool): RegressionObject {
                    if ($pool->attempts === 1) {
                        Coroutine::suspend();
                    }
                    return new RegressionObject();
                };
                $cid = Coroutine::create(static function () use ($pool, &$firstAdded): void {
                    $firstAdded = $pool->keepMin();
                });
                try {
                    $this->assertSame(1, $pool->keepMin());
                } finally {
                    Coroutine::resume($cid);
                }
                $this->assertSame(1, $firstAdded);
                $this->assertPoolCounts($pool, 2, 2, 0);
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

    public function testLoadShrinkSkipsWindowWithWaitingButNoSuccessfulBorrow(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool(0);
            $shrink = new \ReflectionMethod(AbstractPool::class, 'shrinkOnLowLoad');
            try {
                $pool->keepMin(1);
                $now = time();
                $waitTimes = new \ReflectionProperty(AbstractPool::class, 'getObjWaitTimeInfo');
                $useTimes = new \ReflectionProperty(AbstractPool::class, 'objectUseTimesInfo');
                $waitTimes->setValue($pool, [$now => 0.03, $now - 15 => 0.001]);
                $useTimes->setValue($pool, [$now - 15 => 1]);

                $shrink->invoke($pool);
                $this->assertSame(0.0, $pool->status()['loadAverageTime']);
                $this->assertPoolCounts($pool, 1, 1, 0);

                $waitTimes->setValue($pool, [$now - 15 => 0.03]);
                $shrink->invoke($pool);
                $this->assertPoolCounts($pool, 0, 0, 0);
            } finally {
                $pool->destroy();
            }
        });
    }

    public function testLoadShrinkUsesUnroundedAverage(): void
    {
        Coroutine\run(function () {
            $pool = $this->pool(0);
            $shrink = new \ReflectionMethod(AbstractPool::class, 'shrinkOnLowLoad');
            $waitTimes = new \ReflectionProperty(AbstractPool::class, 'getObjWaitTimeInfo');
            $useCounts = new \ReflectionProperty(AbstractPool::class, 'objectUseTimesInfo');
            try {
                $pool->keepMin(1);
                $now = time();
                $waitTimes->setValue($pool, [$now => 0.002]);
                $useCounts->setValue($pool, [$now => 1]);

                $this->assertSame(0.0, $pool->status()['loadAverageTime']);
                $shrink->invoke($pool);
                $this->assertPoolCounts($pool, 1, 1, 0);

                $waitTimes->setValue($pool, [$now => 0.0005]);
                $shrink->invoke($pool);
                $this->assertPoolCounts($pool, 0, 0, 0);
            } finally {
                $pool->destroy();
            }
        });
    }

    public function testLoadShrinkClampsBatchAndSkipsOverlappingRun(): void
    {
        Coroutine\run(function () {
            $pool = new RegressionPool(new Config([
                'minObjectNum' => 19, 'maxObjectNum' => 20, 'intervalCheckTime' => 0,
            ]));
            $shrink = new \ReflectionMethod(AbstractPool::class, 'shrinkOnLowLoad');
            $first = new RegressionObject();
            $first->gcCallback = static function (): void {
                Coroutine::suspend();
            };
            $pool->createCallback = static fn (): RegressionObject =>
                $pool->attempts === 1 ? $first : new RegressionObject();

            try {
                $this->assertSame(20, $pool->keepMin(20));
                $cid = Coroutine::create(static function () use ($pool, $shrink): void {
                    $shrink->invoke($pool);
                });
                try {
                    $this->assertPoolCounts($pool, 20, 19, 1);
                    $shrink->invoke($pool);
                    $this->assertPoolCounts($pool, 20, 19, 1);
                } finally {
                    if (Coroutine::exists($cid)) {
                        Coroutine::resume($cid);
                    }
                }
                $this->assertPoolCounts($pool, 19, 19, 0);

                $pool->getConfig()->setMinObjectNum(18);
                $shrink->invoke($pool);
                $this->assertPoolCounts($pool, 18, 18, 0);
            } finally {
                $first->gcCallback = null;
                $pool->destroy();
            }
        });
    }

    public function testLoadShrinkStopsWhenDestroyStarts(): void
    {
        Coroutine\run(function () {
            $pool = new RegressionPool(new Config([
                'minObjectNum' => 0, 'maxObjectNum' => 20, 'intervalCheckTime' => 0,
            ]));
            $shrink = new \ReflectionMethod(AbstractPool::class, 'shrinkOnLowLoad');
            $objects = [new RegressionObject(), new RegressionObject(), new RegressionObject()];
            foreach (array_slice($objects, 0, 2) as $object) {
                $object->gcCallback = static function (): void {
                    Coroutine::suspend();
                };
            }
            $pool->createCallback = static fn (): RegressionObject =>
                $objects[$pool->attempts - 1] ?? new RegressionObject();

            $shrinkCid = null;
            $destroyCid = null;
            try {
                $pool->keepMin(20);
                $shrinkCid = Coroutine::create(static fn () => $shrink->invoke($pool));
                $destroyCid = Coroutine::create(static fn () => $pool->destroy());

                $this->assertSame([1, 1, 0], array_column($objects, 'gcCount'));
                Coroutine::resume($shrinkCid);
                $this->assertSame([1, 1, 0], array_column($objects, 'gcCount'));
                Coroutine::resume($destroyCid);
                $this->assertSame([1, 1, 1], array_column($objects, 'gcCount'));
                $this->assertPoolCounts($pool, 0, 0, 0);
            } finally {
                foreach ($objects as $object) {
                    $object->gcCallback = null;
                }
                foreach ([$shrinkCid, $destroyCid] as $cid) {
                    if ($cid !== null && Coroutine::exists($cid)) {
                        Coroutine::resume($cid);
                    }
                }
                $pool->destroy();
            }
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
