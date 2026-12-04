<?php


namespace EasySwoole\Pool;


use EasySwoole\Pool\Exception\Exception;
use EasySwoole\Pool\Exception\PoolEmpty;
use Swoole\Coroutine;
use Swoole\Coroutine\Channel;
use Swoole\Timer;

abstract class AbstractPool
{
    protected int $createdNum = 0;

    private Channel|null $poolChannel = null;
    private array $objHashInPool = [];
    protected Config $conf;
    private int|null $intervalCheckTimerId = null;
    private int|null $loadAverageTimerId = null;
    private bool $destroy = false;
    private bool $intervalCheckRunning = false;
    private bool $loadShrinkRunning = false;
    private array $deferContextObj = [];
    private array $deferRegistered = [];
    private array $getObjWaitTimeInfo = [];
    private array $objectUseTimesInfo = [];


    /*
     * 如果成功创建了,请返回对应的obj
     */
    abstract protected function createObject():ObjectInterface;

    public function __construct(Config $conf)
    {
        $this->conf = $conf;
    }

    /*
     * tryTimes 为借用前检查失败后的额外重试次数
     */
    /**
     * @throws \Throwable
     * @throws Exception
     * @throws PoolEmpty
     */
    public function getObj(float|null $timeout = null, int $tryTimes = 3):?ObjectInterface
    {
        while (true) {
            if ($this->destroy) {
                throw new Exception("pool is already destroyed");
            }

            $this->init();
            $timeout ??= $this->getConfig()->getGetObjectTimeout();

            if ($this->poolChannel->isEmpty()) {
                $this->initObject();
            }

            // 记录每次出队的等待耗时，包括失败的尝试。
            $start = microtime(true);
            $object = $this->poolChannel->pop($timeout);
            $timeKey = time();
            $takeTime = microtime(true) - $start;
            $this->getObjWaitTimeInfo[$timeKey] = ($this->getObjWaitTimeInfo[$timeKey] ?? 0) + $takeTime;

            if (!$object) {
                if ($this->destroy) {
                    throw new Exception("pool is already destroyed");
                }
                throw new PoolEmpty();
            }

            $this->objHashInPool[spl_object_hash($object)] = false;
            $checkError = null;
            try {
                $usable = $object->beforeUse();
            } catch (\Throwable $throwable) {
                $usable = false;
                $checkError = $throwable;
            }

            if ($usable) {
                $this->objectUseTimesInfo[$timeKey] = ($this->objectUseTimesInfo[$timeKey] ?? 0) + 1;
                return $object;
            }

            $this->unsetObj($object);
            if ($tryTimes <= 0) {
                throw $checkError ?? new Exception("pool object failed beforeUse check");
            }
            $tryTimes--;
        }
    }

    /*
     * 回收一个对象
     */
    public function recycleObj($obj): bool
    {
        /*
         * 当标记为销毁后，直接进行对象销毁
         */
        if ($this->destroy) {
            throw new Exception("pool is already destroyed");
        }
        /*
        * 懒惰模式，可以提前创建 pool对象，因此调用钱执行初始化检测
        */
        $this->init();
        /*
         * 仅仅允许归属于本pool且不在pool内的对象进行回收
         */
        if ($this->isPoolObject($obj) && (!$this->isInPool($obj))) {
            $hash = spl_object_hash($obj);
            $this->clearDeferContext($obj);
            //标记为在pool内
            $this->objHashInPool[$hash] = true;
            try {
                $obj->objectRestore();
                $this->poolChannel->push($obj);
                return true;
            } catch (\Throwable $throwable) {
                // 非关键位置没必要抛出异常导致进程意外结束
                $this->reportCallbackError(get_class($obj), 'objectRestore', $throwable);
                $this->discardPoolObject($obj);
            }
        }
        return false;
    }



    /*
     * 彻底释放一个对象
     */
    public function unsetObj($obj): bool
    {
        if (!$this->isInPool($obj) && $this->isPoolObject($obj)) {
            $hash = spl_object_hash($obj);
            $this->clearDeferContext($obj);

            unset($this->objHashInPool[$hash]);

            try {
                $obj->gc();
            } catch (\Throwable $throwable) {
                // 非关键位置没必要抛出异常导致进程意外结束
                $this->reportCallbackError(get_class($obj), 'gc', $throwable);
            } finally {
                $this->createdNum--;
            }
            return true;
        } else {
            return false;
        }
    }


    private function clearDeferContext(object $obj): void
    {
        $cid = Coroutine::getCid();
        if (($this->deferContextObj[$cid] ?? null) === $obj) {
            unset($this->deferContextObj[$cid]);
        }
    }

    private function discardPoolObject(ObjectInterface $obj): void
    {
        // unsetObj() only accepts objects marked as outside the pool.
        $this->objHashInPool[spl_object_hash($obj)] = false;
        $this->unsetObj($obj);
    }

    private function reportCallbackError(string $class, string $method, \Throwable $error): void
    {
        trigger_error("{$class} {$method}() error,{$error->getMessage()}");
    }

    protected function intervalCheck(): void
    {
        if ($this->destroy || !$this->poolChannel || $this->intervalCheckRunning) {
            return;
        }
        $this->intervalCheckRunning = true;
        $channel = $this->poolChannel;
        try {
            $size = min($channel->length(), $this->conf->getIntervalCheckBatchSize());
            // Healthy objects go to the tail, so later rounds check the rest.
            while ($size > 0 && !$channel->isEmpty() && !$this->destroy) {
                $size--;
                /** @var ObjectInterface $item */
                $item = $channel->pop(0.01);
                if (!$item) {
                    break;
                }
                try {
                    $healthy = $item->intervalCheck();
                } catch (\Throwable $throwable) {
                    $this->discardPoolObject($item);
                    $this->reportCallbackError(get_class($item), 'intervalCheck', $throwable);
                    continue;
                }
                if (!$healthy || $this->destroy) {
                    $this->discardPoolObject($item);
                } else {
                    $channel->push($item);
                }
            }
            if (!$this->destroy) {
                $this->keepMin();
            }
        } finally {
            $this->intervalCheckRunning = false;
        }
    }

    /*
    * 可以解决冷启动问题
    */
    public function keepMin(?int $num = null): int
    {
        $currentAdd = 0;
        $num ??= $this->getConfig()->getMinObjectNum();
        while ($this->createdNum < $num) {
            try {
                if (!$this->initObject()) {
                    break;
                }
            } catch (\Throwable $throwable) {
                $this->reportCallbackError(static::class, 'createObject', $throwable);
                break;
            }
            $currentAdd++;
        }
        return $currentAdd;
    }


    public function getConfig(): Config
    {
        return $this->conf;
    }

    protected function initObject(): ObjectInterface|null
    {
        if ($this->destroy) {
            return null;
        }
        /*
        * 懒惰模式，可以提前创建 pool对象，因此调用钱执行初始化检测
        */
        $this->init();

        if ($this->createdNum >= $this->getConfig()->getMaxObjectNum()) {
            return null;
        }

        $this->createdNum++;
        try {
            $obj = $this->createObject();
        } catch (\Throwable $throwable) {
            $this->createdNum--;
            throw $throwable;
        }
        $hash = spl_object_hash($obj);
        $this->objHashInPool[$hash] = true;
        $this->poolChannel->push($obj);
        return $obj;
    }

    public function isPoolObject($obj): bool
    {
        $hash = spl_object_hash($obj);
        return isset($this->objHashInPool[$hash]);
    }

    public function isInPool($obj): bool
    {
        $hash = spl_object_hash($obj);
        return $this->objHashInPool[$hash] ?? false;
    }

    /*
     * 销毁该pool，但保留pool原有状态
     */
    function destroy(): void
    {
        $this->destroy = true;
        /*
        * 懒惰模式，可以提前创建 pool对象，因此调用钱执行初始化检测
        */
        $this->init();
        $this->clearTimer($this->intervalCheckTimerId);
        $this->clearTimer($this->loadAverageTimerId);

        if($this->poolChannel){
            while (!$this->poolChannel->isEmpty()) {
                $item = $this->poolChannel->pop(0.01);
                if (!$item) {
                    continue;
                }
                $this->discardPoolObject($item);
            }

            $this->poolChannel->close();
            $this->poolChannel = null;
        }
    }

    private function clearTimer(?int &$timerId): void
    {
        if ($timerId !== null && Timer::exists($timerId)) {
            Timer::clear($timerId);
        }
        $timerId = null;
    }

    function reset(): AbstractPool
    {
        $this->destroy();
        $this->createdNum = 0;
        $this->destroy = false;
        $this->deferContextObj = [];
        // Registered coroutine callbacks remain active across reset().
        $this->objHashInPool = [];
        return $this;
    }

    public function invoke(callable $call, float|null $timeout = null)
    {
        $obj = $this->getObj($timeout);
        if (!$obj) {
            throw new PoolEmpty("pool is empty");
        }
        try {
            return call_user_func($call, $obj);
        } finally {
            $this->recycleObj($obj);
        }
    }

    public function defer(float|null $timeout = null):ObjectInterface
    {
        $cid = Coroutine::getCid();
        if (isset($this->deferContextObj[$cid])) {
            return $this->deferContextObj[$cid];
        }
        $obj = $this->getObj($timeout);
        if (!$obj) {
            throw new PoolEmpty("pool is empty");
        }
        $this->deferContextObj[$cid] = $obj;
        // Manual recycle/unset clears the object, but not the exit callback.
        if (!isset($this->deferRegistered[$cid])) {
            $this->deferRegistered[$cid] = true;
            Coroutine::defer(function () use ($cid) {
                try {
                    if (isset($this->deferContextObj[$cid])) {
                        $obj = $this->deferContextObj[$cid];
                        unset($this->deferContextObj[$cid]);
                        $this->recycleObj($obj);
                    }
                } finally {
                    unset($this->deferRegistered[$cid]);
                }
            });
        }
        return $obj;
    }

    private function init(): void
    {
        if ((!$this->poolChannel) && (!$this->destroy)) {
            $this->poolChannel = new Channel($this->conf->getMaxObjectNum() + 8);
            if ($this->conf->getIntervalCheckTime() > 0) {
                $this->intervalCheckTimerId = Timer::tick($this->conf->getIntervalCheckTime(),function (){
                    $this->intervalCheck();
                });
            }
            $this->loadAverageTimerId = Timer::tick(5000, function () {
                $this->shrinkOnLowLoad();
            });
        }
    }

    private function shrinkOnLowLoad(): void
    {
        $channel = $this->poolChannel;
        if ($this->destroy || !$channel || $this->loadShrinkRunning) {
            return;
        }

        $this->loadShrinkRunning = true;
        try {
            $load = $this->collectLoadWindow();
            $config = $this->getConfig();
            if (!($config->getWaitLoadAverageTime() > $load['average'])) {
                return;
            }
            if ($load['waitingWithoutSuccess']) {
                return;
            }

            $min = $config->getMinObjectNum();
            $remaining = min($this->createdNum - $min, max(1, (int) ($this->createdNum * 0.1)));
            while (
                $remaining > 0
                && !$this->destroy
                && $this->poolChannel === $channel
                && $this->createdNum > $min
                && !$channel->isEmpty()
            ) {
                $object = $channel->pop(0.001);
                if (!$object) {
                    break;
                }
                $this->discardPoolObject($object);
                $remaining--;
            }
        } finally {
            $this->loadShrinkRunning = false;
        }
    }

    protected function getLoadAverageTime():float
    {
        return $this->collectLoadWindow()['average'];
    }

    /** @return array{average: float, waitingWithoutSuccess: bool} */
    private function collectLoadWindow(): array
    {
        $currentKey = time();
        $waitTimes = [];
        $waitTime = 0.0;
        $useCounts = [];
        $useCount = 0;
        for ($index = 0; $index < 15; $index++, $currentKey--) {
            if (isset($this->getObjWaitTimeInfo[$currentKey])) {
                $waitTimes[$currentKey] = $this->getObjWaitTimeInfo[$currentKey];
                $waitTime += $waitTimes[$currentKey];
                $useCounts[$currentKey] = $this->objectUseTimesInfo[$currentKey] ?? 0;
                $useCount += $useCounts[$currentKey];
            }
        }
        $this->getObjWaitTimeInfo = $waitTimes;
        $this->objectUseTimesInfo = $useCounts;

        return [
            'average' => $useCount > 0 ? $waitTime / $useCount : 0.0,
            'waitingWithoutSuccess' => $waitTime > 0 && $useCount === 0,
        ];
    }

    function status():array
    {
        $idleNum = $this->poolChannel?->length() ?? 0;

        return [
            'createdNum' => $this->createdNum,
            'idleNum' => $idleNum,
            'busyNum' => $this->createdNum - $idleNum,
            'loadAverageTime'=>round($this->getLoadAverageTime(),2),
        ];
    }

    final function __clone()
    {
        if($this->poolChannel){
            throw new Exception('pool cannot clone after init() call');
        }
    }
}
