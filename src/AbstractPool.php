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
     * tryTimes为出现异常尝试次数
     */
    /**
     * @throws \Throwable
     * @throws Exception
     * @throws PoolEmpty
     */
    public function getObj(float|null $timeout = null, int $tryTimes = 3):?ObjectInterface
    {
        if ($this->destroy) {
            throw new Exception("pool is already destroyed");
        }

        $this->init();

        if ($timeout === null) {
            $timeout = $this->getConfig()->getGetObjectTimeout();
        }

        if($this->poolChannel->isEmpty()){
            $this->initObject();
        }

        //记录pop等待耗时
        $start = microtime(true);
        /** @var ObjectInterface $object */
        $object = $this->poolChannel->pop($timeout);
        $timeKey = time();
        $takeTime = microtime(true) - $start;
        if(isset($this->getObjWaitTimeInfo[$timeKey])){
            $this->getObjWaitTimeInfo[$timeKey] += $takeTime;
        }else{
            $this->getObjWaitTimeInfo[$timeKey] = $takeTime;
        }

        if(empty($object)){
            throw new PoolEmpty();
        }

        $hash = spl_object_hash($object);
        //标记该对象已经被使用，不在pool中
        $this->objHashInPool[$hash] = false;
        try {
            if ($object->beforeUse() === false) {
                $this->unsetObj($object);
                if ($tryTimes <= 0) {
                    return null;
                } else {
                    $tryTimes--;
                    return $this->getObj($timeout, $tryTimes);
                }
            }
        } catch (\Throwable $throwable) {
            $this->unsetObj($object);
            if ($tryTimes <= 0) {
                throw $throwable;
            } else {
                $tryTimes--;
                return $this->getObj($timeout, $tryTimes);
            }
        }

        if(isset($this->objectUseTimesInfo[$timeKey])){
            $this->objectUseTimesInfo[$timeKey] += 1;
        }else{
            $this->objectUseTimesInfo[$timeKey] = 1;
        }

        return $object;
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
            /*
             * 主动回收可能存在的上下文
            */
            $cid = Coroutine::getCid();
            //因为该object不一定是defer出去的
            if (isset($this->deferContextObj[$cid]) && (spl_object_hash($this->deferContextObj[$cid]) === $hash)) {
                unset($this->deferContextObj[$cid]);
            }
            //标记为在pool内
            $this->objHashInPool[$hash] = true;
            try {
                $obj->objectRestore();
                $this->poolChannel->push($obj);
                return true;
            } catch (\Throwable $throwable) {
                // 非关键位置没必要抛出异常导致进程意外结束
                $class = get_class($obj);
                trigger_error("{$class} objectRestore() error,{$throwable->getMessage()}");
                //重新标记为非在pool状态,允许进行unset
                $this->objHashInPool[$hash] = false;
                $this->unsetObj($obj);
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
            /*
             * 主动回收可能存在的上下文
             */
            $cid = Coroutine::getCid();
            //因为该object不一定是defer出去的
            if (isset($this->deferContextObj[$cid]) && (spl_object_hash($this->deferContextObj[$cid]) === $hash)) {
                unset($this->deferContextObj[$cid]);
            }

            unset($this->objHashInPool[$hash]);

            try {
                $obj->gc();
            } catch (\Throwable $throwable) {
                // 非关键位置没必要抛出异常导致进程意外结束
                $class = get_class($obj);
                trigger_error("{$class} gc() error,{$throwable->getMessage()}");
            } finally {
                $this->createdNum--;
            }
            return true;
        } else {
            return false;
        }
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
                    $this->objHashInPool[spl_object_hash($item)] = false;
                    $this->unsetObj($item);
                    $class = get_class($item);
                    trigger_error("{$class} intervalCheck() error,{$throwable->getMessage()}");
                    continue;
                }
                if (!$healthy || $this->destroy) {
                    $this->objHashInPool[spl_object_hash($item)] = false;
                    $this->unsetObj($item);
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
        if($num == null){
            $num = $this->getConfig()->getMinObjectNum();
        }
        if ($this->createdNum <= $num) {
            $left = $num - $this->createdNum;
            while ($left >= 1) {
                try {
                    if (!$this->initObject()) {
                        break;
                    }
                }catch (\Throwable $throwable){
                    // 非关键位置没必要抛出异常导致进程意外结束
                    $class = static::class;
                    trigger_error("{$class} createObject() error,{$throwable->getMessage()}");
                    break;
                }

                $left--;
                $currentAdd++;
            }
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
        if ($this->intervalCheckTimerId && Timer::exists($this->intervalCheckTimerId)) {
            Timer::clear($this->intervalCheckTimerId);
            $this->intervalCheckTimerId = null;
        }
        if ($this->loadAverageTimerId && Timer::exists($this->loadAverageTimerId)) {
            Timer::clear($this->loadAverageTimerId);
            $this->loadAverageTimerId = null;
        }

        if($this->poolChannel){
            while (!$this->poolChannel->isEmpty()) {
                $item = $this->poolChannel->pop(0.01);
                if (!$item) {
                    continue;
                }
                $this->objHashInPool[spl_object_hash($item)] = false;
                $this->unsetObj($item);
            }

            $this->poolChannel->close();
            $this->poolChannel = null;
        }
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
        if ($obj) {
            try {
                return call_user_func($call, $obj);
            } catch (\Throwable $throwable) {
                throw $throwable;
            } finally {
                $this->recycleObj($obj);
            }
        } else {
            throw new PoolEmpty( "pool is empty");
        }
    }

    public function defer(float|null $timeout = null):ObjectInterface
    {
        $cid = Coroutine::getCid();
        if (isset($this->deferContextObj[$cid])) {
            return $this->deferContextObj[$cid];
        }
        $obj = $this->getObj($timeout);
        if ($obj) {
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
        } else {
            throw new PoolEmpty( "pool is empty");
        }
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
            $this->loadAverageTimerId = Timer::tick(5*1000,function (){
                $average = $this->getLoadAverageTime();
                if($this->getConfig()->getWaitLoadAverageTime() > $average){
                    //负载小。尝试回收链接百分之10的链接
                    $decNum = intval($this->createdNum * 0.1);
                    if($decNum == 0){
                        $decNum = 1;
                    }
                    if( ($this->createdNum - $decNum) >= $this->getConfig()->getMinObjectNum()){
                        while ($decNum > 0){
                            /** @var ObjectInterface $t */
                            $t = $this->poolChannel->pop(0.001);
                            if($t){
                                $this->objHashInPool[spl_object_hash($t)] = false;
                                $this->unsetObj($t);
                            }else{
                                break;
                            }
                            $decNum--;
                        }
                    }
                }
            });
        }
    }

    protected function getLoadAverageTime():float
    {
        $currentKey = time();
        $getObjWaitTimeInfo = [];
        $getObjWaitTime = 0;
        $objectUseTimesInfo = [];
        $objectUseTimes = 0;
        $index = 0;
        while ($index < 15) {
            if(isset($this->getObjWaitTimeInfo[$currentKey])){
                $getObjWaitTimeInfo[$currentKey] = $this->getObjWaitTimeInfo[$currentKey];
                $getObjWaitTime += $getObjWaitTimeInfo[$currentKey];
                $objectUseTimesInfo[$currentKey] = $this->objectUseTimesInfo[$currentKey] ?? 0;
                $objectUseTimes += $objectUseTimesInfo[$currentKey];
            }
            $currentKey--;
            $index++;
        }
        $this->getObjWaitTimeInfo = $getObjWaitTimeInfo;
        $this->objectUseTimesInfo = $objectUseTimesInfo;
        $average = 0;
        if($objectUseTimes > 0){
            $average = $getObjWaitTime / $objectUseTimes;
        }
        return $average;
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
