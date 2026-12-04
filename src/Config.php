<?php


namespace EasySwoole\Pool;


use EasySwoole\Pool\Exception\Exception;
use EasySwoole\Spl\SplBean;

class Config extends SplBean
{
    protected int $intervalCheckTime = 5*1000;
    protected int $maxObjectNum = 16;
    protected int $intervalCheckBatchSize = 8;
    protected int $minObjectNum = 8;
    protected float $getObjectTimeout = 3.0;
    protected float $waitLoadAverageTime = 0.001;
    protected mixed $extraConf;


    public function getIntervalCheckTime(): int
    {
        return $this->intervalCheckTime;
    }

    public function setIntervalCheckTime($intervalCheckTime): Config
    {
        $this->intervalCheckTime = $intervalCheckTime;
        return $this;
    }


    public function getIntervalCheckBatchSize(): int
    {
        return $this->intervalCheckBatchSize;
    }

    public function setIntervalCheckBatchSize(int $intervalCheckBatchSize): Config
    {
        $this->validatePositive($intervalCheckBatchSize, 'interval check batch size must be positive');
        $this->intervalCheckBatchSize = $intervalCheckBatchSize;
        return $this;
    }

    public function getMaxObjectNum(): int
    {
        return $this->maxObjectNum;
    }

    public function setMaxObjectNum(int $maxObjectNum): Config
    {
        $this->validatePositive($maxObjectNum, 'max num must be positive');
        $this->validateObjectRange($this->minObjectNum, $maxObjectNum);
        $this->maxObjectNum = $maxObjectNum;
        return $this;
    }

    public function getGetObjectTimeout(): float
    {
        return $this->getObjectTimeout;
    }


    public function setGetObjectTimeout(float $getObjectTimeout): Config
    {
        $this->getObjectTimeout = $getObjectTimeout;
        return $this;
    }

    public function getExtraConf():mixed
    {
        return $this->extraConf;
    }


    public function setExtraConf(mixed $extraConf): Config
    {
        $this->extraConf = $extraConf;
        return $this;
    }


    public function getMinObjectNum(): int
    {
        return $this->minObjectNum;
    }

    public function getWaitLoadAverageTime(): float
    {
        return $this->waitLoadAverageTime;
    }


    public function setWaitLoadAverageTime(float $waitLoadAverageTime): Config
    {
        $this->waitLoadAverageTime = $waitLoadAverageTime;
        return $this;
    }

    public function setMinObjectNum(int $minObjectNum): Config
    {
        $this->validateMinimum($minObjectNum);
        $this->validateObjectRange($minObjectNum, $this->maxObjectNum);
        $this->minObjectNum = $minObjectNum;
        return $this;
    }

    protected function initialize(): void
    {
        $this->validatePositive($this->maxObjectNum, 'max num must be positive');
        $this->validateMinimum($this->minObjectNum);
        $this->validatePositive($this->intervalCheckBatchSize, 'interval check batch size must be positive');
        $this->validateObjectRange($this->minObjectNum, $this->maxObjectNum);
    }

    private function validatePositive(int $value, string $message): void
    {
        if ($value < 1) {
            throw new Exception($message);
        }
    }

    private function validateMinimum(int $min): void
    {
        if ($min < 0) {
            throw new Exception('min num must not be negative');
        }
    }

    private function validateObjectRange(int $min, int $max): void
    {
        if ($min > $max) {
            throw new Exception('min num is bigger than max');
        }
    }
}
