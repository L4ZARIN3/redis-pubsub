<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures\Subscribers;

use Hyperf\Di\Aop\AbstractAspect;
use Hyperf\Di\Aop\ProceedingJoinPoint;

class CustomMarkerAspect extends AbstractAspect
{
    public int $invocations = 0;

    public function process(ProceedingJoinPoint $proceedingJoinPoint)
    {
        ++$this->invocations;

        return $proceedingJoinPoint->process();
    }
}
