<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Attribute;

use Attribute;
use Hyperf\Di\Annotation\AbstractMultipleAnnotation;

#[Attribute(Attribute::TARGET_METHOD | Attribute::IS_REPEATABLE)]
class OnRedisReconnect extends AbstractMultipleAnnotation
{
    public function __construct(
        public ?string $connection = null,
        public int $delayMs = 0,
    ) {
    }
}
