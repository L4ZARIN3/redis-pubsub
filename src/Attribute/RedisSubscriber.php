<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Attribute;

use Attribute;
use Hyperf\Di\Annotation\AbstractAnnotation;

#[Attribute(Attribute::TARGET_CLASS)]
class RedisSubscriber extends AbstractAnnotation
{
    public function __construct(
        public string $connection = 'default',
        public string $prefix = '',
        public ?string $group = null,
        public bool $concurrent = true,
        public int $retry = 0,
        public int $retryDelayMs = 100,
        public float $backoffMultiplier = 1.0,
        public ?float $timeout = null,
        public ?string $deadLetterChannel = null,
        public bool $log = false,
    ) {
    }
}
