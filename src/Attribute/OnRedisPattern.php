<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Attribute;

use Attribute;
use Hyperf\Di\Annotation\AbstractMultipleAnnotation;
use Throwable;

#[Attribute(Attribute::TARGET_METHOD | Attribute::IS_REPEATABLE)]
class OnRedisPattern extends AbstractMultipleAnnotation
{
    /**
     * @param ?class-string $dto
     * @param ?array<string, mixed> $filter
     * @param list<class-string<Throwable>> $ignoreExceptions
     */
    public function __construct(
        public string $pattern,
        public ?string $connection = null,
        public bool $usePrefix = true,
        public ?string $dto = null,
        public ?array $filter = null,
        public ?int $retry = null,
        public ?int $retryDelayMs = null,
        public ?float $backoffMultiplier = null,
        public ?float $timeout = null,
        public ?int $maxConcurrency = null,
        public ?bool $concurrent = null,
        public bool $idempotent = false,
        public ?string $idempotencyKey = null,
        public int $idempotencyTtl = 60,
        public ?string $deadLetterChannel = null,
        public array $ignoreExceptions = [],
        public ?bool $log = null,
    ) {
    }
}
