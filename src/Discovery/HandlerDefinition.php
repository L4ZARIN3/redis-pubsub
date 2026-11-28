<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Discovery;

use Throwable;

final readonly class HandlerDefinition
{
    /**
     * @param class-string $className
     * @param ?array<string, mixed> $filter
     * @param ?class-string $dtoClass
     * @param list<class-string<Throwable>> $ignoreExceptions
     * @param list<string> $parameterNames
     */
    public function __construct(
        public string $id,
        public HandlerType $type,
        public string $className,
        public string $methodName,
        public ?string $connection,
        public string $target = '',
        public string $rawTarget = '',
        public ?string $group = null,
        public bool $concurrent = true,
        public int $retry = 0,
        public int $retryDelayMs = 100,
        public float $backoffMultiplier = 1.0,
        public ?float $timeout = null,
        public ?int $maxConcurrency = null,
        public bool $idempotent = false,
        public ?string $idempotencyKey = null,
        public int $idempotencyTtl = 60,
        public ?string $deadLetterChannel = null,
        public array $ignoreExceptions = [],
        public bool $log = false,
        public ?array $filter = null,
        public ?string $dtoClass = null,
        public ?DtoMetadata $dtoMetadata = null,
        public array $parameterNames = [],
        public int $parameterCount = 0,
        public bool $firstParamRequiresDtoClass = false,
        public bool $expectsPayload = false,
        public int $delayMs = 0,
    ) {
    }
}
