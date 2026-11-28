<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Discovery;

final readonly class DtoMetadata
{
    /**
     * @param class-string $className
     * @param list<DtoPropertyDefinition> $constructorParams
     * @param list<DtoPropertyDefinition> $publicProperties
     */
    public function __construct(
        public string $className,
        public bool $hasConstructor,
        public array $constructorParams,
        public array $publicProperties,
    ) {
    }
}
