<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Discovery;

use BackedEnum;
use UnitEnum;

final readonly class DtoPropertyDefinition
{
    /**
     * @param list<string> $lookupKeys Candidate payload keys in priority order
     * @param ?class-string $classType Target class name if property/param expects a class instance
     * @param ?class-string<BackedEnum> $backedEnumClass
     * @param ?class-string<UnitEnum> $unitEnumClass
     * @param list<string> $builtinTypes Allowed builtin type names (e.g. ['int', 'float'])
     * @param array<string, UnitEnum> $unitEnumCases Map of valid UnitEnum case names to enum instances
     */
    public function __construct(
        public string $name,
        public array $lookupKeys,
        public bool $hasDefault,
        public mixed $defaultValue,
        public bool $allowsNull,
        public bool $isRequired,
        public ?string $classType = null,
        public ?string $backedEnumClass = null,
        public bool $isDateTimeImmutable = false,
        public bool $isDateTime = false,
        public array $builtinTypes = [],
        public ?string $unitEnumClass = null,
        public ?string $backedEnumBackingType = null,
        public array $unitEnumCases = [],
    ) {
    }
}
