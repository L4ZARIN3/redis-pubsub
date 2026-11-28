<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures;

class Php84ModernDto
{
    public private(set) string $lockedState = 'initial';

    public protected(set) int $version = 1;

    public string $summary {
        get => $this->name . ':' . $this->flag->name;
    }

    public function __construct(
        public readonly string $name,
        public PriorityFlag $flag = PriorityFlag::Normal,
    ) {
    }
}
