<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures;

use DateTimeImmutable;

class UnionAndHookDto
{
    private string $rawHookValue = '';

    public string $virtualName {
        get => $this->rawHookValue;
        set(string $value) {
            $this->rawHookValue = strtoupper(trim($value));
        }
    }

    public function __construct(
        public OrderStatus|string $statusOrLabel,
        public OrderStatus|int $statusOrCode,
        public IntBackedStatus|string $intEnumOrLabel,
        public OrderStatus|PriorityFlag $backedOrUnit,
        public DateTimeImmutable|string $dateOrNote,
    ) {
    }
}
