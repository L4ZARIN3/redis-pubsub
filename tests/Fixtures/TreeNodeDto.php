<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures;

final class TreeNodeDto
{
    public function __construct(
        public string $name,
        public ?TreeNodeDto $parent = null,
    ) {
    }
}
