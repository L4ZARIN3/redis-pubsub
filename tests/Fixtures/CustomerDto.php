<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures;

final readonly class CustomerDto
{
    public function __construct(
        public string $id,
        public string $email,
    ) {
    }
}
