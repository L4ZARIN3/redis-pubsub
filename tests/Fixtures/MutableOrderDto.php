<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures;

class MutableOrderDto
{
    public int $orderId;

    public string $status = 'new';

    public ?string $note = null;
}
