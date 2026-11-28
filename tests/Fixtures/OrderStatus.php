<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures;

enum OrderStatus: string
{
    case Pending = 'pending';
    case Paid = 'paid';
    case Cancelled = 'cancelled';
}
