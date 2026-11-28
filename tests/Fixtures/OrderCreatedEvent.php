<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures;

use DateTimeImmutable;

final readonly class OrderCreatedEvent
{
    public function __construct(
        public string $eventId,
        public int $orderId,
        public float $total,
        public OrderStatus $status = OrderStatus::Pending,
        public ?CustomerDto $customer = null,
        public ?DateTimeImmutable $createdAt = null,
        public ?string $note = null,
    ) {
    }
}
