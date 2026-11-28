<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures\Subscribers;

use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\RedisSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\OrderCreatedEvent;
use RuntimeException;

#[RedisSubscriber(
    connection: 'default',
    prefix: 'stripped-obs:',
    retry: 1,
    retryDelayMs: 5,
    deadLetterChannel: 'stripped-obs:dlq',
    log: true,
)]
class StrippedObservabilityProxiedSubscriber
{
    /** @var list<array<string, mixed>> */
    public array $calls = [];

    public int $failCount = 0;

    public function __construct()
    {
    }

    #[OnRedisMessage(
        channel: 'created',
        filter: ['active' => true],
        idempotent: true,
        idempotencyKey: 'event_id',
        idempotencyTtl: 120,
    )]
    public function onCreated(OrderCreatedEvent $event): void
    {
        if ($this->failCount > 0) {
            --$this->failCount;
            throw new RuntimeException('Transient error');
        }

        $this->calls[] = ['method' => 'onCreated', 'event' => $event];
    }
}
