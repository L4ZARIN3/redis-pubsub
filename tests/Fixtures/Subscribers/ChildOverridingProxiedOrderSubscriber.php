<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures\Subscribers;

use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\RedisSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\OrderCreatedEvent;
use RuntimeException;

#[RedisSubscriber(
    connection: 'default',
    prefix: 'aop-override:',
    retry: 1,
    retryDelayMs: 5,
    deadLetterChannel: 'aop-override:dlq',
    log: true,
)]
class ChildOverridingProxiedOrderSubscriber extends ProxiedOrderSubscriber
{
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
            throw new RuntimeException('Overridden child transient error');
        }

        $this->calls[] = ['method' => 'child::onCreated', 'event' => $event];
    }

    /**
     * @param array<string, mixed> $payload
     */
    #[OnRedisMessage(
        channel: 'child.only',
        idempotent: true,
        idempotencyKey: 'event_id',
        idempotencyTtl: 120,
    )]
    public function onChildOnly(array $payload): void
    {
        $this->calls[] = ['method' => 'child::onChildOnly', 'payload' => $payload];
    }
}
