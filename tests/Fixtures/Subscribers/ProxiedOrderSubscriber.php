<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures\Subscribers;

use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\OnRedisPattern;
use HyperfRedisPubSub\Attribute\RedisSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\OrderCreatedEvent;
use RuntimeException;

#[RedisSubscriber(
    connection: 'default',
    prefix: 'aop:',
    retry: 1,
    retryDelayMs: 5,
    deadLetterChannel: 'aop:dlq',
    log: true,
)]
class ProxiedOrderSubscriber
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
            throw new RuntimeException('Transient proxy error');
        }

        $this->calls[] = ['method' => 'onCreated', 'event' => $event];
    }

    /**
     * @param array<string, mixed> $payload
     */
    #[OnRedisPattern(
        pattern: 'audit.*',
        filter: ['kind' => 'security'],
        idempotent: true,
        idempotencyKey: 'id',
    )]
    public function onSecurityAudit(array $payload, string $channel, string $pattern): void
    {
        if ($this->failCount > 0) {
            --$this->failCount;
            throw new RuntimeException('Audit outage');
        }

        $this->calls[] = [
            'method' => 'onSecurityAudit',
            'payload' => $payload,
            'channel' => $channel,
            'pattern' => $pattern,
        ];
    }
}
