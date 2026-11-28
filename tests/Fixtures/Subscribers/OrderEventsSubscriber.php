<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures\Subscribers;

use Hyperf\Context\Context;
use HyperfRedisPubSub\Attribute\OnRedisDisconnect;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\OnRedisPattern;
use HyperfRedisPubSub\Attribute\OnRedisReconnect;
use HyperfRedisPubSub\Attribute\RedisSubscriber;
use HyperfRedisPubSub\Dispatcher\MessageContext;
use HyperfRedisPubSub\Tests\Fixtures\InvalidOrderStateException;
use HyperfRedisPubSub\Tests\Fixtures\OrderCreatedEvent;
use RuntimeException;

#[RedisSubscriber(
    connection: 'default',
    prefix: 'orders:',
    group: 'order-projections',
    concurrent: true,
    retry: 2,
    retryDelayMs: 10,
    backoffMultiplier: 2.0,
    timeout: 2.0,
    deadLetterChannel: 'orders:dlq',
    log: true,
)]
class OrderEventsSubscriber
{
    /** @var list<array<string, mixed>> */
    public array $received = [];

    /** @var list<string> */
    public array $lifecycleEvents = [];

    public int $failUntilAttempt = 0;

    public int $attempts = 0;

    public bool $throwIgnored = false;

    #[OnRedisMessage(
        channel: 'created',
        idempotent: true,
        idempotencyKey: 'event_id',
        idempotencyTtl: 300,
        maxConcurrency: 5,
        ignoreExceptions: [InvalidOrderStateException::class],
    )]
    public function onOrderCreated(OrderCreatedEvent $event): void
    {
        ++$this->attempts;

        if ($this->throwIgnored) {
            throw new InvalidOrderStateException('Order already finalized.');
        }

        if ($this->attempts <= $this->failUntilAttempt) {
            throw new RuntimeException('Transient failure #' . $this->attempts);
        }

        $this->received[] = [
            'method' => 'onOrderCreated',
            'event' => $event,
            'correlation_id' => Context::get(MessageContext::CORRELATION_ID_KEY),
            'message_id' => Context::get(MessageContext::MESSAGE_ID_KEY),
        ];
    }

    /**
     * @param array<string, mixed> $payload
     */
    #[OnRedisMessage(
        channel: 'status.changed',
        filter: ['meta.new_status' => 'paid'],
        retry: 3,
        backoffMultiplier: 1.5,
    )]
    public function onOrderPaid(array $payload, string $channel): void
    {
        $this->received[] = [
            'method' => 'onOrderPaid',
            'payload' => $payload,
            'channel' => $channel,
        ];
    }

    /**
     * @param array<string, mixed> $payload
     */
    #[OnRedisPattern(pattern: 'audit.*', usePrefix: true, retry: 0)]
    public function onAnyOrderAudit(array $payload, string $channel, string $pattern, string $connection): void
    {
        $this->received[] = [
            'method' => 'onAnyOrderAudit',
            'payload' => $payload,
            'channel' => $channel,
            'pattern' => $pattern,
            'connection' => $connection,
        ];
    }

    #[OnRedisMessage(channel: 'raw.ping', usePrefix: false, log: false)]
    public function onRawPing(): void
    {
        $this->received[] = ['method' => 'onRawPing'];
    }

    #[OnRedisReconnect(delayMs: 20)]
    public function onReconnect(string $connection): void
    {
        $this->lifecycleEvents[] = 'reconnect:' . $connection;
    }

    #[OnRedisDisconnect]
    public function onDisconnect(string $connection): void
    {
        $this->lifecycleEvents[] = 'disconnect:' . $connection;
    }
}
