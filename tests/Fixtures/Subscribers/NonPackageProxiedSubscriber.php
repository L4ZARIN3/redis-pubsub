<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures\Subscribers;

use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\RedisSubscriber;

#[RedisSubscriber(
    connection: 'default',
    prefix: 'custom-aop:',
    log: true,
)]
class NonPackageProxiedSubscriber
{
    /** @var list<array<string, mixed>> */
    public array $calls = [];

    public function __construct()
    {
    }

    /**
     * @param array<string, mixed> $payload
     */
    #[OnRedisMessage(
        channel: 'event',
        idempotent: true,
        idempotencyKey: 'event_id',
        idempotencyTtl: 120,
    )]
    public function onEvent(array $payload): void
    {
        $this->calls[] = ['method' => 'onEvent', 'payload' => $payload];
    }
}
