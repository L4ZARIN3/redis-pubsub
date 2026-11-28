<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures\Subscribers;

use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\RedisSubscriber;

#[RedisSubscriber(
    connection: 'default',
    prefix: 'real-trait:',
    log: true,
)]
class RealAstTraitComposedSubscriber
{
    use RealAstProxiedTrait;

    /** @var list<array<string, mixed>> */
    public array $localCalls = [];

    /**
     * @param array<string, mixed> $payload
     */
    #[OnRedisMessage(
        channel: 'local.only',
        idempotent: true,
        idempotencyKey: 'event_id',
        idempotencyTtl: 120,
    )]
    public function onLocalUnproxied(array $payload): void
    {
        $this->localCalls[] = ['method' => 'onLocalUnproxied', 'payload' => $payload];
    }
}
