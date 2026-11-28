<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures\Subscribers;

use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Tests\Fixtures\OrderCreatedEvent;

trait RealAstProxiedTrait
{
    /** @var list<array<string, mixed>> */
    public array $realTraitCalls = [];

    #[OnRedisMessage(
        channel: 'real.trait.created',
        idempotent: true,
        idempotencyKey: 'event_id',
        idempotencyTtl: 120,
    )]
    public function onRealTraitCreated(OrderCreatedEvent $event): void
    {
        $this->realTraitCalls[] = ['method' => 'onRealTraitCreated', 'event' => $event];
    }
}
