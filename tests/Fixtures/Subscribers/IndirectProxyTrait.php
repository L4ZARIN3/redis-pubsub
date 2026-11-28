<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures\Subscribers;

use Hyperf\Di\Aop\ProxyTrait;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Tests\Fixtures\OrderCreatedEvent;

trait IndirectProxyTrait
{
    use ProxyTrait;

    /** @var list<array<string, mixed>> */
    public array $traitCalls = [];

    #[OnRedisMessage(
        channel: 'trait.created',
        idempotent: true,
        idempotencyKey: 'event_id',
        idempotencyTtl: 120,
    )]
    public function onTraitCreated(OrderCreatedEvent $event): void
    {
        $__function__ = __FUNCTION__;
        $__method__ = __METHOD__;

        self::__proxyCall(__CLASS__, __FUNCTION__, [
            'order' => ['event'],
            'keys' => compact('event'),
            'variadic' => '',
        ], function (OrderCreatedEvent $event): void {
            $this->traitCalls[] = ['method' => 'onTraitCreated', 'event' => $event];
        });
    }
}
