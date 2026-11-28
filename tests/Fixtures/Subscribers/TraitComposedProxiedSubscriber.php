<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures\Subscribers;

use HyperfRedisPubSub\Attribute\RedisSubscriber;

#[RedisSubscriber(
    connection: 'default',
    prefix: 'aop-trait:',
    log: true,
)]
class TraitComposedProxiedSubscriber
{
    use IndirectProxyTrait;
}
