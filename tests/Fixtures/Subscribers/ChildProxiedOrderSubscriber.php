<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures\Subscribers;

use HyperfRedisPubSub\Attribute\RedisSubscriber;

#[RedisSubscriber(
    connection: 'default',
    prefix: 'aop-child:',
    retry: 1,
    retryDelayMs: 5,
    deadLetterChannel: 'aop-child:dlq',
    log: true,
)]
class ChildProxiedOrderSubscriber extends ProxiedOrderSubscriber
{
}
