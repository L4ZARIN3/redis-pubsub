<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Unit;

use Hyperf\Config\Config;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\RedisSubscriber;
use HyperfRedisPubSub\Discovery\HandlerRegistry;
use PHPUnit\Framework\TestCase;

#[RedisSubscriber(connection: 'default', concurrent: true)]
class PerMethodConcurrentSubscriber
{
    #[OnRedisMessage(channel: 'sync', concurrent: false)]
    public function sync(array $payload): void
    {
    }

    #[OnRedisMessage(channel: 'inherit')]
    public function inherit(array $payload): void
    {
    }
}

#[RedisSubscriber(connection: 'default', concurrent: false)]
class PerMethodConcurrentAsyncSubscriber
{
    #[OnRedisMessage(channel: 'force', concurrent: true)]
    public function force(array $payload): void
    {
    }
}

class PerMethodConcurrentTest extends TestCase
{
    public function testMethodConcurrentOverridesClassDefault(): void
    {
        $config = new Config(['redis_pubsub' => ['default' => 'default']]);
        $registry = new HandlerRegistry($config, autoDiscover: false);
        $registry->registerClass(PerMethodConcurrentSubscriber::class);
        $registry->registerClass(PerMethodConcurrentAsyncSubscriber::class);

        $sync = $registry->getMessageHandlers('default', 'sync')[0];
        $inherit = $registry->getMessageHandlers('default', 'inherit')[0];
        $force = $registry->getMessageHandlers('default', 'force')[0];

        self::assertFalse($sync->concurrent, 'Method concurrent:false must override class concurrent:true.');
        self::assertTrue($inherit->concurrent, 'Without method override, class concurrent:true applies.');
        self::assertTrue($force->concurrent, 'Method concurrent:true must override class concurrent:false.');
    }
}
