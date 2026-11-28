<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures\Subscribers;

use HyperfRedisPubSub\Attribute\OnRedisDisconnect;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\OnRedisReconnect;
use HyperfRedisPubSub\Tests\Fixtures\MutableOrderDto;

class StandaloneSubscriber
{
    /** @var list<array<string, mixed>> */
    public array $calls = [];

    #[OnRedisMessage(channel: 'standalone.explicit', dto: MutableOrderDto::class)]
    public function onExplicitDto(mixed $payload, string $channel, string $connection): void
    {
        $this->calls[] = [
            'method' => 'onExplicitDto',
            'payload' => $payload,
            'channel' => $channel,
            'connection' => $connection,
        ];
    }

    #[OnRedisMessage(channel: 'standalone.ping')]
    public function onTrigger(): void
    {
        $this->calls[] = ['method' => 'onTrigger'];
    }

    #[OnRedisReconnect]
    public function onAnyReconnect(string $connection): void
    {
        $this->calls[] = ['method' => 'onAnyReconnect', 'connection' => $connection];
    }

    #[OnRedisDisconnect]
    public function onAnyDisconnect(): void
    {
        $this->calls[] = ['method' => 'onAnyDisconnect'];
    }
}
