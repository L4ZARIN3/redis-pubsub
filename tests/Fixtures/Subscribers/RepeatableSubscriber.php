<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures\Subscribers;

use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\OnRedisPattern;
use HyperfRedisPubSub\Attribute\RedisSubscriber;

#[RedisSubscriber(connection: 'analytics', prefix: 'events:')]
class RepeatableSubscriber
{
    /** @var list<array<string, mixed>> */
    public array $handled = [];

    /**
     * @param array<string, mixed> $payload
     */
    #[OnRedisMessage(channel: 'click', filter: ['source' => 'web'], retry: 1)]
    #[OnRedisMessage(channel: 'view', filter: ['source' => 'mobile'], retry: 4)]
    public function handleEvents(array $payload, string $channel): void
    {
        $this->handled[] = ['channel' => $channel, 'payload' => $payload];
    }

    /**
     * @param array<string, mixed> $payload
     */
    #[OnRedisPattern(pattern: 'user.*')]
    #[OnRedisPattern(pattern: 'system.*', usePrefix: false)]
    public function handlePatterns(array $payload, string $channel, string $pattern): void
    {
        $this->handled[] = ['channel' => $channel, 'pattern' => $pattern, 'payload' => $payload];
    }
}
