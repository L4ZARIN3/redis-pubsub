<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Subscriber;

final readonly class PubSubMessage
{
    public function __construct(
        public string $channel,
        public string $payload,
        public ?string $pattern = null,
        public string $connection = 'default',
    ) {
    }
}
