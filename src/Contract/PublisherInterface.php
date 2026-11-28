<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Contract;

interface PublisherInterface
{
    /**
     * @param array<mixed>|object|string $payload
     */
    public function publish(string $channel, array|object|string $payload, ?string $connection = null): int;
}
