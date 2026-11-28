<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Contract;

use HyperfRedisPubSub\Exception\PubSubConnectionException;
use HyperfRedisPubSub\Subscriber\PubSubMessage;

interface SubscriberAdapterInterface
{
    /**
     * @param array<string, mixed> $config
     * @throws PubSubConnectionException
     */
    public function connect(array $config): void;

    /**
     * @param list<string> $channels
     * @throws PubSubConnectionException
     */
    public function subscribe(array $channels): void;

    /**
     * @param list<string> $patterns
     * @throws PubSubConnectionException
     */
    public function psubscribe(array $patterns): void;

    public function pop(float $timeout = -1.0): ?PubSubMessage;

    public function ping(float $timeout = 1.0): bool;

    public function isClosed(): bool;

    public function close(): void;
}
