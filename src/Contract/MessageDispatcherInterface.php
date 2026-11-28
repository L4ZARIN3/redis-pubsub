<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Contract;

use HyperfRedisPubSub\Discovery\HandlerDefinition;
use HyperfRedisPubSub\Subscriber\PubSubMessage;

interface MessageDispatcherInterface
{
    public function dispatch(HandlerDefinition $handler, PubSubMessage $message): void;

    public function dispatchLifecycle(HandlerDefinition $handler, string $connection): void;
}
