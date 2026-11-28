<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures\Subscribers;

use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\OnRedisReconnect;
use HyperfRedisPubSub\Tests\Fixtures\OrderCreatedEvent;
use stdClass;

class PrivateMethodSubscriber
{
    #[OnRedisMessage(channel: 'bad')]
    private function handle(): void
    {
    }
}

class StaticMethodSubscriber
{
    #[OnRedisMessage(channel: 'bad')]
    public static function handle(): void
    {
    }
}

class EmptyChannelSubscriber
{
    #[OnRedisMessage(channel: '')]
    public function handle(): void
    {
    }
}

class IncompatibleDtoArraySubscriber
{
    /**
     * @param array<string, mixed> $payload
     */
    #[OnRedisMessage(channel: 'bad', dto: OrderCreatedEvent::class)]
    public function handle(array $payload): void
    {
    }
}

class MissingDtoClassSubscriber
{
    #[OnRedisMessage(channel: 'bad', dto: 'NonExistent\\MissingDto')]
    public function handle(mixed $payload): void
    {
    }
}

class InvalidFirstParamTypeSubscriber
{
    #[OnRedisMessage(channel: 'bad')]
    public function handle(int $payload): void
    {
    }
}

class TooManyParamsSubscriber
{
    /**
     * @param array<string, mixed> $payload
     */
    #[OnRedisMessage(channel: 'bad')]
    public function handle(array $payload, string $channel, string $conn, string $extra): void
    {
    }
}

class InvalidSecondParamTypeSubscriber
{
    /**
     * @param array<string, mixed> $payload
     */
    #[OnRedisMessage(channel: 'bad')]
    public function handle(array $payload, int $channel): void
    {
    }
}

class InvalidReconnectParamsSubscriber
{
    #[OnRedisReconnect]
    public function onReconnect(string $conn, string $extra): void
    {
    }
}

class NegativeRetrySubscriber
{
    #[OnRedisMessage(channel: 'bad', retry: -1)]
    public function handle(): void
    {
    }
}

class InvalidConcurrencySubscriber
{
    #[OnRedisMessage(channel: 'bad', maxConcurrency: 0)]
    public function handle(): void
    {
    }
}

class ObjectWithoutDtoSubscriber
{
    #[OnRedisMessage(channel: 'bad')]
    public function handle(object $payload): void
    {
    }
}

class NonThrowableIgnoreExceptionSubscriber
{
    /** @phpstan-ignore argument.type */
    #[OnRedisMessage(channel: 'bad', ignoreExceptions: [stdClass::class])]
    public function handle(): void
    {
    }
}
