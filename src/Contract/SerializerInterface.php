<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Contract;

use HyperfRedisPubSub\Exception\SerializationException;

interface SerializerInterface
{
    /**
     * @param array<mixed>|object|string $payload
     * @throws SerializationException
     */
    public function serialize(array|object|string $payload): string;

    /**
     * @return array<mixed>
     * @throws SerializationException
     */
    public function deserialize(string $payload): array;
}
