<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Serializer;

use HyperfRedisPubSub\Contract\SerializerInterface;
use HyperfRedisPubSub\Exception\SerializationException;
use JsonException;

use function is_array;
use function is_string;

class JsonSerializer implements SerializerInterface
{
    public function serialize(array|object|string $payload): string
    {
        if (is_string($payload)) {
            return $payload;
        }

        try {
            return json_encode($payload, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
        } catch (JsonException $e) {
            throw new SerializationException(
                sprintf('Failed to serialize payload to JSON: %s', $e->getMessage()),
                (int) $e->getCode(),
                $e
            );
        }
    }

    public function deserialize(string $payload): array
    {
        if ($payload === '') {
            throw new SerializationException('Failed to deserialize payload: empty string.');
        }

        try {
            $decoded = json_decode($payload, true, 512, JSON_THROW_ON_ERROR);
        } catch (JsonException $e) {
            throw new SerializationException(
                sprintf('Failed to deserialize JSON payload: %s', $e->getMessage()),
                (int) $e->getCode(),
                $e
            );
        }

        if (! is_array($decoded)) {
            throw new SerializationException('Decoded JSON payload must be an object or array.');
        }

        return $decoded;
    }
}
