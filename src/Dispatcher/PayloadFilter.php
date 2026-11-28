<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Dispatcher;

use stdClass;

use function array_key_exists;
use function is_array;

final class PayloadFilter
{
    private static ?stdClass $missing = null;

    /**
     * @param array<mixed> $payload
     * @param array<string, mixed> $filter
     */
    public static function matches(array $payload, array $filter): bool
    {
        foreach ($filter as $dotKey => $expected) {
            $actual = self::extract($payload, (string) $dotKey);
            if ($actual === self::missingSentinel() || $actual !== $expected) {
                return false;
            }
        }

        return true;
    }

    /**
     * @param array<mixed> $payload
     */
    public static function has(array $payload, string $dotKey): bool
    {
        return self::extract($payload, $dotKey) !== self::missingSentinel();
    }

    /**
     * @param array<mixed> $payload
     */
    public static function get(array $payload, string $dotKey, mixed $default = null): mixed
    {
        $value = self::extract($payload, $dotKey);

        return $value === self::missingSentinel() ? $default : $value;
    }

    /**
     * @param array<mixed> $payload
     */
    private static function extract(array $payload, string $dotKey): mixed
    {
        if (array_key_exists($dotKey, $payload)) {
            return $payload[$dotKey];
        }

        $segments = explode('.', $dotKey);
        $current = $payload;

        foreach ($segments as $segment) {
            if (! is_array($current) || ! array_key_exists($segment, $current)) {
                return self::missingSentinel();
            }
            $current = $current[$segment];
        }

        return $current;
    }

    private static function missingSentinel(): stdClass
    {
        return self::$missing ??= new stdClass();
    }
}
