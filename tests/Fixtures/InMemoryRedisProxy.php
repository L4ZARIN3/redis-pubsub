<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures;

use Hyperf\Redis\Pool\PoolFactory;
use Hyperf\Redis\RedisProxy;
use RuntimeException;

use function is_array;

class InMemoryRedisProxy extends RedisProxy
{
    /** @var array<string, mixed> */
    public array $store = [];

    /** @var array<string, int> */
    public array $ttls = [];

    /** @var list<array{channel: string, message: string, pool: string}> */
    public array $published = [];

    /** @var list<string> */
    public array $deletedKeys = [];

    public bool|int $publishReturn = 1;

    public bool $throwOnPublish = false;

    public bool $throwOnDel = false;

    public function __construct(string $pool = 'default')
    {
        $this->poolName = $pool;
    }

    public function getPoolName(): string
    {
        return $this->poolName;
    }

    public function set(string $key, mixed $value, mixed $options = null): bool
    {
        $nx = is_array($options) && in_array('nx', $options, true);
        if ($nx && array_key_exists($key, $this->store)) {
            return false;
        }

        $this->store[$key] = $value;
        if (is_array($options) && isset($options['ex'])) {
            $this->ttls[$key] = (int) $options['ex'];
        }

        return true;
    }

    public function get(string $key): mixed
    {
        return $this->store[$key] ?? false;
    }

    public function del(array|string $key, string ...$otherKeys): int
    {
        if ($this->throwOnDel) {
            throw new RuntimeException('Simulated Redis DEL failure.');
        }

        $keys = is_array($key) ? $key : [$key, ...$otherKeys];
        $deleted = 0;

        foreach ($keys as $k) {
            $this->deletedKeys[] = $k;
            if (array_key_exists($k, $this->store)) {
                unset($this->store[$k], $this->ttls[$k]);
                ++$deleted;
            }
        }

        return $deleted;
    }

    public function publish(string $channel, string $message): int|false
    {
        if ($this->throwOnPublish) {
            throw new RuntimeException('Simulated Redis PUBLISH failure.');
        }

        if ($this->publishReturn === false) {
            return false;
        }

        $this->published[] = [
            'channel' => $channel,
            'message' => $message,
            'pool' => $this->poolName,
        ];

        return $this->publishReturn;
    }
}
