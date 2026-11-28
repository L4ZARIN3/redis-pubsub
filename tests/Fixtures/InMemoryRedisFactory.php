<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures;

use Hyperf\Redis\Exception\InvalidRedisProxyException;
use Hyperf\Redis\RedisFactory;
use Hyperf\Redis\RedisProxy;

class InMemoryRedisFactory extends RedisFactory
{
    /**
     * @param array<string, InMemoryRedisProxy> $pools
     */
    public function __construct(private array $pools = [])
    {
        if (! isset($this->pools['default'])) {
            $this->pools['default'] = new InMemoryRedisProxy('default');
        }
    }

    public function get(string $poolName): RedisProxy
    {
        if (! isset($this->pools[$poolName])) {
            throw new InvalidRedisProxyException("Pool '{$poolName}' does not exist.");
        }

        return $this->pools[$poolName];
    }

    public function pool(string $poolName = 'default'): InMemoryRedisProxy
    {
        return $this->pools[$poolName] ??= new InMemoryRedisProxy($poolName);
    }
}
