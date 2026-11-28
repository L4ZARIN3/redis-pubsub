<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Publisher;

use Hyperf\Contract\ConfigInterface;
use Hyperf\Redis\RedisFactory;
use HyperfRedisPubSub\Contract\PublisherInterface;
use HyperfRedisPubSub\Contract\SerializerInterface;
use HyperfRedisPubSub\Exception\PubSubConnectionException;
use Throwable;

use function array_key_exists;
use function is_array;
use function is_string;

class RedisPubSub implements PublisherInterface
{
    public function __construct(
        private readonly ConfigInterface $config,
        private readonly RedisFactory $redisFactory,
        private readonly SerializerInterface $serializer,
    ) {
    }

    public function publish(string $channel, array|object|string $payload, ?string $connection = null): int
    {
        $connectionName = $connection ?? (string) $this->config->get('redis_pubsub.default', 'default');

        $connections = $this->config->get('redis_pubsub.connections');
        if (
            is_array($connections)
            && $connections !== []
            && ! array_key_exists($connectionName, $connections)
        ) {
            throw new PubSubConnectionException(sprintf(
                'Redis Pub/Sub connection "%s" is not configured.',
                $connectionName
            ));
        }

        $poolName = (string) $this->config->get("redis_pubsub.connections.{$connectionName}.publish_pool", 'default');
        $encoded = is_string($payload) ? $payload : $this->serializer->serialize($payload);

        try {
            $redis = $this->redisFactory->get($poolName);
            $result = $redis->publish($channel, $encoded);
        } catch (Throwable $e) {
            throw new PubSubConnectionException(
                sprintf('Failed to publish message to channel "%s" on pool "%s": %s', $channel, $poolName, $e->getMessage()),
                (int) $e->getCode(),
                $e
            );
        }

        if ($result === false) {
            throw new PubSubConnectionException(sprintf(
                'Redis PUBLISH returned false for channel "%s" on pool "%s".',
                $channel,
                $poolName
            ));
        }

        return (int) $result;
    }
}
