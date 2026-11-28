<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Unit;

use Hyperf\Config\Config;
use HyperfRedisPubSub\Exception\PubSubConnectionException;
use HyperfRedisPubSub\Exception\SerializationException;
use HyperfRedisPubSub\Publisher\RedisPubSub;
use HyperfRedisPubSub\Serializer\JsonSerializer;
use HyperfRedisPubSub\Tests\Fixtures\CustomerDto;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisFactory;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisProxy;
use PHPUnit\Framework\TestCase;

class JsonSerializerAndPublisherTest extends TestCase
{
    public function testJsonSerializerRoundTripAndErrors(): void
    {
        $serializer = new JsonSerializer();

        $json = $serializer->serialize(['event_id' => '1', 'url' => 'https://example.com/a', 'msg' => 'olá']);
        self::assertSame('{"event_id":"1","url":"https://example.com/a","msg":"olá"}', $json);

        $decoded = $serializer->deserialize($json);
        self::assertSame(['event_id' => '1', 'url' => 'https://example.com/a', 'msg' => 'olá'], $decoded);

        // Object serialization
        $dtoJson = $serializer->serialize(new CustomerDto('c1', 'a@b.com'));
        self::assertSame(['id' => 'c1', 'email' => 'a@b.com'], $serializer->deserialize($dtoJson));
    }

    public function testDeserializeRejectsEmptyInvalidAndScalarPayloads(): void
    {
        $serializer = new JsonSerializer();

        foreach (['', '{invalid', '123', '"hello"', 'true'] as $bad) {
            try {
                $serializer->deserialize($bad);
                self::fail("Expected SerializationException for input: {$bad}");
            } catch (SerializationException) {
                $this->addToAssertionCount(1);
            }
        }
    }

    public function testPublisherSerializesAndUsesConfiguredPublishPool(): void
    {
        $defaultPool = new InMemoryRedisProxy('default');
        $analyticsPool = new InMemoryRedisProxy('analytics_pool');

        $factory = new InMemoryRedisFactory([
            'default' => $defaultPool,
            'analytics_pool' => $analyticsPool,
        ]);

        $config = new Config([
            'redis_pubsub' => [
                'default' => 'default',
                'connections' => [
                    'default' => ['publish_pool' => 'default'],
                    'analytics' => ['publish_pool' => 'analytics_pool'],
                ],
            ],
        ]);

        $publisher = new RedisPubSub($config, $factory, new JsonSerializer());

        $count = $publisher->publish('orders:created', ['event_id' => 'evt-1', 'total' => 50]);
        self::assertSame(1, $count);
        self::assertCount(1, $defaultPool->published);
        self::assertSame('orders:created', $defaultPool->published[0]['channel']);
        self::assertSame('{"event_id":"evt-1","total":50}', $defaultPool->published[0]['message']);
        self::assertSame('default', $defaultPool->published[0]['pool']);

        // Named connection uses its own publish_pool
        $publisher->publish('analytics:click', 'raw-string-payload', 'analytics');
        self::assertCount(1, $analyticsPool->published);
        self::assertSame('raw-string-payload', $analyticsPool->published[0]['message']);
        self::assertSame('analytics_pool', $analyticsPool->published[0]['pool']);
    }

    public function testPublisherThrowsOnUnconfiguredConnectionOrPublishFailure(): void
    {
        $pool = new InMemoryRedisProxy('default');
        $factory = new InMemoryRedisFactory(['default' => $pool]);
        $config = new Config([
            'redis_pubsub' => [
                'default' => 'default',
                'connections' => [
                    'default' => ['publish_pool' => 'default'],
                ],
            ],
        ]);

        $publisher = new RedisPubSub($config, $factory, new JsonSerializer());

        try {
            $publisher->publish('ch', ['a' => 1], 'missing');
            self::fail('Expected PubSubConnectionException for unconfigured connection.');
        } catch (PubSubConnectionException) {
            $this->addToAssertionCount(1);
        }

        $pool->publishReturn = false;
        try {
            $publisher->publish('ch', ['a' => 1]);
            self::fail('Expected PubSubConnectionException when publish returns false.');
        } catch (PubSubConnectionException) {
            $this->addToAssertionCount(1);
        }

        $pool->publishReturn = 1;
        $pool->throwOnPublish = true;
        try {
            $publisher->publish('ch', ['a' => 1]);
            self::fail('Expected PubSubConnectionException when Redis throws.');
        } catch (PubSubConnectionException) {
            $this->addToAssertionCount(1);
        }

        // Misconfigured default connection name when connections map exists
        $badDefaultPublisher = new RedisPubSub(
            new Config([
                'redis_pubsub' => [
                    'default' => 'non_existent_default',
                    'connections' => [
                        'default' => ['publish_pool' => 'default'],
                    ],
                ],
            ]),
            $factory,
            new JsonSerializer()
        );
        $this->expectException(PubSubConnectionException::class);
        $badDefaultPublisher->publish('ch', ['a' => 1]);
    }
}
