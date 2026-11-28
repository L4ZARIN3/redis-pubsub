<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Unit;

use Hyperf\Config\Config;
use Hyperf\Context\Context;
use Hyperf\Di\Aop\ProceedingJoinPoint;
use HyperfRedisPubSub\Aspect\IdempotencyAspect;
use HyperfRedisPubSub\Discovery\HandlerDefinition;
use HyperfRedisPubSub\Discovery\HandlerType;
use HyperfRedisPubSub\Dispatcher\MessageContext;
use HyperfRedisPubSub\Exception\SerializationException;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisFactory;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisProxy;
use HyperfRedisPubSub\Tests\Fixtures\InvalidOrderStateException;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\OrderEventsSubscriber;
use PHPUnit\Framework\TestCase;
use RuntimeException;

class IdempotencyAspectTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();
        Context::destroy(MessageContext::CONTEXT_KEY);
    }

    public function testDeduplicatesDuplicateMessagesAndRetainsKeyOnSuccess(): void
    {
        $pool = new InMemoryRedisProxy('custom_pool');
        $factory = new InMemoryRedisFactory(['custom_pool' => $pool]);
        $config = new Config([
            'redis_pubsub' => [
                'connections' => [
                    'default' => ['publish_pool' => 'custom_pool'],
                ],
                'idempotency' => ['prefix' => 'test:idemp:'],
            ],
        ]);

        $handler = new HandlerDefinition(
            id: 'test::idemp',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            connection: 'default',
            target: 'orders:created',
            idempotent: true,
            idempotencyKey: 'data.uuid',
            idempotencyTtl: 300,
        );

        $aspect = new IdempotencyAspect($config, $factory);
        $executions = 0;

        $runOnce = function (string $uuid) use ($aspect, $handler, &$executions): void {
            $payload = ['data' => ['uuid' => $uuid]];
            Context::set(MessageContext::CONTEXT_KEY, new MessageContext(
                handler: $handler,
                channel: 'orders:created',
                pattern: null,
                connection: 'default',
                payload: $payload,
                rawPayload: json_encode($payload, JSON_THROW_ON_ERROR),
            ));

            $jp = new ProceedingJoinPoint(
                originalMethod: static function () use (&$executions): string {
                    ++$executions;
                    return 'ok';
                },
                className: OrderEventsSubscriber::class,
                methodName: 'onOrderCreated',
                arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
            );
            $jp->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

            $aspect->process($jp);
        };

        $runOnce('uuid-1');
        $runOnce('uuid-1'); // duplicate!
        $runOnce('uuid-2'); // distinct key

        self::assertSame(2, $executions);
        self::assertCount(2, $pool->store);
        foreach ($pool->store as $key => $val) {
            self::assertStringStartsWith('test:idemp:', $key);
            self::assertSame('1', $val);
            self::assertSame(300, $pool->ttls[$key]);
        }
    }

    public function testReleasesKeyOnNonIgnoredExceptionAndKeepsKeyOnIgnoredException(): void
    {
        $pool = new InMemoryRedisProxy('default');
        $factory = new InMemoryRedisFactory(['default' => $pool]);
        $config = new Config([]);

        $handler = new HandlerDefinition(
            id: 'test::idemp_err',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            connection: 'default',
            target: 'orders:created',
            idempotent: true,
            idempotencyKey: 'event_id',
            idempotencyTtl: 120,
            ignoreExceptions: [InvalidOrderStateException::class],
        );

        $aspect = new IdempotencyAspect($config, $factory);

        // 1. Non-ignored RuntimeException -> releases key!
        Context::set(MessageContext::CONTEXT_KEY, new MessageContext(
            handler: $handler,
            channel: 'orders:created',
            pattern: null,
            connection: 'default',
            payload: ['event_id' => 'evt-fail'],
            rawPayload: '{"event_id":"evt-fail"}',
        ));

        $jpFail = new ProceedingJoinPoint(
            originalMethod: static function (): void {
                throw new RuntimeException('DB dead');
            },
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
        );
        $jpFail->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        try {
            $aspect->process($jpFail);
            self::fail('Expected RuntimeException');
        } catch (RuntimeException) {
            self::assertSame([], $pool->store);
            self::assertCount(1, $pool->deletedKeys);
        }

        // 2. Ignored InvalidOrderStateException -> keeps key!
        Context::set(MessageContext::CONTEXT_KEY, new MessageContext(
            handler: $handler,
            channel: 'orders:created',
            pattern: null,
            connection: 'default',
            payload: ['event_id' => 'evt-ignored'],
            rawPayload: '{"event_id":"evt-ignored"}',
        ));

        $jpIgnored = new ProceedingJoinPoint(
            originalMethod: static function (): void {
                throw new InvalidOrderStateException('Already processed state');
            },
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
        );
        $jpIgnored->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        try {
            $aspect->process($jpIgnored);
            self::fail('Expected InvalidOrderStateException');
        } catch (InvalidOrderStateException) {
            self::assertCount(1, $pool->store);
            self::assertCount(1, $pool->deletedKeys); // still just the 1 from earlier
        }
    }

    public function testThrowsSerializationExceptionWhenExplicitIdempotencyKeyIsMissing(): void
    {
        $factory = new InMemoryRedisFactory();
        $aspect = new IdempotencyAspect(new Config([]), $factory);

        $handler = new HandlerDefinition(
            id: 'test::missing_key',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            connection: 'default',
            target: 'orders:created',
            idempotent: true,
            idempotencyKey: 'data.uuid',
        );

        Context::set(MessageContext::CONTEXT_KEY, new MessageContext(
            handler: $handler,
            channel: 'orders:created',
            pattern: null,
            connection: 'default',
            payload: ['other' => 1],
            rawPayload: '{"other":1}',
        ));

        $jp = new ProceedingJoinPoint(
            originalMethod: static fn (): string => 'ok',
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
        );
        $jp->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        $this->expectException(SerializationException::class);
        $aspect->process($jp);
    }

    public function testHashesRawPayloadWhenIdempotencyKeyIsNull(): void
    {
        $pool = new InMemoryRedisProxy('default');
        $factory = new InMemoryRedisFactory(['default' => $pool]);
        $aspect = new IdempotencyAspect(new Config([]), $factory);

        $handler = new HandlerDefinition(
            id: 'test::no_key',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            connection: 'default',
            target: 'orders:created',
            idempotent: true,
            idempotencyKey: null,
        );

        $executions = 0;
        for ($i = 0; $i < 2; ++$i) {
            Context::set(MessageContext::CONTEXT_KEY, new MessageContext(
                handler: $handler,
                channel: 'orders:created',
                pattern: null,
                connection: 'default',
                payload: ['a' => 1],
                rawPayload: '{"a":1}',
            ));

            $jp = new ProceedingJoinPoint(
                originalMethod: static function () use (&$executions): void {
                    ++$executions;
                },
                className: OrderEventsSubscriber::class,
                methodName: 'onOrderCreated',
                arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
            );
            $jp->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();
            $aspect->process($jp);
        }

        self::assertSame(1, $executions);
    }
}
