<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Unit;

use DateTimeImmutable;
use Hyperf\Config\Config;
use Hyperf\Context\Context;
use Hyperf\Coordinator\Constants;
use Hyperf\Coordinator\CoordinatorManager;
use Hyperf\Di\Aop\ProceedingJoinPoint;
use Hyperf\Di\Container;
use Hyperf\Di\Definition\DefinitionSource;
use Hyperf\Testing\Concerns\RunTestsInCoroutine;
use HyperfRedisPubSub\Aspect\RetryAndDeadLetterAspect;
use HyperfRedisPubSub\Discovery\HandlerDefinition;
use HyperfRedisPubSub\Discovery\HandlerType;
use HyperfRedisPubSub\Dispatcher\ExecutionToken;
use HyperfRedisPubSub\Dispatcher\MessageContext;
use HyperfRedisPubSub\Publisher\RedisPubSub;
use HyperfRedisPubSub\Serializer\JsonSerializer;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisFactory;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisProxy;
use HyperfRedisPubSub\Tests\Fixtures\InvalidOrderStateException;
use HyperfRedisPubSub\Tests\Fixtures\SpyLogger;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\OrderEventsSubscriber;
use PHPUnit\Framework\TestCase;
use RuntimeException;

class RetryAndDeadLetterAspectTest extends TestCase
{
    use RunTestsInCoroutine;

    protected function setUp(): void
    {
        parent::setUp();
        CoordinatorManager::clear(Constants::WORKER_EXIT);
        Context::destroy(MessageContext::CONTEXT_KEY);
    }

    public function testRetriesWithExponentialBackoffAndSucceedsBeforeExhaustion(): void
    {
        $pool = new InMemoryRedisProxy('default');
        $publisher = new RedisPubSub(new Config([]), new InMemoryRedisFactory(['default' => $pool]), new JsonSerializer());
        $aspect = new RetryAndDeadLetterAspect($publisher, new Container(new DefinitionSource([])));

        $handler = new HandlerDefinition(
            id: 'test::retry_ok',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            connection: 'default',
            target: 'orders:created',
            retry: 3,
            retryDelayMs: 15,
            backoffMultiplier: 2.0,
            deadLetterChannel: 'orders:dlq',
        );

        Context::set(MessageContext::CONTEXT_KEY, new MessageContext(
            handler: $handler,
            channel: 'orders:created',
            pattern: null,
            connection: 'default',
            payload: ['id' => 1],
            rawPayload: '{"id":1}',
        ));

        $attempts = 0;
        $jp = new ProceedingJoinPoint(
            originalMethod: static function () use (&$attempts): string {
                ++$attempts;
                if ($attempts < 3) {
                    throw new RuntimeException('Transient #' . $attempts);
                }

                return 'succeeded';
            },
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
        );
        $jp->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        $startNs = hrtime(true);
        $result = $aspect->process($jp);
        $elapsedMs = (hrtime(true) - $startNs) / 1_000_000;

        self::assertSame('succeeded', $result);
        self::assertSame(3, $attempts);
        // Attempt 1 fail -> 15ms; Attempt 2 fail -> 30ms => >= 40ms
        self::assertGreaterThanOrEqual(40.0, $elapsedMs);
        self::assertCount(0, $pool->published);
    }

    public function testExhaustedRetriesPublishesFullDeadLetterEnvelopeAndRethrows(): void
    {
        $dlqPool = new InMemoryRedisProxy('dlq_pool');
        $factory = new InMemoryRedisFactory(['dlq_pool' => $dlqPool]);
        $config = new Config([
            'redis_pubsub' => [
                'connections' => [
                    'orders' => ['publish_pool' => 'dlq_pool'],
                ],
            ],
        ]);
        $serializer = new JsonSerializer();
        $publisher = new RedisPubSub($config, $factory, $serializer);
        $aspect = new RetryAndDeadLetterAspect($publisher, new Container(new DefinitionSource([])));

        $handler = new HandlerDefinition(
            id: 'test::dlq',
            type: HandlerType::Pattern,
            className: OrderEventsSubscriber::class,
            methodName: 'onAnyOrderAudit',
            connection: 'orders',
            target: 'orders:audit.*',
            retry: 2,
            retryDelayMs: 5,
            backoffMultiplier: 2.0,
            deadLetterChannel: 'orders:dlq',
        );

        $payload = ['order_id' => 77, 'action' => 'refund'];
        Context::set(MessageContext::CONTEXT_KEY, new MessageContext(
            handler: $handler,
            channel: 'orders:audit.refund',
            pattern: 'orders:audit.*',
            connection: 'orders',
            payload: $payload,
            rawPayload: '{"order_id":77,"action":"refund"}',
        ));

        $attempts = 0;
        $jp = new ProceedingJoinPoint(
            originalMethod: static function () use (&$attempts): void {
                ++$attempts;
                throw new RuntimeException('Permanent outage');
            },
            className: OrderEventsSubscriber::class,
            methodName: 'onAnyOrderAudit',
            arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
        );
        $jp->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        try {
            $aspect->process($jp);
            self::fail('Expected RuntimeException after retries exhausted.');
        } catch (RuntimeException $e) {
            self::assertSame('Permanent outage', $e->getMessage());
        }

        // 1 initial + 2 retries = 3 total attempts
        self::assertSame(3, $attempts);
        self::assertCount(1, $dlqPool->published);
        self::assertSame('orders:dlq', $dlqPool->published[0]['channel']);
        self::assertSame('dlq_pool', $dlqPool->published[0]['pool']);

        $envelope = $serializer->deserialize($dlqPool->published[0]['message']);
        self::assertSame('orders:audit.refund', $envelope['original_channel']);
        self::assertSame('orders:audit.*', $envelope['pattern']);
        self::assertSame($payload, $envelope['payload']);
        self::assertSame(RuntimeException::class, $envelope['exception_class']);
        self::assertSame('Permanent outage', $envelope['exception_message']);
        self::assertSame(3, $envelope['attempts']);
        self::assertInstanceOf(DateTimeImmutable::class, new DateTimeImmutable((string) $envelope['failed_at']));
    }

    public function testIgnoreExceptionsSkipsRetriesAndDeadLetterChannel(): void
    {
        $pool = new InMemoryRedisProxy('default');
        $publisher = new RedisPubSub(new Config([]), new InMemoryRedisFactory(['default' => $pool]), new JsonSerializer());
        $aspect = new RetryAndDeadLetterAspect($publisher, new Container(new DefinitionSource([])));

        $handler = new HandlerDefinition(
            id: 'test::ignored',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            connection: 'default',
            target: 'orders:created',
            retry: 5,
            retryDelayMs: 50,
            deadLetterChannel: 'orders:dlq',
            ignoreExceptions: [InvalidOrderStateException::class],
        );

        Context::set(MessageContext::CONTEXT_KEY, new MessageContext(
            handler: $handler,
            channel: 'orders:created',
            pattern: null,
            connection: 'default',
            payload: [],
            rawPayload: '{}',
        ));

        $attempts = 0;
        $jp = new ProceedingJoinPoint(
            originalMethod: static function () use (&$attempts): void {
                ++$attempts;
                throw new InvalidOrderStateException('Ignored domain state');
            },
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
        );
        $jp->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        try {
            $aspect->process($jp);
            self::fail('Expected InvalidOrderStateException');
        } catch (InvalidOrderStateException) {
            self::assertSame(1, $attempts);
            self::assertCount(0, $pool->published);
        }
    }

    public function testCancelledExecutionTokenHaltsRetriesAndSkipsDlqAndDlqErrorsAreLogged(): void
    {
        $pool = new InMemoryRedisProxy('default');
        $pool->throwOnPublish = true;
        $logger = new SpyLogger();
        $publisher = new RedisPubSub(new Config([]), new InMemoryRedisFactory(['default' => $pool]), new JsonSerializer());
        $aspect = new RetryAndDeadLetterAspect($publisher, new Container(new DefinitionSource([])), $logger);

        $handler = new HandlerDefinition(
            id: 'test::token',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            connection: 'default',
            target: 'orders:created',
            retry: 3,
            retryDelayMs: 10,
            deadLetterChannel: 'orders:dlq',
        );

        // Cancelled token skips retries & DLQ
        $ctx = new MessageContext($handler, 'orders:created', null, 'default', [], '{}');
        $ctx->executionToken = new ExecutionToken();
        Context::set(MessageContext::CONTEXT_KEY, $ctx);

        $attempts = 0;
        $jp = new ProceedingJoinPoint(
            originalMethod: static function () use (&$attempts, $ctx): void {
                ++$attempts;
                $ctx->executionToken?->cancel();
                throw new RuntimeException('slow error');
            },
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
        );
        $jp->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        try {
            $aspect->process($jp);
            self::fail('Expected RuntimeException');
        } catch (RuntimeException) {
            self::assertSame(1, $attempts);
            self::assertCount(0, $logger->records);
        }

        // DLQ publish failure logs error instead of masking handler exception
        $ctx2 = new MessageContext($handler, 'orders:created', null, 'default', [], '{}');
        Context::set(MessageContext::CONTEXT_KEY, $ctx2);
        $jp2 = new ProceedingJoinPoint(
            originalMethod: static function (): void {
                throw new RuntimeException('handler boom');
            },
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
        );
        $jp2->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        try {
            $aspect->process($jp2);
            self::fail('Expected RuntimeException');
        } catch (RuntimeException $e) {
            self::assertSame('handler boom', $e->getMessage());
            self::assertCount(1, $logger->records);
            self::assertSame('error', $logger->records[0]['level']);
        }
    }

    public function testZeroArgHandlerDeadLetterEnvelopePreservesRawOrDecodedPayload(): void
    {
        $pool = new InMemoryRedisProxy('default');
        $serializer = new JsonSerializer();
        $publisher = new RedisPubSub(new Config([]), new InMemoryRedisFactory(['default' => $pool]), $serializer);
        $aspect = new RetryAndDeadLetterAspect($publisher, new Container(new DefinitionSource([])));

        $handler = new HandlerDefinition(
            id: 'test::zero_arg_dlq',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onRawPing',
            connection: 'default',
            target: 'raw.ping',
            retry: 0,
            deadLetterChannel: 'raw.dlq',
            expectsPayload: false,
        );

        Context::set(MessageContext::CONTEXT_KEY, new MessageContext(
            handler: $handler,
            channel: 'raw.ping',
            pattern: null,
            connection: 'default',
            payload: [],
            rawPayload: 'plain-text-ping',
        ));

        $jp = new ProceedingJoinPoint(
            originalMethod: static function (): void {
                throw new RuntimeException('ping failed');
            },
            className: OrderEventsSubscriber::class,
            methodName: 'onRawPing',
            arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
        );
        $jp->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        try {
            $aspect->process($jp);
            self::fail('Expected RuntimeException');
        } catch (RuntimeException) {
            $envelope = $serializer->deserialize($pool->published[0]['message']);
            self::assertSame('plain-text-ping', $envelope['payload']);
        }
    }
}
