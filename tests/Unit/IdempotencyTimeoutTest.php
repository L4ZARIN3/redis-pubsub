<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Unit;

use Hyperf\Config\Config;
use Hyperf\Context\Context;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Di\Aop\Pipeline;
use Hyperf\Di\Aop\ProceedingJoinPoint;
use Hyperf\Di\Container;
use Hyperf\Di\Definition\DefinitionSource;
use Hyperf\Testing\Concerns\RunTestsInCoroutine;
use HyperfRedisPubSub\Aspect\ConcurrencyAndTimeoutAspect;
use HyperfRedisPubSub\Aspect\IdempotencyAspect;
use HyperfRedisPubSub\Discovery\HandlerDefinition;
use HyperfRedisPubSub\Discovery\HandlerType;
use HyperfRedisPubSub\Dispatcher\MessageContext;
use HyperfRedisPubSub\Exception\HandlerTimeoutException;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisFactory;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisProxy;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\OrderEventsSubscriber;
use PHPUnit\Framework\TestCase;

class IdempotencyTimeoutTest extends TestCase
{
    use RunTestsInCoroutine;

    protected function setUp(): void
    {
        parent::setUp();
        Context::destroy(MessageContext::CONTEXT_KEY);
    }

    public function testTimeoutKeepsIdempotencyKeyToAvoidDoubleProcessing(): void
    {
        $pool = new InMemoryRedisProxy('default');
        $factory = new InMemoryRedisFactory(['default' => $pool]);
        $config = new Config([
            'redis_pubsub' => [
                'connections' => ['default' => ['publish_pool' => 'default']],
                'idempotency' => ['prefix' => 'to:idemp:'],
            ],
        ]);
        $container = new Container(new DefinitionSource([]));

        $handler = new HandlerDefinition(
            id: 'test::to_idemp',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            connection: 'default',
            target: 'orders:created',
            idempotent: true,
            idempotencyKey: 'event_id',
            idempotencyTtl: 120,
            timeout: 0.05,
        );

        $idempotency = new IdempotencyAspect($config, $factory);
        $concurrency = new ConcurrencyAndTimeoutAspect();
        $executions = 0;

        $dispatch = static function () use ($idempotency, $concurrency, $container, $handler, &$executions): void {
            Context::set(MessageContext::CONTEXT_KEY, new MessageContext(
                handler: $handler,
                channel: 'orders:created',
                pattern: null,
                connection: 'default',
                payload: ['event_id' => 'evt-to'],
                rawPayload: '{"event_id":"evt-to"}',
            ));

            $jp = new ProceedingJoinPoint(
                originalMethod: static function () use (&$executions): void {
                    ++$executions;
                    Coroutine::sleep(0.3);
                },
                className: OrderEventsSubscriber::class,
                methodName: 'onOrderCreated',
                arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
            );

            (new Pipeline($container))
                ->via('process')
                ->through([$idempotency, $concurrency])
                ->send($jp)
                ->then(static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod());
        };

        try {
            $dispatch();
            self::fail('Expected HandlerTimeoutException on first delivery.');
        } catch (HandlerTimeoutException) {
        }

        Coroutine::sleep(0.35); // let the orphaned child coroutine finish
        self::assertSame(1, $executions);

        // Redelivery of the same event_id must be deduplicated (key retained after timeout).
        try {
            $dispatch();
        } catch (HandlerTimeoutException) {
        }
        Coroutine::sleep(0.05);

        self::assertSame(1, $executions, 'Redelivery after timeout must not double-process.');
        self::assertNotEmpty($pool->store, 'Idempotency key must be retained after a timeout.');
        self::assertSame([], $pool->deletedKeys);
    }
}
