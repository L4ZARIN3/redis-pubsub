<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Unit;

use Hyperf\Config\Config;
use Hyperf\Context\Context;
use Hyperf\Coordinator\Constants;
use Hyperf\Coordinator\CoordinatorManager;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Di\Aop\Pipeline;
use Hyperf\Di\Aop\ProceedingJoinPoint;
use Hyperf\Di\Container;
use Hyperf\Di\Definition\DefinitionSource;
use Hyperf\Engine\Channel;
use Hyperf\Testing\Concerns\RunTestsInCoroutine;
use HyperfRedisPubSub\Aspect\ConcurrencyAndTimeoutAspect;
use HyperfRedisPubSub\Aspect\RetryAndDeadLetterAspect;
use HyperfRedisPubSub\Discovery\HandlerDefinition;
use HyperfRedisPubSub\Discovery\HandlerType;
use HyperfRedisPubSub\Dispatcher\MessageContext;
use HyperfRedisPubSub\Exception\HandlerTimeoutException;
use HyperfRedisPubSub\Publisher\RedisPubSub;
use HyperfRedisPubSub\Serializer\JsonSerializer;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisFactory;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisProxy;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\OrderEventsSubscriber;
use PHPUnit\Framework\TestCase;
use RuntimeException;

class ConcurrencyAndTimeoutAspectTest extends TestCase
{
    use RunTestsInCoroutine;

    protected function setUp(): void
    {
        parent::setUp();
        CoordinatorManager::clear(Constants::WORKER_EXIT);
        Context::destroy(MessageContext::CONTEXT_KEY);
    }

    public function testSemaphoreLimitsMaxConcurrencyAndReleasesOnException(): void
    {
        $aspect = new ConcurrencyAndTimeoutAspect();
        $handler = new HandlerDefinition(
            id: 'test::sem',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            connection: 'default',
            target: 'orders:created',
            maxConcurrency: 2,
        );

        $active = 0;
        $peak = 0;
        $done = new Channel(6);

        for ($i = 0; $i < 6; ++$i) {
            $shouldThrow = ($i === 1);
            Coroutine::create(static function () use ($aspect, $handler, &$active, &$peak, $done, $shouldThrow): void {
                Context::set(MessageContext::CONTEXT_KEY, new MessageContext(
                    handler: $handler,
                    channel: 'orders:created',
                    pattern: null,
                    connection: 'default',
                    payload: [],
                    rawPayload: '{}',
                ));

                $jp = new ProceedingJoinPoint(
                    originalMethod: static function () use (&$active, &$peak, $shouldThrow): string {
                        ++$active;
                        $peak = max($peak, $active);
                        Coroutine::sleep(0.03);
                        --$active;

                        if ($shouldThrow) {
                            throw new RuntimeException('fail inside slot');
                        }

                        return 'ok';
                    },
                    className: OrderEventsSubscriber::class,
                    methodName: 'onOrderCreated',
                    arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
                );
                $jp->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

                try {
                    $aspect->process($jp);
                    $done->push('ok');
                } catch (RuntimeException) {
                    $done->push('err');
                }
            });
        }

        $results = [];
        for ($i = 0; $i < 6; ++$i) {
            $results[] = $done->pop(2.0);
        }

        self::assertCount(6, $results);
        self::assertSame(2, $peak);
        self::assertSame(0, $active);
        self::assertContains('err', $results);
    }

    public function testTimeoutThrowsHandlerTimeoutExceptionAndCopiesContextToChildCoroutine(): void
    {
        $aspect = new ConcurrencyAndTimeoutAspect();
        $handler = new HandlerDefinition(
            id: 'test::timeout',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            connection: 'default',
            target: 'orders:created',
            timeout: 0.05,
            maxConcurrency: 1,
        );

        // 1. Fast handler inherits context and succeeds
        Context::set(MessageContext::CORRELATION_ID_KEY, 'corr-in-timeout');
        Context::set(MessageContext::CONTEXT_KEY, new MessageContext(
            handler: $handler,
            channel: 'orders:created',
            pattern: null,
            connection: 'default',
            payload: [],
            rawPayload: '{}',
        ));

        $copiedCorr = null;
        $fastJp = new ProceedingJoinPoint(
            originalMethod: static function () use (&$copiedCorr): string {
                $copiedCorr = Context::get(MessageContext::CORRELATION_ID_KEY);
                return 'fast-ok';
            },
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
        );
        $fastJp->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        self::assertSame('fast-ok', $aspect->process($fastJp));
        self::assertSame('corr-in-timeout', $copiedCorr);

        // 2. Slow handler times out and still releases semaphore slot!
        $slowJp = new ProceedingJoinPoint(
            originalMethod: static function (): string {
                Coroutine::sleep(0.3);
                return 'too-late';
            },
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
        );
        $slowJp->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        try {
            $aspect->process($slowJp);
            self::fail('Expected HandlerTimeoutException.');
        } catch (HandlerTimeoutException) {
            $this->addToAssertionCount(1);
        }

        // 3. Semaphore (capacity 1) must have been released after timeout!
        $afterJp = new ProceedingJoinPoint(
            originalMethod: static fn (): string => 'recovered',
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
        );
        $afterJp->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        self::assertSame('recovered', $aspect->process($afterJp));

        // Allow child coroutine from slow test to finish cleanly before test ends
        Coroutine::sleep(0.32);
    }

    public function testTimeoutCancelsLongRetrySleepImmediately(): void
    {
        $container = new Container(new DefinitionSource([]));
        $pool = new InMemoryRedisProxy('default');
        $publisher = new RedisPubSub(new Config([]), new InMemoryRedisFactory(['default' => $pool]), new JsonSerializer());
        $concurrencyAspect = new ConcurrencyAndTimeoutAspect();
        $retryAspect = new RetryAndDeadLetterAspect($publisher, $container);

        $handler = new HandlerDefinition(
            id: 'test::timeout_cancels_retry',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            connection: 'default',
            target: 'orders:created',
            retry: 3,
            retryDelayMs: 2000,
            timeout: 0.05,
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
                throw new RuntimeException('fail quickly');
            },
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
        );

        $startNs = hrtime(true);
        try {
            (new Pipeline($container))
                ->via('process')
                ->through([$concurrencyAspect, $retryAspect])
                ->send($jp)
                ->then(static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod());
            self::fail('Expected HandlerTimeoutException');
        } catch (HandlerTimeoutException) {
            $elapsedMs = (hrtime(true) - $startNs) / 1_000_000;
            self::assertLessThan(250.0, $elapsedMs);
        }

        // Wait a short moment to prove the child coroutine exited immediately instead of sleeping 2s
        Coroutine::sleep(0.03);
        self::assertSame(1, $attempts);
    }
}
