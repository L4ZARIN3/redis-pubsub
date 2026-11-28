<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Unit;

use Hyperf\Context\Context;
use Hyperf\Di\Container;
use Hyperf\Di\Definition\DefinitionSource;
use Hyperf\Di\Aop\ProceedingJoinPoint;
use HyperfRedisPubSub\Aspect\ObservabilityAspect;
use HyperfRedisPubSub\Discovery\HandlerDefinition;
use HyperfRedisPubSub\Discovery\HandlerType;
use HyperfRedisPubSub\Dispatcher\MessageContext;
use HyperfRedisPubSub\Tests\Fixtures\SpyLogger;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\OrderEventsSubscriber;
use PHPUnit\Framework\TestCase;
use RuntimeException;

class ObservabilityAspectTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();
        Context::destroy(MessageContext::CONTEXT_KEY);
        Context::destroy(MessageContext::CORRELATION_ID_KEY);
        Context::destroy(MessageContext::MESSAGE_ID_KEY);
    }

    public function testInjectsContextIdsMeasuresLatencyAndLogsWhenEnabled(): void
    {
        $logger = new SpyLogger();
        $container = new Container(new DefinitionSource([]));
        $aspect = new ObservabilityAspect($container, $logger);

        $handler = new HandlerDefinition(
            id: 'test::obs',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            connection: 'default',
            target: 'orders:created',
            log: true,
        );

        Context::set(MessageContext::CONTEXT_KEY, new MessageContext(
            handler: $handler,
            channel: 'orders:created',
            pattern: null,
            connection: 'default',
            payload: ['correlation_id' => 'corr-xyz', 'event_id' => 'evt-999'],
            rawPayload: '{"correlation_id":"corr-xyz","event_id":"evt-999"}',
        ));

        $capturedCorr = null;
        $capturedMsg = null;

        $jp = new ProceedingJoinPoint(
            originalMethod: static function () use (&$capturedCorr, &$capturedMsg): string {
                $capturedCorr = Context::get(MessageContext::CORRELATION_ID_KEY);
                $capturedMsg = Context::get(MessageContext::MESSAGE_ID_KEY);
                return 'done';
            },
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
        );
        $jp->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        $result = $aspect->process($jp);

        self::assertSame('done', $result);
        self::assertSame('corr-xyz', $capturedCorr);
        self::assertSame('evt-999', $capturedMsg);
        // Context restored after execution
        self::assertNull(Context::get(MessageContext::CORRELATION_ID_KEY));
        self::assertNull(Context::get(MessageContext::MESSAGE_ID_KEY));

        self::assertCount(2, $logger->records);
        self::assertSame('info', $logger->records[0]['level']);
        self::assertSame('corr-xyz', $logger->records[0]['context']['correlation_id']);
        self::assertSame('info', $logger->records[1]['level']);
        self::assertArrayHasKey('latency_ms', $logger->records[1]['context']);
    }

    public function testGeneratesUuidsLogsErrorsAndSuppressesLogsWhenLogIsFalse(): void
    {
        $logger = new SpyLogger();
        $container = new Container(new DefinitionSource([]));
        $aspect = new ObservabilityAspect($container, $logger);

        // log: true on failure
        $handlerLog = new HandlerDefinition(
            id: 'test::obs_fail',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            connection: 'default',
            target: 'orders:created',
            log: true,
        );
        Context::set(MessageContext::CONTEXT_KEY, new MessageContext(
            handler: $handlerLog,
            channel: 'orders:created',
            pattern: null,
            connection: 'default',
            payload: [],
            rawPayload: '{}',
        ));

        $capturedCorr = null;
        $jpFail = new ProceedingJoinPoint(
            originalMethod: static function () use (&$capturedCorr): void {
                $capturedCorr = Context::get(MessageContext::CORRELATION_ID_KEY);
                throw new RuntimeException('Boom');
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
            self::assertMatchesRegularExpression('/^[0-9a-f-]{36}$/', (string) $capturedCorr);
            self::assertCount(2, $logger->records);
            self::assertSame('error', $logger->records[1]['level']);
            self::assertSame(RuntimeException::class, $logger->records[1]['context']['exception_class']);
        }

        // log: false emits zero logs
        $logger->records = [];
        $handlerQuiet = new HandlerDefinition(
            id: 'test::obs_quiet',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onRawPing',
            connection: 'default',
            target: 'raw.ping',
            log: false,
        );
        Context::set(MessageContext::CONTEXT_KEY, new MessageContext(
            handler: $handlerQuiet,
            channel: 'raw.ping',
            pattern: null,
            connection: 'default',
            payload: [],
            rawPayload: '{}',
        ));
        $jpQuiet = new ProceedingJoinPoint(
            originalMethod: static fn (): string => 'ok',
            className: OrderEventsSubscriber::class,
            methodName: 'onRawPing',
            arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
        );
        $jpQuiet->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        $aspect->process($jpQuiet);
        self::assertCount(0, $logger->records);
    }
}
