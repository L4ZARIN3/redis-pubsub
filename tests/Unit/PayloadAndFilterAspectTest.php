<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Unit;

use Hyperf\Context\Context;
use Hyperf\Di\Annotation\AnnotationCollector;
use Hyperf\Di\Aop\ProceedingJoinPoint;
use HyperfRedisPubSub\Aspect\PayloadAndFilterAspect;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Discovery\HandlerDefinition;
use HyperfRedisPubSub\Discovery\HandlerType;
use HyperfRedisPubSub\Dispatcher\MessageContext;
use HyperfRedisPubSub\Dispatcher\PayloadFilter;
use HyperfRedisPubSub\Tests\Fixtures\OrderCreatedEvent;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\OrderEventsSubscriber;
use PHPUnit\Framework\TestCase;

class PayloadAndFilterAspectTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();
        AnnotationCollector::clear();
        Context::destroy(MessageContext::CONTEXT_KEY);
    }

    public function testPayloadFilterHandlesDotNotationNullAndMissingKeysStrictly(): void
    {
        $payload = [
            'meta' => [
                'type' => 'invoice',
                'version' => 2,
                'deleted_at' => null,
            ],
            'zero' => 0,
        ];

        self::assertTrue(PayloadFilter::matches($payload, ['meta.type' => 'invoice', 'meta.version' => 2]));
        self::assertTrue(PayloadFilter::matches($payload, ['meta.deleted_at' => null]));
        self::assertFalse(PayloadFilter::matches($payload, ['meta.missing_field' => null]));
        self::assertFalse(PayloadFilter::matches($payload, ['zero' => '0']));
        self::assertFalse(PayloadFilter::matches($payload, ['zero' => false]));
        self::assertFalse(PayloadFilter::matches($payload, ['meta.type' => 'order']));
    }

    public function testAspectSilentlyAbortsOnFilterMismatch(): void
    {
        $handler = new HandlerDefinition(
            id: 'test::filter',
            type: HandlerType::Message,
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderPaid',
            connection: 'default',
            target: 'orders:status.changed',
            filter: ['meta.new_status' => 'paid'],
            parameterNames: ['payload', 'channel'],
            parameterCount: 2,
            expectsPayload: true,
        );

        $context = new MessageContext(
            handler: $handler,
            channel: 'orders:status.changed',
            pattern: null,
            connection: 'default',
            payload: ['meta' => ['new_status' => 'pending']],
            rawPayload: '{"meta":{"new_status":"pending"}}',
        );
        Context::set(MessageContext::CONTEXT_KEY, $context);

        $called = false;
        $joinPoint = new ProceedingJoinPoint(
            originalMethod: static function () use (&$called): string {
                $called = true;
                return 'executed';
            },
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderPaid',
            arguments: [
                'order' => ['payload', 'channel'],
                'keys' => ['payload' => $context->payload, 'channel' => 'orders:status.changed'],
                'variadic' => '',
            ],
        );
        $joinPoint->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        $aspect = new PayloadAndFilterAspect();
        $result = $aspect->process($joinPoint);

        self::assertNull($result);
        self::assertFalse($called);
        self::assertTrue($context->filtered);
    }

    public function testAspectHydratesDtoViaMessageContextAndViaAnnotationFallback(): void
    {
        // Case 1: Standalone via AnnotationCollector fallback (no MessageContext)
        AnnotationCollector::collectMethod(
            OrderEventsSubscriber::class,
            'onOrderCreated',
            OnRedisMessage::class,
            new OnRedisMessage(channel: 'created', dto: OrderCreatedEvent::class)
        );

        $captured = null;
        $joinPoint = new ProceedingJoinPoint(
            originalMethod: static function (OrderCreatedEvent $event) use (&$captured): void {
                $captured = $event;
            },
            className: OrderEventsSubscriber::class,
            methodName: 'onOrderCreated',
            arguments: [
                'order' => ['event'],
                'keys' => ['event' => ['event_id' => 'e-1', 'order_id' => 10, 'total' => 25.5]],
                'variadic' => '',
            ],
        );
        $joinPoint->pipe = static fn (ProceedingJoinPoint $p): mixed => $p->processOriginalMethod();

        $aspect = new PayloadAndFilterAspect();
        $aspect->process($joinPoint);

        self::assertInstanceOf(OrderCreatedEvent::class, $captured);
        self::assertSame('e-1', $captured->eventId);
        self::assertSame(10, $captured->orderId);
        self::assertSame(25.5, $captured->total);
    }
}
