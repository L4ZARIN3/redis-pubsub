<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Unit;

use Hyperf\Config\Config;
use Hyperf\Di\Annotation\AnnotationCollector;
use Hyperf\Di\Annotation\AnnotationReader;
use Hyperf\Di\Annotation\Scanner;
use Hyperf\Di\Annotation\ScanConfig;
use Hyperf\Di\ScanHandler\NullScanHandler;
use HyperfRedisPubSub\Discovery\HandlerRegistry;
use HyperfRedisPubSub\Discovery\HandlerType;
use HyperfRedisPubSub\Exception\InvalidHandlerException;
use HyperfRedisPubSub\Tests\Fixtures\MutableOrderDto;
use HyperfRedisPubSub\Tests\Fixtures\OrderCreatedEvent;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\EmptyChannelSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\IncompatibleDtoArraySubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\InvalidConcurrencySubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\InvalidFirstParamTypeSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\InvalidReconnectParamsSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\InvalidSecondParamTypeSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\MissingDtoClassSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\NegativeRetrySubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\NonThrowableIgnoreExceptionSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\ObjectWithoutDtoSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\OrderEventsSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\PrivateMethodSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\RepeatableSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\StandaloneSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\StaticMethodSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\TooManyParamsSubscriber;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use ReflectionClass;

require_once __DIR__ . '/../Fixtures/Subscribers/InvalidSubscribers.php';

class HandlerRegistryDiscoveryTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();
        AnnotationCollector::clear();
    }

    public function testDiscoversViaAnnotationCollectorAndMergesClassAndMethodDefaults(): void
    {
        $scanner = new Scanner(new ScanConfig(false, ''), new NullScanHandler());
        $reader = new AnnotationReader();

        $scanner->collect($reader, new ReflectionClass(OrderEventsSubscriber::class));
        $scanner->collect($reader, new ReflectionClass(StandaloneSubscriber::class));
        $scanner->collect($reader, new ReflectionClass(RepeatableSubscriber::class));

        $registry = new HandlerRegistry(new Config([
            'redis_pubsub' => [
                'default' => 'default',
                'consumer' => [
                    'enabled_groups' => ['*'],
                ],
            ],
        ]));

        self::assertTrue($registry->hasMessageHandlers());
        self::assertSame(['default', 'analytics'], $registry->getConnections());

        // Prefixed channels and non-prefixed channel
        self::assertSame(
            ['orders:created', 'orders:status.changed', 'raw.ping', 'standalone.explicit', 'standalone.ping'],
            $registry->getChannels('default')
        );
        self::assertSame(['orders:audit.*'], $registry->getPatterns('default'));
        self::assertSame(['events:click', 'events:view'], $registry->getChannels('analytics'));
        self::assertSame(['events:user.*', 'system.*'], $registry->getPatterns('analytics'));

        // Class -> method inheritance merge on onOrderCreated
        $created = $registry->getMessageHandlers('default', 'orders:created')[0];
        self::assertSame(HandlerType::Message, $created->type);
        self::assertSame('default', $created->connection);
        self::assertSame('order-projections', $created->group);
        self::assertTrue($created->concurrent);
        self::assertSame(2, $created->retry); // inherited
        self::assertSame(10, $created->retryDelayMs); // inherited
        self::assertSame(2.0, $created->backoffMultiplier); // inherited
        self::assertSame(2.0, $created->timeout); // inherited
        self::assertSame('orders:dlq', $created->deadLetterChannel); // inherited
        self::assertTrue($created->log); // inherited
        self::assertTrue($created->idempotent); // method
        self::assertSame('event_id', $created->idempotencyKey); // method
        self::assertSame(300, $created->idempotencyTtl); // method
        self::assertSame(5, $created->maxConcurrency); // method
        self::assertSame(OrderCreatedEvent::class, $created->dtoClass);
        self::assertTrue($created->firstParamRequiresDtoClass);
        self::assertSame(['event'], $created->parameterNames);
        self::assertNotNull($created->dtoMetadata);

        // Method override on onOrderPaid
        $paid = $registry->getMessageHandlers('default', 'orders:status.changed')[0];
        self::assertSame(3, $paid->retry); // overridden
        self::assertSame(1.5, $paid->backoffMultiplier); // overridden
        self::assertSame(['meta.new_status' => 'paid'], $paid->filter);
        self::assertNull($paid->dtoClass);
        self::assertFalse($paid->firstParamRequiresDtoClass);
        self::assertSame(['payload', 'channel'], $paid->parameterNames);

        // Method override on onRawPing (usePrefix: false, log: false, 0 params)
        $rawPing = $registry->getMessageHandlers('default', 'raw.ping')[0];
        self::assertFalse($rawPing->log);
        self::assertFalse($rawPing->expectsPayload);
        self::assertSame(0, $rawPing->parameterCount);

        // Explicit DTO on untyped param in StandaloneSubscriber (no #[RedisSubscriber])
        $explicit = $registry->getMessageHandlers('default', 'standalone.explicit')[0];
        self::assertSame(MutableOrderDto::class, $explicit->dtoClass);
        self::assertFalse($explicit->firstParamRequiresDtoClass);
        self::assertNull($explicit->group);
        self::assertTrue($explicit->concurrent);
        self::assertFalse($explicit->log);

        // Lifecycle handlers: OrderEventsSubscriber binds to 'default'; StandaloneSubscriber (no class attr) binds to null (any!)
        $defaultReconnects = $registry->getReconnectHandlers('default');
        self::assertCount(2, $defaultReconnects);
        self::assertSame(20, $defaultReconnects[0]->delayMs);

        $analyticsReconnects = $registry->getReconnectHandlers('analytics');
        self::assertCount(1, $analyticsReconnects);
        self::assertSame(StandaloneSubscriber::class, $analyticsReconnects[0]->className);

        self::assertCount(2, $registry->getDisconnectHandlers('default'));
        self::assertCount(1, $registry->getDisconnectHandlers('analytics'));
    }

    public function testGroupFilteringDisablesUnselectedGroups(): void
    {
        $scanner = new Scanner(new ScanConfig(false, ''), new NullScanHandler());
        $reader = new AnnotationReader();

        $scanner->collect($reader, new ReflectionClass(OrderEventsSubscriber::class));
        $scanner->collect($reader, new ReflectionClass(StandaloneSubscriber::class));
        $scanner->collect($reader, new ReflectionClass(RepeatableSubscriber::class));

        $registry = new HandlerRegistry(new Config([
            'redis_pubsub' => [
                'consumer' => [
                    'enabled_groups' => ['order-projections'],
                ],
            ],
        ]));

        self::assertSame(['default'], $registry->getConnections());
        self::assertSame(['orders:created', 'orders:status.changed', 'raw.ping'], $registry->getChannels('default'));
        self::assertSame([], $registry->getChannels('analytics'));
        self::assertCount(1, $registry->getReconnectHandlers('default'));
        self::assertCount(0, $registry->getReconnectHandlers('analytics'));

        // Empty enabled_groups disables everything
        $emptyRegistry = new HandlerRegistry(new Config([
            'redis_pubsub' => [
                'consumer' => [
                    'enabled_groups' => [],
                ],
            ],
        ]));
        self::assertFalse($emptyRegistry->hasMessageHandlers());
        self::assertTrue($emptyRegistry->isEmpty());
    }

    /**
     * @return iterable<string, array{0: class-string}>
     */
    public static function invalidSubscriberProvider(): iterable
    {
        yield 'private method' => [PrivateMethodSubscriber::class];
        yield 'static method' => [StaticMethodSubscriber::class];
        yield 'empty channel' => [EmptyChannelSubscriber::class];
        yield 'incompatible dto with array hint' => [IncompatibleDtoArraySubscriber::class];
        yield 'missing dto class' => [MissingDtoClassSubscriber::class];
        yield 'invalid first param type' => [InvalidFirstParamTypeSubscriber::class];
        yield 'too many params' => [TooManyParamsSubscriber::class];
        yield 'invalid second param type' => [InvalidSecondParamTypeSubscriber::class];
        yield 'invalid reconnect params' => [InvalidReconnectParamsSubscriber::class];
        yield 'negative retry' => [NegativeRetrySubscriber::class];
        yield 'invalid maxConcurrency' => [InvalidConcurrencySubscriber::class];
        yield 'object without explicit dto' => [ObjectWithoutDtoSubscriber::class];
        yield 'non-throwable ignoreExceptions' => [NonThrowableIgnoreExceptionSubscriber::class];
    }

    #[DataProvider('invalidSubscriberProvider')]
    public function testInvalidHandlersThrowInvalidHandlerException(string $subscriberClass): void
    {
        $registry = new HandlerRegistry(new Config([]), autoDiscover: false);

        $this->expectException(InvalidHandlerException::class);
        $registry->registerClass($subscriberClass);
    }
}
