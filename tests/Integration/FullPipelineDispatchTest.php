<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Integration;

use Hyperf\Config\Config;
use Hyperf\Contract\ConfigInterface;
use Hyperf\Coordinator\Constants;
use Hyperf\Coordinator\CoordinatorManager;
use Hyperf\Di\Annotation\AnnotationCollector;
use Hyperf\Di\Annotation\AnnotationReader;
use Hyperf\Di\Annotation\Scanner;
use Hyperf\Di\Annotation\ScanConfig;
use Hyperf\Di\Container;
use Hyperf\Di\Definition\DefinitionSource;
use Hyperf\Di\ScanHandler\NullScanHandler;
use Hyperf\Redis\RedisFactory;
use Hyperf\Testing\Concerns\RunTestsInCoroutine;
use HyperfRedisPubSub\ConfigProvider;
use HyperfRedisPubSub\Contract\MessageDispatcherInterface;
use HyperfRedisPubSub\Discovery\HandlerRegistry;
use HyperfRedisPubSub\Serializer\JsonSerializer;
use HyperfRedisPubSub\Subscriber\PubSubMessage;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisFactory;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisProxy;
use HyperfRedisPubSub\Tests\Fixtures\OrderCreatedEvent;
use HyperfRedisPubSub\Tests\Fixtures\OrderStatus;
use HyperfRedisPubSub\Tests\Fixtures\SpyLogger;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\OrderEventsSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\RepeatableSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\StandaloneSubscriber;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use ReflectionClass;
use RuntimeException;

class FullPipelineDispatchTest extends TestCase
{
    use RunTestsInCoroutine;

    protected function setUp(): void
    {
        parent::setUp();
        CoordinatorManager::clear(Constants::WORKER_EXIT);
        AnnotationCollector::clear();
    }

    public function testEndToEndPipelineDispatchAcrossAllAttributesAndAspects(): void
    {
        $pool = new InMemoryRedisProxy('default');
        $redisFactory = new InMemoryRedisFactory(['default' => $pool]);
        $logger = new SpyLogger();

        $config = new Config([
            'redis_pubsub' => [
                'default' => 'default',
                'connections' => [
                    'default' => ['publish_pool' => 'default'],
                    'analytics' => ['publish_pool' => 'default'],
                ],
                'consumer' => [
                    'enabled_groups' => ['*'],
                ],
                'idempotency' => [
                    'prefix' => 'e2e:idemp:',
                ],
            ],
        ]);

        $orderSub = new OrderEventsSubscriber();
        $standaloneSub = new StandaloneSubscriber();
        $repeatableSub = new RepeatableSubscriber();

        $dependencies = (new ConfigProvider())()['dependencies'];
        $dependencies[ConfigInterface::class] = static fn () => $config;
        $dependencies[RedisFactory::class] = static fn () => $redisFactory;
        $dependencies[LoggerInterface::class] = static fn () => $logger;
        $dependencies[OrderEventsSubscriber::class] = static fn () => $orderSub;
        $dependencies[StandaloneSubscriber::class] = static fn () => $standaloneSub;
        $dependencies[RepeatableSubscriber::class] = static fn () => $repeatableSub;

        $container = new Container(new DefinitionSource($dependencies));

        $scanner = new Scanner(new ScanConfig(false, ''), new NullScanHandler());
        $reader = new AnnotationReader();
        $scanner->collect($reader, new ReflectionClass(OrderEventsSubscriber::class));
        $scanner->collect($reader, new ReflectionClass(StandaloneSubscriber::class));
        $scanner->collect($reader, new ReflectionClass(RepeatableSubscriber::class));

        $registry = $container->get(HandlerRegistry::class);
        /** @var MessageDispatcherInterface $dispatcher */
        $dispatcher = $container->get(MessageDispatcherInterface::class);
        $serializer = new JsonSerializer();

        // 1. Retry -> succeed on 3rd attempt -> idempotency key retained -> duplicate skipped
        $orderSub->failUntilAttempt = 2;
        $createdHandler = $registry->getMessageHandlers('default', 'orders:created')[0];
        $createdJson = $serializer->serialize([
            'event_id' => 'evt-1',
            'order_id' => 101,
            'total' => 250.75,
            'status' => 'paid',
            'correlation_id' => 'corr-101',
        ]);

        $dispatcher->dispatch($createdHandler, new PubSubMessage('orders:created', $createdJson, null, 'default'));
        self::assertCount(1, $orderSub->received);
        self::assertSame(3, $orderSub->attempts);
        /** @var OrderCreatedEvent $hydrated */
        $hydrated = $orderSub->received[0]['event'];
        self::assertSame(OrderStatus::Paid, $hydrated->status);
        self::assertSame('corr-101', $orderSub->received[0]['correlation_id']);
        self::assertSame('evt-1', $orderSub->received[0]['message_id']);
        self::assertCount(1, $pool->store);

        // Duplicate delivery is ignored
        $dispatcher->dispatch($createdHandler, new PubSubMessage('orders:created', $createdJson, null, 'default'));
        self::assertCount(1, $orderSub->received);
        self::assertSame(3, $orderSub->attempts);

        // 2. Exhausted retries -> DLQ published & idempotency key released -> redelivery succeeds!
        $orderSub->attempts = 0;
        $orderSub->failUntilAttempt = 99;
        $failedJson = $serializer->serialize([
            'event_id' => 'evt-2',
            'order_id' => 102,
            'total' => 10.0,
        ]);

        try {
            $dispatcher->dispatch($createdHandler, new PubSubMessage('orders:created', $failedJson, null, 'default'));
            self::fail('Expected RuntimeException after retries exhausted.');
        } catch (RuntimeException) {
            self::assertSame(3, $orderSub->attempts); // 1 initial + 2 retries
            self::assertCount(1, $pool->published);
            self::assertSame('orders:dlq', $pool->published[0]['channel']);
            // Key for evt-2 was released! Only evt-1 remains in store.
            self::assertCount(1, $pool->store);
        }

        // Now recovery succeeds for evt-2 because idempotency key was released!
        $orderSub->failUntilAttempt = 0;
        $dispatcher->dispatch($createdHandler, new PubSubMessage('orders:created', $failedJson, null, 'default'));
        self::assertCount(2, $orderSub->received);
        self::assertCount(2, $pool->store);

        // 3. Ignored exception -> NO retry, NO DLQ, idempotency key KEPT
        $orderSub->attempts = 0;
        $orderSub->throwIgnored = true;
        $ignoredJson = $serializer->serialize([
            'event_id' => 'evt-3',
            'order_id' => 103,
            'total' => 5.0,
        ]);
        try {
            $dispatcher->dispatch($createdHandler, new PubSubMessage('orders:created', $ignoredJson, null, 'default'));
            self::fail('Expected InvalidOrderStateException');
        } catch (\HyperfRedisPubSub\Tests\Fixtures\InvalidOrderStateException) {
            self::assertSame(1, $orderSub->attempts);
            self::assertCount(1, $pool->published); // still 1 DLQ from earlier
            self::assertCount(3, $pool->store); // evt-3 kept!
        }

        // 4. Filter dot-notation (mismatch skipped, match executed)
        $paidHandler = $registry->getMessageHandlers('default', 'orders:status.changed')[0];
        $dispatcher->dispatch(
            $paidHandler,
            new PubSubMessage('orders:status.changed', '{"meta":{"new_status":"pending"}}', null, 'default')
        );
        self::assertCount(2, $orderSub->received);

        $dispatcher->dispatch(
            $paidHandler,
            new PubSubMessage('orders:status.changed', '{"meta":{"new_status":"paid"},"order_id":5}', null, 'default')
        );
        self::assertCount(3, $orderSub->received);
        self::assertSame('onOrderPaid', $orderSub->received[2]['method']);

        // 5. StandaloneSubscriber explicit DTO + 0-arg plain text
        $explicitHandler = $registry->getMessageHandlers('default', 'standalone.explicit')[0];
        $dispatcher->dispatch($explicitHandler, new PubSubMessage('standalone.explicit', '{"order_id":777}', null, 'default'));
        self::assertCount(1, $standaloneSub->calls);
        self::assertSame(777, $standaloneSub->calls[0]['payload']->orderId);

        $triggerHandler = $registry->getMessageHandlers('default', 'standalone.ping')[0];
        $dispatcher->dispatch($triggerHandler, new PubSubMessage('standalone.ping', 'not-json-plain-text', null, 'default'));
        self::assertCount(2, $standaloneSub->calls);

        // 6. Repeatable attributes on same method
        $clickHandler = $registry->getMessageHandlers('analytics', 'events:click')[0];
        $viewHandler = $registry->getMessageHandlers('analytics', 'events:view')[0];
        $dispatcher->dispatch($clickHandler, new PubSubMessage('events:click', '{"source":"web"}', null, 'analytics'));
        $dispatcher->dispatch($clickHandler, new PubSubMessage('events:click', '{"source":"mobile"}', null, 'analytics')); // filtered out!
        $dispatcher->dispatch($viewHandler, new PubSubMessage('events:view', '{"source":"mobile"}', null, 'analytics'));
        self::assertCount(2, $repeatableSub->handled);
        self::assertSame('events:click', $repeatableSub->handled[0]['channel']);
        self::assertSame('events:view', $repeatableSub->handled[1]['channel']);

        // Observability logged events
        self::assertNotEmpty($logger->records);
    }
}
