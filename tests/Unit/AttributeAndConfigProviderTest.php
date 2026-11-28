<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Unit;

use Attribute;
use Hyperf\Config\Config;
use Hyperf\Di\Annotation\AbstractAnnotation;
use Hyperf\Di\Annotation\AbstractMultipleAnnotation;
use Hyperf\Di\Annotation\AnnotationCollector;
use Hyperf\Di\Annotation\AnnotationReader;
use Hyperf\Di\Annotation\Scanner;
use Hyperf\Di\Annotation\ScanConfig;
use Hyperf\Di\Container;
use Hyperf\Di\Definition\DefinitionSource;
use Hyperf\Di\ScanHandler\NullScanHandler;
use Hyperf\Redis\RedisFactory;
use HyperfRedisPubSub\Aspect\ConcurrencyAndTimeoutAspect;
use HyperfRedisPubSub\Aspect\IdempotencyAspect;
use HyperfRedisPubSub\Aspect\ObservabilityAspect;
use HyperfRedisPubSub\Aspect\PayloadAndFilterAspect;
use HyperfRedisPubSub\Aspect\RetryAndDeadLetterAspect;
use HyperfRedisPubSub\Attribute\OnRedisDisconnect;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\OnRedisPattern;
use HyperfRedisPubSub\Attribute\OnRedisReconnect;
use HyperfRedisPubSub\Attribute\RedisSubscriber;
use HyperfRedisPubSub\ConfigProvider;
use HyperfRedisPubSub\Contract\MessageDispatcherInterface;
use HyperfRedisPubSub\Contract\PublisherInterface;
use HyperfRedisPubSub\Contract\SerializerInterface;
use HyperfRedisPubSub\Contract\SubscriberAdapterInterface;
use HyperfRedisPubSub\Discovery\DtoHydrator;
use HyperfRedisPubSub\Discovery\HandlerRegistry;
use HyperfRedisPubSub\Dispatcher\MessageDispatcher;
use HyperfRedisPubSub\Process\RedisSubscriberProcess;
use HyperfRedisPubSub\Publisher\RedisPubSub;
use HyperfRedisPubSub\Serializer\JsonSerializer;
use HyperfRedisPubSub\Subscriber\RedisSubscriberAdapter;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisFactory;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\RepeatableSubscriber;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use ReflectionProperty;

class AttributeAndConfigProviderTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();
        AnnotationCollector::clear();
    }

    public function testAttributesTargetsAndDefaults(): void
    {
        $subAttr = (new ReflectionClass(RedisSubscriber::class))->getAttributes(Attribute::class)[0]->newInstance();
        self::assertSame(Attribute::TARGET_CLASS, $subAttr->flags);

        foreach ([OnRedisMessage::class, OnRedisPattern::class, OnRedisReconnect::class, OnRedisDisconnect::class] as $class) {
            $attr = (new ReflectionClass($class))->getAttributes(Attribute::class)[0]->newInstance();
            self::assertSame(Attribute::TARGET_METHOD | Attribute::IS_REPEATABLE, $attr->flags, $class);
            self::assertTrue(is_subclass_of($class, AbstractMultipleAnnotation::class));
        }

        self::assertTrue(is_subclass_of(RedisSubscriber::class, AbstractAnnotation::class));

        $sub = new RedisSubscriber();
        self::assertSame('default', $sub->connection);
        self::assertSame('', $sub->prefix);
        self::assertNull($sub->group);
        self::assertTrue($sub->concurrent);
        self::assertSame(0, $sub->retry);
        self::assertSame(100, $sub->retryDelayMs);
        self::assertSame(1.0, $sub->backoffMultiplier);
        self::assertNull($sub->timeout);
        self::assertNull($sub->deadLetterChannel);
        self::assertFalse($sub->log);

        $msg = new OnRedisMessage('orders.created');
        self::assertSame('orders.created', $msg->channel);
        self::assertTrue($msg->usePrefix);
        self::assertFalse($msg->idempotent);
        self::assertSame(60, $msg->idempotencyTtl);
        self::assertSame([], $msg->ignoreExceptions);

        $pat = new OnRedisPattern('orders.*');
        self::assertSame('orders.*', $pat->pattern);
        self::assertTrue($pat->usePrefix);

        // Serialization compatibility with Hyperf scan cache
        $restored = unserialize(serialize([$sub, $msg, $pat, new OnRedisReconnect(), new OnRedisDisconnect()]));
        self::assertCount(5, $restored);
        self::assertInstanceOf(RedisSubscriber::class, $restored[0]);
    }

    public function testScannerCollectsRepeatableAttributesIntoAnnotationCollector(): void
    {
        $scanner = new Scanner(new ScanConfig(false, ''), new NullScanHandler());
        $scanner->collect(new AnnotationReader(), new ReflectionClass(RepeatableSubscriber::class));

        $methods = AnnotationCollector::getMethodsByAnnotation(OnRedisMessage::class);
        self::assertCount(1, $methods);

        $methodAnns = AnnotationCollector::getClassMethodAnnotation(RepeatableSubscriber::class, 'handleEvents');
        self::assertCount(2, $methodAnns[OnRedisMessage::class]->toAnnotations());
    }

    public function testConfigProviderRegistersDependenciesProcessesAspectsAndPublish(): void
    {
        $config = (new ConfigProvider())();

        self::assertArrayHasKey('dependencies', $config);
        self::assertArrayHasKey(PublisherInterface::class, $config['dependencies']);
        self::assertSame(RedisPubSub::class, $config['dependencies'][RedisPubSub::class]);
        self::assertSame(JsonSerializer::class, $config['dependencies'][SerializerInterface::class]);
        self::assertSame(MessageDispatcher::class, $config['dependencies'][MessageDispatcherInterface::class]);
        self::assertSame(RedisSubscriberAdapter::class, $config['dependencies'][SubscriberAdapterInterface::class]);

        self::assertSame([RedisSubscriberProcess::class], $config['processes']);

        self::assertSame([
            ObservabilityAspect::class => 500,
            PayloadAndFilterAspect::class => 400,
            IdempotencyAspect::class => 300,
            ConcurrencyAndTimeoutAspect::class => 200,
            RetryAndDeadLetterAspect::class => 100,
        ], $config['aspects']);

        // Verify descending aspect priority properties match ConfigProvider
        self::assertSame(500, (new ReflectionClass(ObservabilityAspect::class))->getProperty('priority')->getDefaultValue());
        self::assertSame(400, (new ReflectionClass(PayloadAndFilterAspect::class))->getProperty('priority')->getDefaultValue());
        self::assertSame(300, (new ReflectionClass(IdempotencyAspect::class))->getProperty('priority')->getDefaultValue());
        self::assertSame(200, (new ReflectionClass(ConcurrencyAndTimeoutAspect::class))->getProperty('priority')->getDefaultValue());
        self::assertSame(100, (new ReflectionClass(RetryAndDeadLetterAspect::class))->getProperty('priority')->getDefaultValue());

        self::assertFileExists($config['publish'][0]['source']);
        $publishedConfig = require $config['publish'][0]['source'];
        self::assertSame('default', $publishedConfig['default']);
        self::assertArrayHasKey('connections', $publishedConfig);
        self::assertArrayHasKey('consumer', $publishedConfig);
        self::assertArrayHasKey('idempotency', $publishedConfig);
    }

    public function testContainerResolvesPublisherByInterfaceAndConcreteClass(): void
    {
        $providerConfig = (new ConfigProvider())();
        $dependencies = $providerConfig['dependencies'];
        $dependencies[\Hyperf\Contract\ConfigInterface::class] = static fn () => new Config([
            'redis_pubsub' => require BASE_PATH . '/publish/redis_pubsub.php',
        ]);
        $dependencies[RedisFactory::class] = static fn () => new InMemoryRedisFactory();

        $container = new Container(new DefinitionSource($dependencies));

        $byInterface = $container->get(PublisherInterface::class);
        $byConcrete = $container->get(RedisPubSub::class);

        self::assertInstanceOf(RedisPubSub::class, $byInterface);
        self::assertSame($byInterface, $byConcrete);

        // Shared DtoHydrator singleton across HandlerRegistry, MessageDispatcher, and PayloadAndFilterAspect
        $hydrator = $container->get(DtoHydrator::class);
        $registry = $container->get(HandlerRegistry::class);
        $dispatcher = $container->get(MessageDispatcherInterface::class);
        $payloadAspect = $container->get(PayloadAndFilterAspect::class);

        self::assertSame($hydrator, (new ReflectionProperty($registry, 'hydrator'))->getValue($registry));
        self::assertSame($hydrator, (new ReflectionProperty($dispatcher, 'hydrator'))->getValue($dispatcher));
        self::assertSame($hydrator, (new ReflectionProperty($payloadAspect, 'hydrator'))->getValue($payloadAspect));
    }
}
