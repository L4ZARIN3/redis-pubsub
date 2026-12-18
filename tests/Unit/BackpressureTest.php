<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Unit;

use Hyperf\Config\Config;
use Hyperf\Context\ApplicationContext;
use Hyperf\Contract\ConfigInterface;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Di\Container;
use Hyperf\Di\Definition\DefinitionSource;
use Hyperf\Process\ProcessManager;
use Hyperf\Redis\RedisFactory;
use Hyperf\Testing\Concerns\RunTestsInCoroutine;
use HyperfRedisPubSub\Aspect\ConcurrencyAndTimeoutAspect;
use HyperfRedisPubSub\Aspect\IdempotencyAspect;
use HyperfRedisPubSub\Aspect\ObservabilityAspect;
use HyperfRedisPubSub\Aspect\RetryAndDeadLetterAspect;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\RedisSubscriber;
use HyperfRedisPubSub\ConfigProvider;
use HyperfRedisPubSub\Contract\PublisherInterface;
use HyperfRedisPubSub\Contract\SerializerInterface;
use HyperfRedisPubSub\Discovery\DtoHydrator;
use HyperfRedisPubSub\Discovery\HandlerRegistry;
use HyperfRedisPubSub\Dispatcher\MessageDispatcher;
use HyperfRedisPubSub\Serializer\JsonSerializer;
use HyperfRedisPubSub\Subscriber\ConnectionConsumer;
use HyperfRedisPubSub\Subscriber\PubSubMessage;
use HyperfRedisPubSub\Tests\Fixtures\FakeSubscriberAdapter;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisFactory;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisProxy;
use HyperfRedisPubSub\Tests\Fixtures\SpyLogger;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Swoole\Coroutine as SwooleCoroutine;

#[RedisSubscriber(connection: 'default', concurrent: true, log: false)]
class SlowFloodSubscriber
{
    public int $started = 0;

    #[OnRedisMessage(channel: 'flood')]
    public function flood(array $payload): void
    {
        ++$this->started;
        Coroutine::sleep(0.3);
    }
}

class BackpressureTest extends TestCase
{
    use RunTestsInCoroutine;

    private function buildConsumer(Config $config, SlowFloodSubscriber $sub, FakeSubscriberAdapter $adapter): ConnectionConsumer
    {
        $pool = new InMemoryRedisProxy('default');
        $factory = new InMemoryRedisFactory(['default' => $pool]);
        $logger = new SpyLogger();
        $deps = (new ConfigProvider())()['dependencies'];
        $deps[ConfigInterface::class] = static fn () => $config;
        $deps[RedisFactory::class] = static fn () => $factory;
        $deps[LoggerInterface::class] = static fn () => $logger;
        $deps[SlowFloodSubscriber::class] = static fn () => $sub;
        $deps[ObservabilityAspect::class] = static fn ($c) => new ObservabilityAspect($c, $logger);
        $deps[IdempotencyAspect::class] = static fn ($c) => new IdempotencyAspect($c->get(ConfigInterface::class), $c->get(RedisFactory::class));
        $deps[ConcurrencyAndTimeoutAspect::class] = static fn () => new ConcurrencyAndTimeoutAspect();
        $deps[RetryAndDeadLetterAspect::class] = static fn ($c) => new RetryAndDeadLetterAspect($c->get(PublisherInterface::class), $c, $logger);
        $deps[MessageDispatcher::class] = static fn ($c) => new MessageDispatcher($c, $c->get(SerializerInterface::class), $c->get(DtoHydrator::class));
        $container = new Container(new DefinitionSource($deps));
        ApplicationContext::setContainer($container);

        $registry = new HandlerRegistry($config, autoDiscover: false);
        $registry->registerClass(SlowFloodSubscriber::class);

        return new ConnectionConsumer(
            connectionName: 'default',
            connectionConfig: [],
            consumerConfig: (array) $config->get('redis_pubsub.consumer'),
            registry: $registry,
            dispatcher: $container->get(MessageDispatcher::class),
            adapterFactory: static fn () => $adapter,
            logger: $logger,
        );
    }

    private function configWithMaxInFlight(int $max): Config
    {
        return new Config([
            'redis_pubsub' => [
                'default' => 'default',
                'connections' => ['default' => ['publish_pool' => 'default']],
                'consumer' => ['enabled' => true, 'enabled_groups' => ['*'], 'reconnect' => false, 'max_in_flight' => $max],
                'idempotency' => ['prefix' => 'bp:'],
            ],
        ]);
    }

    public function testMaxInFlightBoundsConcurrentCoroutines(): void
    {
        $sub = new SlowFloodSubscriber();
        $adapter = new FakeSubscriberAdapter();
        $consumer = $this->buildConsumer($this->configWithMaxInFlight(5), $sub, $adapter);

        ProcessManager::setRunning(true);
        Coroutine::create(static function () use ($consumer): void {
            $consumer->consume();
        });
        Coroutine::sleep(0.05);

        for ($i = 0; $i < 50; ++$i) {
            $adapter->pushMessage(new PubSubMessage('flood', '{"n":' . $i . '}', null, 'default'));
        }
        Coroutine::sleep(0.1);

        $live = SwooleCoroutine::stats()['coroutine_num'] ?? 0;
        $consumer->stop();
        ProcessManager::setRunning(false);
        Coroutine::sleep(0.35);

        self::assertLessThanOrEqual(15, $live, 'max_in_flight=5 must bound live coroutines (got ' . $live . ').');
        self::assertGreaterThanOrEqual(5, $sub->started);
    }
}
