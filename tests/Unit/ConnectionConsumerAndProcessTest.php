<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Unit;

use Hyperf\Config\Config;
use Hyperf\Contract\ConfigInterface;
use Hyperf\Contract\StdoutLoggerInterface;
use Hyperf\Coordinator\Constants;
use Hyperf\Coordinator\CoordinatorManager;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Di\Container;
use Hyperf\Di\Definition\DefinitionSource;
use Hyperf\Process\ProcessManager;
use Hyperf\Redis\RedisFactory;
use Hyperf\Testing\Concerns\RunTestsInCoroutine;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\RedisSubscriber;
use HyperfRedisPubSub\ConfigProvider;
use HyperfRedisPubSub\Contract\SubscriberAdapterInterface;
use HyperfRedisPubSub\Discovery\DtoHydrator;
use HyperfRedisPubSub\Discovery\HandlerRegistry;
use HyperfRedisPubSub\Dispatcher\MessageDispatcher;
use HyperfRedisPubSub\Exception\PubSubConnectionException;
use HyperfRedisPubSub\Process\RedisSubscriberProcess;
use HyperfRedisPubSub\Serializer\JsonSerializer;
use HyperfRedisPubSub\Subscriber\ConnectionConsumer;
use HyperfRedisPubSub\Subscriber\PubSubMessage;
use HyperfRedisPubSub\Subscriber\RedisSubscriberAdapter;
use HyperfRedisPubSub\Tests\Fixtures\FakeSubscriberAdapter;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisFactory;
use HyperfRedisPubSub\Tests\Fixtures\SpyLogger;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\OrderEventsSubscriber;
use PHPUnit\Framework\TestCase;
use ReflectionProperty;
use RuntimeException;
use stdClass;

class ConnectionConsumerAndProcessTest extends TestCase
{
    use RunTestsInCoroutine;

    protected function setUp(): void
    {
        parent::setUp();
        CoordinatorManager::clear(Constants::WORKER_EXIT);
        ProcessManager::setRunning(true);
    }

    protected function tearDown(): void
    {
        ProcessManager::setRunning(false);
        parent::tearDown();
    }

    private function createContainer(Config $config, OrderEventsSubscriber $subscriber): Container
    {
        $dependencies = (new ConfigProvider())()['dependencies'];
        $dependencies[ConfigInterface::class] = static fn () => $config;
        $dependencies[RedisFactory::class] = static fn () => new InMemoryRedisFactory();
        $dependencies[OrderEventsSubscriber::class] = static fn () => $subscriber;

        return new Container(new DefinitionSource($dependencies));
    }

    public function testLifecycleReconnectResubscribeAndGracefulDrain(): void
    {
        $subscriber = new OrderEventsSubscriber();
        $config = new Config([
            'redis_pubsub' => [
                'default' => 'default',
                'connections' => [
                    'default' => ['host' => '127.0.0.1', 'port' => 6379, 'read_timeout' => -1],
                ],
                'consumer' => [
                    'enabled' => true,
                    'enabled_groups' => ['*'],
                    'reconnect' => true,
                    'reconnect_interval' => 0.02,
                    'max_reconnect_attempts' => 0,
                ],
            ],
        ]);
        $container = $this->createContainer($config, $subscriber);

        $registry = new HandlerRegistry($config, autoDiscover: false);
        $registry->registerClass(OrderEventsSubscriber::class);

        $dispatcher = new MessageDispatcher($container, new JsonSerializer(), new DtoHydrator());
        $adapter = new FakeSubscriberAdapter();

        $consumer = new ConnectionConsumer(
            connectionName: 'default',
            connectionConfig: ['host' => '127.0.0.1', 'port' => 6379, 'read_timeout' => -1],
            consumerConfig: ['reconnect' => true, 'reconnect_interval' => 0.02, 'max_reconnect_attempts' => 0],
            registry: $registry,
            dispatcher: $dispatcher,
            adapterFactory: static fn () => $adapter,
            logger: new SpyLogger(),
        );

        Coroutine::create(static function () use ($consumer): void {
            $consumer->consume();
        });

        try {
            // Wait for initial connect + subscribe
            Coroutine::sleep(0.02);
            self::assertSame(1, $adapter->connectCount);
            self::assertCount(1, $adapter->subscribedChannels);
            self::assertCount(1, $adapter->subscribedPatterns);
            // MUST NOT fire #[OnRedisReconnect] on initial boot!
            self::assertSame([], $subscriber->lifecycleEvents);

            // Push message before disconnect
            $adapter->pushMessage(new PubSubMessage('raw.ping', 'ping', null, 'default'));
            Coroutine::sleep(0.02);
            self::assertCount(1, $subscriber->received);

            // Simulate unexpected connection loss
            $adapter->simulateDisconnect();
            Coroutine::sleep(0.08);

            // Should have fired OnRedisDisconnect immediately, reconnected, resubscribed, and fired OnRedisReconnect (with 20ms delay)
            self::assertSame(2, $adapter->connectCount);
            self::assertCount(2, $adapter->subscribedChannels);
            self::assertCount(2, $adapter->subscribedPatterns);
            self::assertSame($adapter->subscribedChannels[0], $adapter->subscribedChannels[1]);
            self::assertSame($adapter->subscribedPatterns[0], $adapter->subscribedPatterns[1]);
            self::assertSame(['disconnect:default', 'reconnect:default'], $subscriber->lifecycleEvents);

            // Push pattern message after reconnect
            $adapter->pushMessage(new PubSubMessage('orders:audit.created', '{"ok":true}', 'orders:audit.*', 'default'));
            Coroutine::sleep(0.02);
            self::assertCount(2, $subscriber->received);
            self::assertSame('onAnyOrderAudit', $subscriber->received[1]['method']);
        } finally {
            // Graceful shutdown
            $consumer->stop();
            Coroutine::sleep(0.03);
        }

        self::assertTrue($adapter->isClosed());
    }

    public function testRespectsMaxReconnectAttempts(): void
    {
        $subscriber = new OrderEventsSubscriber();
        $config = new Config([]);
        $container = $this->createContainer($config, $subscriber);

        $registry = new HandlerRegistry($config, autoDiscover: false);
        $registry->registerClass(OrderEventsSubscriber::class);
        $dispatcher = new MessageDispatcher($container, new JsonSerializer(), new DtoHydrator());

        $adapter = new FakeSubscriberAdapter();
        $adapter->onConnect = static function (int $attempt): void {
            if ($attempt >= 2) {
                throw new PubSubConnectionException('Redis still down');
            }
        };

        $consumer = new ConnectionConsumer(
            connectionName: 'default',
            connectionConfig: [],
            consumerConfig: ['reconnect' => true, 'reconnect_interval' => 0.01, 'max_reconnect_attempts' => 3],
            registry: $registry,
            dispatcher: $dispatcher,
            adapterFactory: static fn () => $adapter,
            logger: new SpyLogger(),
        );

        $finished = false;
        Coroutine::create(static function () use ($consumer, &$finished): void {
            $consumer->consume();
            $finished = true;
        });

        try {
            Coroutine::sleep(0.02);
            $adapter->simulateDisconnect();
            Coroutine::sleep(0.1);

            self::assertTrue($finished);
            // 1 initial + 3 failed reconnect attempts = 4 connect calls
            self::assertSame(4, $adapter->connectCount);
            self::assertSame(['disconnect:default'], $subscriber->lifecycleEvents);
        } finally {
            $consumer->stop();
            Coroutine::sleep(0.02);
        }
    }

    public function testRedisSubscriberProcessEnableRulesAndMultiConnectionShutdown(): void
    {
        $config = new Config([
            'redis_pubsub' => [
                'connections' => ['default' => ['host' => '127.0.0.1', 'port' => 6379]],
                'consumer' => ['enabled' => true, 'reconnect' => false],
            ],
        ]);
        $container = $this->createContainer($config, new OrderEventsSubscriber());
        $dispatcher = new MessageDispatcher($container, new JsonSerializer(), new DtoHydrator());

        // 1. Disabled when no handlers
        $emptyRegistry = new HandlerRegistry(new Config([]), autoDiscover: false);
        $disabledNoHandlers = new RedisSubscriberProcess(
            $container,
            $emptyRegistry,
            $dispatcher,
            new Config(['redis_pubsub' => ['consumer' => ['enabled' => true]]])
        );
        self::assertFalse($disabledNoHandlers->isEnable(new stdClass()));
        self::assertSame(1, $disabledNoHandlers->nums);

        // 2. Disabled when consumer.enabled === false even with handlers
        $registry = new HandlerRegistry(new Config([]), autoDiscover: false);
        $registry->registerClass(OrderEventsSubscriber::class);
        $disabledByConfig = new RedisSubscriberProcess(
            $container,
            $registry,
            $dispatcher,
            new Config(['redis_pubsub' => ['consumer' => ['enabled' => false]]])
        );
        self::assertFalse($disabledByConfig->isEnable(new stdClass()));

        // 3. Enabled when consumer.enabled === true and handlers exist
        $adapter = new FakeSubscriberAdapter();
        $process = new RedisSubscriberProcess(
            $container,
            $registry,
            $dispatcher,
            new Config([
                'redis_pubsub' => [
                    'connections' => ['default' => ['host' => '127.0.0.1', 'port' => 6379]],
                    'consumer' => ['enabled' => true, 'reconnect' => false],
                ],
            ]),
            adapterFactory: static fn () => $adapter,
        );
        self::assertTrue($process->isEnable(new stdClass()));

        $exited = false;
        Coroutine::create(static function () use ($process, &$exited): void {
            $process->handle();
            $exited = true;
        });

        Coroutine::sleep(0.03);
        self::assertSame(1, $adapter->connectCount);

        $process->stop();
        Coroutine::sleep(0.05);
        self::assertTrue($exited);
    }

    public function testReconnectDisabledExitsAfterDisconnectWithoutReconnecting(): void
    {
        $subscriber = new OrderEventsSubscriber();
        $config = new Config([]);
        $container = $this->createContainer($config, $subscriber);
        $registry = new HandlerRegistry($config, autoDiscover: false);
        $registry->registerClass(OrderEventsSubscriber::class);
        $dispatcher = new MessageDispatcher($container, new JsonSerializer(), new DtoHydrator());

        $adapter = new FakeSubscriberAdapter();
        $consumer = new ConnectionConsumer(
            connectionName: 'default',
            connectionConfig: ['read_timeout' => 0.02],
            consumerConfig: ['reconnect' => false],
            registry: $registry,
            dispatcher: $dispatcher,
            adapterFactory: static fn () => $adapter,
        );

        $exited = false;
        Coroutine::create(static function () use ($consumer, &$exited): void {
            $consumer->consume();
            $exited = true;
        });

        try {
            Coroutine::sleep(0.05); // passes multiple read_timeout ticks without disconnecting
            self::assertFalse($exited);
            self::assertSame(1, $adapter->connectCount);
            self::assertSame([], $subscriber->lifecycleEvents);

            $adapter->simulateDisconnect();
            Coroutine::sleep(0.03);

            self::assertTrue($exited);
            self::assertSame(1, $adapter->connectCount);
            self::assertSame(['disconnect:default'], $subscriber->lifecycleEvents);
        } finally {
            $consumer->stop();
        }
    }

    public function testGracefulShutdownDrainsInFlightConcurrentHandlersBeforeReturning(): void
    {
        $completed = false;
        $handlerStarted = new \Hyperf\Engine\Channel(1);

        $slowSub = new class($completed, $handlerStarted) {
            public function __construct(
                private bool &$completed,
                private \Hyperf\Engine\Channel $started,
            ) {
            }

            #[\HyperfRedisPubSub\Attribute\OnRedisMessage(channel: 'slow.job')]
            public function handle(): void
            {
                $this->started->push(true);
                Coroutine::sleep(0.08);
                $this->completed = true;
            }
        };

        $config = new Config([]);
        $dependencies = (new ConfigProvider())()['dependencies'];
        $dependencies[ConfigInterface::class] = static fn () => $config;
        $dependencies[RedisFactory::class] = static fn () => new InMemoryRedisFactory();
        $dependencies[$slowSub::class] = static fn () => $slowSub;
        $container = new Container(new DefinitionSource($dependencies));

        $registry = new HandlerRegistry($config, autoDiscover: false);
        $registry->registerClass($slowSub::class);
        $dispatcher = new MessageDispatcher($container, new JsonSerializer(), new DtoHydrator());

        $adapter = new FakeSubscriberAdapter();
        $consumer = new ConnectionConsumer(
            connectionName: 'default',
            connectionConfig: [],
            consumerConfig: ['reconnect' => false],
            registry: $registry,
            dispatcher: $dispatcher,
            adapterFactory: static fn () => $adapter,
        );

        $consumeFinished = false;
        Coroutine::create(static function () use ($consumer, &$consumeFinished): void {
            $consumer->consume();
            $consumeFinished = true;
        });

        Coroutine::sleep(0.02);
        $adapter->pushMessage(new PubSubMessage('slow.job', '{}', null, 'default'));
        $handlerStarted->pop(1.0);

        // Request shutdown while slow handler is still sleeping (80ms)
        $consumer->stop();
        Coroutine::sleep(0.02);
        self::assertFalse($consumeFinished);
        self::assertFalse($completed);

        // Wait for slow handler to finish; consume() must finish only AFTER handler completes
        Coroutine::sleep(0.1);
        self::assertTrue($completed);
        self::assertTrue($consumeFinished);
    }

    public function testSequentialConcurrentFalseHandlesErrorsWithoutDroppingLoop(): void
    {
        $seqSub = new #[RedisSubscriber(concurrent: false, log: false)] class {
            /** @var list<int> */
            public array $order = [];

            /** @param array<string, mixed> $payload */
            #[OnRedisMessage(channel: 'seq.job')]
            public function handle(array $payload): void
            {
                $seq = (int) ($payload['seq'] ?? 0);
                if ($seq === 1) {
                    throw new RuntimeException('first fails');
                }
                $this->order[] = $seq;
            }
        };

        $config = new Config([]);
        $dependencies = (new ConfigProvider())()['dependencies'];
        $dependencies[ConfigInterface::class] = static fn () => $config;
        $dependencies[RedisFactory::class] = static fn () => new InMemoryRedisFactory();
        $dependencies[$seqSub::class] = static fn () => $seqSub;
        $container = new Container(new DefinitionSource($dependencies));

        $registry = new HandlerRegistry($config, autoDiscover: false);
        $registry->registerClass($seqSub::class);
        $dispatcher = new MessageDispatcher($container, new JsonSerializer(), new DtoHydrator());

        $logger = new SpyLogger();
        $adapter = new FakeSubscriberAdapter();
        $consumer = new ConnectionConsumer(
            connectionName: 'default',
            connectionConfig: [],
            consumerConfig: ['reconnect' => false],
            registry: $registry,
            dispatcher: $dispatcher,
            adapterFactory: static fn () => $adapter,
            logger: $logger,
        );

        Coroutine::create(static function () use ($consumer): void {
            $consumer->consume();
        });

        try {
            Coroutine::sleep(0.02);
            $adapter->pushMessage(new PubSubMessage('seq.job', '{"seq":1}', null, 'default'));
            $adapter->pushMessage(new PubSubMessage('seq.job', '{"seq":2}', null, 'default'));
            Coroutine::sleep(0.03);

            self::assertSame([2], $seqSub->order);
            self::assertCount(1, $logger->records);
            self::assertSame('error', $logger->records[0]['level']);
        } finally {
            $consumer->stop();
            Coroutine::sleep(0.02);
        }
    }

    public function testWorkerExitCoordinatorStopsProcessAndContainerAdapterGetsStdoutLogger(): void
    {
        $stdoutLogger = new class extends SpyLogger implements StdoutLoggerInterface {};
        $config = new Config([
            'redis_pubsub' => [
                'connections' => ['default' => ['host' => '127.0.0.1', 'port' => 6379]],
                'consumer' => ['enabled' => true, 'reconnect' => false],
            ],
        ]);

        $dependencies = (new ConfigProvider())()['dependencies'];
        $dependencies[ConfigInterface::class] = static fn () => $config;
        $dependencies[RedisFactory::class] = static fn () => new InMemoryRedisFactory();
        $dependencies[StdoutLoggerInterface::class] = static fn () => $stdoutLogger;
        $container = new Container(new DefinitionSource($dependencies));

        // 1. Verify RedisSubscriberProcess resolves SubscriberAdapterInterface with StdoutLoggerInterface
        $adapterMade = $container->make(SubscriberAdapterInterface::class, ['logger' => $stdoutLogger]);
        self::assertInstanceOf(RedisSubscriberAdapter::class, $adapterMade);
        self::assertSame($stdoutLogger, (new ReflectionProperty($adapterMade, 'logger'))->getValue($adapterMade));

        // 2. Verify WORKER_EXIT coordinator triggers clean shutdown of RedisSubscriberProcess
        $registry = new HandlerRegistry($config, autoDiscover: false);
        $registry->registerClass(OrderEventsSubscriber::class);
        $dispatcher = new MessageDispatcher($container, new JsonSerializer(), new DtoHydrator());

        $adapter = new FakeSubscriberAdapter();
        $process = new RedisSubscriberProcess(
            $container,
            $registry,
            $dispatcher,
            $config,
            adapterFactory: static fn () => $adapter,
        );

        $exited = false;
        Coroutine::create(static function () use ($process, &$exited): void {
            $process->handle();
            $exited = true;
        });

        Coroutine::sleep(0.03);
        self::assertFalse($exited);

        CoordinatorManager::until(Constants::WORKER_EXIT)->resume();
        Coroutine::sleep(0.2);

        self::assertTrue($exited);
        self::assertFalse(ProcessManager::isRunning());
    }

    public function testSkipsReconnectHandlersWhenStopIsRequestedDuringReconnect(): void
    {
        $subscriber = new OrderEventsSubscriber();
        $config = new Config([]);
        $container = $this->createContainer($config, $subscriber);
        $registry = new HandlerRegistry($config, autoDiscover: false);
        $registry->registerClass(OrderEventsSubscriber::class);
        $dispatcher = new MessageDispatcher($container, new JsonSerializer(), new DtoHydrator());

        $adapter = new FakeSubscriberAdapter();
        $consumer = new ConnectionConsumer(
            connectionName: 'default',
            connectionConfig: [],
            consumerConfig: ['reconnect' => true, 'reconnect_interval' => 0.01, 'max_reconnect_attempts' => 3],
            registry: $registry,
            dispatcher: $dispatcher,
            adapterFactory: static fn () => $adapter,
            logger: new SpyLogger(),
        );

        // Request shutdown during the 2nd connectAndSubscribe() (reconnect attempt #1)
        $adapter->onSubscribe = static function (int $attempt) use ($consumer): void {
            if ($attempt === 2) {
                $consumer->stop();
            }
        };

        $finished = false;
        Coroutine::create(static function () use ($consumer, &$finished): void {
            $consumer->consume();
            $finished = true;
        });

        try {
            Coroutine::sleep(0.02);
            self::assertSame(1, $adapter->connectCount);
            self::assertSame([], $subscriber->lifecycleEvents);

            $adapter->simulateDisconnect();
            Coroutine::sleep(0.08);

            self::assertTrue($finished);
            self::assertSame(2, $adapter->connectCount);
            self::assertTrue($adapter->isClosed());
            self::assertSame(['disconnect:default'], $subscriber->lifecycleEvents);
        } finally {
            $consumer->stop();
            Coroutine::sleep(0.02);
        }
    }

    public function testSkipsReconnectHandlersWhenRunningCheckerTurnsFalseDuringReconnect(): void
    {
        $subscriber = new OrderEventsSubscriber();
        $config = new Config([]);
        $container = $this->createContainer($config, $subscriber);
        $registry = new HandlerRegistry($config, autoDiscover: false);
        $registry->registerClass(OrderEventsSubscriber::class);
        $dispatcher = new MessageDispatcher($container, new JsonSerializer(), new DtoHydrator());

        $running = true;
        $adapter = new FakeSubscriberAdapter();
        $adapter->onSubscribe = static function (int $attempt) use (&$running): void {
            if ($attempt === 2) {
                $running = false;
            }
        };

        $consumer = new ConnectionConsumer(
            connectionName: 'default',
            connectionConfig: [],
            consumerConfig: ['reconnect' => true, 'reconnect_interval' => 0.01, 'max_reconnect_attempts' => 3],
            registry: $registry,
            dispatcher: $dispatcher,
            adapterFactory: static fn () => $adapter,
            logger: new SpyLogger(),
            runningChecker: static function () use (&$running): bool {
                return $running;
            },
        );

        $finished = false;
        Coroutine::create(static function () use ($consumer, &$finished): void {
            $consumer->consume();
            $finished = true;
        });

        try {
            Coroutine::sleep(0.02);
            $adapter->simulateDisconnect();
            Coroutine::sleep(0.08);

            self::assertTrue($finished);
            self::assertSame(2, $adapter->connectCount);
            self::assertTrue($adapter->isClosed());
            self::assertSame(['disconnect:default'], $subscriber->lifecycleEvents);
        } finally {
            $running = false;
            $consumer->stop();
            Coroutine::sleep(0.02);
        }
    }

    public function testStopInterruptsDelayedReconnectHandlerWithoutWaitingFullDelay(): void
    {
        $slowReconnectSub = new class {
            public bool $reconnected = false;

            #[\HyperfRedisPubSub\Attribute\OnRedisMessage(channel: 'delay.ping')]
            public function onPing(): void
            {
            }

            #[\HyperfRedisPubSub\Attribute\OnRedisReconnect(delayMs: 5000)]
            public function onReconnect(): void
            {
                $this->reconnected = true;
            }
        };

        $config = new Config([]);
        $dependencies = (new ConfigProvider())()['dependencies'];
        $dependencies[ConfigInterface::class] = static fn () => $config;
        $dependencies[RedisFactory::class] = static fn () => new InMemoryRedisFactory();
        $dependencies[$slowReconnectSub::class] = static fn () => $slowReconnectSub;
        $container = new Container(new DefinitionSource($dependencies));

        $registry = new HandlerRegistry($config, autoDiscover: false);
        $registry->registerClass($slowReconnectSub::class);
        $dispatcher = new MessageDispatcher($container, new JsonSerializer(), new DtoHydrator());

        $adapter = new FakeSubscriberAdapter();
        $consumer = new ConnectionConsumer(
            connectionName: 'default',
            connectionConfig: [],
            consumerConfig: ['reconnect' => true, 'reconnect_interval' => 0.01, 'drain_timeout' => 5.0],
            registry: $registry,
            dispatcher: $dispatcher,
            adapterFactory: static fn () => $adapter,
        );

        $finished = false;
        Coroutine::create(static function () use ($consumer, &$finished): void {
            $consumer->consume();
            $finished = true;
        });

        Coroutine::sleep(0.02);
        $adapter->simulateDisconnect();
        Coroutine::sleep(0.04);
        // Reconnect succeeded and delayed handler coroutine is sleeping for 5000ms
        self::assertSame(2, $adapter->connectCount);

        $startNs = hrtime(true);
        $consumer->stop();
        Coroutine::sleep(0.04);
        $elapsedMs = (hrtime(true) - $startNs) / 1_000_000;

        self::assertTrue($finished);
        self::assertFalse($slowReconnectSub->reconnected);
        self::assertLessThan(400.0, $elapsedMs);
    }

    public function testStopBeforeConsumeSkipsConnectingAndRunningCheckerFalseInterruptsDelayedReconnect(): void
    {
        $slowReconnectSub = new class {
            public bool $reconnected = false;

            #[\HyperfRedisPubSub\Attribute\OnRedisMessage(channel: 'delay.ping')]
            public function onPing(): void
            {
            }

            #[\HyperfRedisPubSub\Attribute\OnRedisReconnect(delayMs: 5000)]
            public function onReconnect(): void
            {
                $this->reconnected = true;
            }
        };

        $config = new Config([]);
        $dependencies = (new ConfigProvider())()['dependencies'];
        $dependencies[ConfigInterface::class] = static fn () => $config;
        $dependencies[RedisFactory::class] = static fn () => new InMemoryRedisFactory();
        $dependencies[$slowReconnectSub::class] = static fn () => $slowReconnectSub;
        $container = new Container(new DefinitionSource($dependencies));

        $registry = new HandlerRegistry($config, autoDiscover: false);
        $registry->registerClass($slowReconnectSub::class);
        $dispatcher = new MessageDispatcher($container, new JsonSerializer(), new DtoHydrator());

        // 1. Pre-stopped consumer never calls connect()
        $preStoppedAdapter = new FakeSubscriberAdapter();
        $preStoppedConsumer = new ConnectionConsumer(
            connectionName: 'default',
            connectionConfig: [],
            consumerConfig: ['reconnect' => false],
            registry: $registry,
            dispatcher: $dispatcher,
            adapterFactory: static fn () => $preStoppedAdapter,
        );
        $preStoppedConsumer->stop();
        $preStoppedConsumer->consume();
        self::assertSame(0, $preStoppedAdapter->connectCount);

        // 2. runningChecker turning false interrupts delayed OnRedisReconnect without calling stop()
        $running = true;
        $adapter = new FakeSubscriberAdapter();
        $consumer = new ConnectionConsumer(
            connectionName: 'default',
            connectionConfig: [],
            consumerConfig: ['reconnect' => true, 'reconnect_interval' => 0.01, 'drain_timeout' => 5.0],
            registry: $registry,
            dispatcher: $dispatcher,
            adapterFactory: static fn () => $adapter,
            runningChecker: static function () use (&$running): bool {
                return $running;
            },
        );

        $finished = false;
        Coroutine::create(static function () use ($consumer, &$finished): void {
            $consumer->consume();
            $finished = true;
        });

        Coroutine::sleep(0.02);
        $adapter->simulateDisconnect();
        Coroutine::sleep(0.04);
        self::assertSame(2, $adapter->connectCount);

        $startNs = hrtime(true);
        $running = false;
        Coroutine::sleep(0.32);
        $elapsedMs = (hrtime(true) - $startNs) / 1_000_000;

        self::assertTrue($finished);
        self::assertFalse($slowReconnectSub->reconnected);
        self::assertLessThan(500.0, $elapsedMs);
    }
}
