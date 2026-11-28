<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Integration;

use Hyperf\Config\Config;
use Hyperf\Context\ApplicationContext;
use Hyperf\Contract\ConfigInterface;
use Hyperf\Coordinator\Constants;
use Hyperf\Coordinator\CoordinatorManager;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Di\Annotation\AnnotationCollector;
use Hyperf\Di\Annotation\AnnotationReader;
use Hyperf\Di\Annotation\Scanner;
use Hyperf\Di\Annotation\ScanConfig;
use Hyperf\Di\Container;
use Hyperf\Di\Definition\DefinitionSource;
use Hyperf\Di\ScanHandler\NullScanHandler;
use Hyperf\Pool\SimpleFrequency;
use Hyperf\Process\Listener\BootProcessListener;
use Hyperf\Process\ProcessManager;
use Hyperf\Redis\Frequency;
use Hyperf\Redis\Pool\PoolFactory;
use Hyperf\Redis\RedisFactory;
use Hyperf\Testing\Concerns\RunTestsInCoroutine;
use HyperfRedisPubSub\ConfigProvider;
use HyperfRedisPubSub\Contract\PublisherInterface;
use HyperfRedisPubSub\Serializer\JsonSerializer;
use HyperfRedisPubSub\Tests\Fixtures\OrderCreatedEvent;
use HyperfRedisPubSub\Tests\Fixtures\SpyLogger;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\OrderEventsSubscriber;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use ReflectionClass;
use Swoole\Coroutine\Http\Server as CoroutineHttpServer;
use Swoole\Coroutine\Socket;

class RealExtRedisWireIntegrationTest extends TestCase
{
    use RunTestsInCoroutine;

    protected function setUp(): void
    {
        parent::setUp();
        CoordinatorManager::clear(Constants::WORKER_EXIT);
        ProcessManager::clear();
        ProcessManager::setRunning(false);
        AnnotationCollector::clear();
    }

    protected function tearDown(): void
    {
        CoordinatorManager::until(Constants::WORKER_EXIT)->resume();
        ProcessManager::setRunning(false);
        ProcessManager::clear();
        AnnotationCollector::clear();
        parent::tearDown();
    }

    public function testEndToEndWithRealExtRedisPoolPublishIdempotencyAndBootProcessListener(): void
    {
        $server = new Socket(AF_INET, SOCK_STREAM, 0);
        self::assertTrue($server->bind('127.0.0.1', 0));
        self::assertTrue($server->listen(32));
        $port = (int) $server->getsockname()['port'];

        $serverStop = false;
        /** @var array<string, string> $kvStore */
        $kvStore = [];
        /** @var list<array{channel: string, payload: string}> $publishedLog */
        $publishedLog = [];
        /** @var list<array{socket: Socket, channels: list<string>, patterns: list<string>}> $subscribers */
        $subscribers = [];

        // In-process RESP2 TCP broker supporting ext-redis commands + Pub/Sub fan-out
        Coroutine::create(static function () use ($server, &$serverStop, &$kvStore, &$publishedLog, &$subscribers): void {
            while (! $serverStop) {
                $client = $server->accept(0.5);
                if (! $client instanceof Socket) {
                    continue;
                }

                Coroutine::create(static function () use ($client, &$serverStop, &$kvStore, &$publishedLog, &$subscribers): void {
                    $subIndex = null;
                    $buffer = '';

                    while (! $serverStop) {
                        $chunk = $client->recv(65535, 0.2);
                        if ($chunk === '' || ($chunk === false && $client->errCode !== SOCKET_ETIMEDOUT)) {
                            break;
                        }
                        if ($chunk === false) {
                            continue;
                        }

                        $buffer .= $chunk;
                        while (($args = self::popRespCommand($buffer)) !== null) {
                            $cmd = strtoupper($args[0] ?? '');

                            if ($cmd === 'AUTH' || $cmd === 'SELECT' || $cmd === 'QUIT') {
                                $client->sendAll("+OK\r\n");
                                if ($cmd === 'QUIT') {
                                    break 2;
                                }
                            } elseif ($cmd === 'PING') {
                                if ($subIndex !== null) {
                                    $client->sendAll("*2\r\n\$4\r\npong\r\n\$0\r\n\r\n");
                                } else {
                                    $client->sendAll("+PONG\r\n");
                                }
                            } elseif ($cmd === 'SET') {
                                $key = $args[1] ?? '';
                                $val = $args[2] ?? '';
                                $upperOpts = array_map('strtoupper', array_slice($args, 3));
                                $nx = in_array('NX', $upperOpts, true);
                                if ($nx && array_key_exists($key, $kvStore)) {
                                    $client->sendAll("$-1\r\n");
                                } else {
                                    $kvStore[$key] = $val;
                                    $client->sendAll("+OK\r\n");
                                }
                            } elseif ($cmd === 'DEL') {
                                $deleted = 0;
                                foreach (array_slice($args, 1) as $key) {
                                    if (array_key_exists($key, $kvStore)) {
                                        unset($kvStore[$key]);
                                        ++$deleted;
                                    }
                                }
                                $client->sendAll(sprintf(":%d\r\n", $deleted));
                            } elseif ($cmd === 'SUBSCRIBE') {
                                if ($subIndex === null) {
                                    $subscribers[] = ['socket' => $client, 'channels' => [], 'patterns' => []];
                                    $subIndex = array_key_last($subscribers);
                                }
                                foreach (array_slice($args, 1) as $idx => $ch) {
                                    $subscribers[$subIndex]['channels'][] = $ch;
                                    $client->sendAll(self::respAck('subscribe', $ch, $idx + 1));
                                }
                            } elseif ($cmd === 'PSUBSCRIBE') {
                                if ($subIndex === null) {
                                    $subscribers[] = ['socket' => $client, 'channels' => [], 'patterns' => []];
                                    $subIndex = array_key_last($subscribers);
                                }
                                foreach (array_slice($args, 1) as $idx => $pat) {
                                    $subscribers[$subIndex]['patterns'][] = $pat;
                                    $client->sendAll(self::respAck('psubscribe', $pat, $idx + 1));
                                }
                            } elseif ($cmd === 'PUBLISH') {
                                $channel = $args[1] ?? '';
                                $payload = $args[2] ?? '';
                                $publishedLog[] = ['channel' => $channel, 'payload' => $payload];

                                $deliveries = 0;
                                foreach ($subscribers as $sub) {
                                    if (in_array($channel, $sub['channels'], true)) {
                                        $sub['socket']->sendAll(self::respMessage($channel, $payload));
                                        ++$deliveries;
                                    }
                                    foreach ($sub['patterns'] as $pat) {
                                        $regex = '#^' . str_replace('\*', '.*', preg_quote($pat, '#')) . '$#';
                                        if (preg_match($regex, $channel) === 1) {
                                            $sub['socket']->sendAll(self::respPMessage($pat, $channel, $payload));
                                            ++$deliveries;
                                        }
                                    }
                                }
                                $client->sendAll(sprintf(":%d\r\n", $deliveries));
                            } else {
                                $client->sendAll("-ERR unknown command '{$cmd}'\r\n");
                            }
                        }
                    }

                    if ($subIndex !== null) {
                        unset($subscribers[$subIndex]);
                    }
                    $client->close();
                });
            }
        });

        $providerConfig = (new ConfigProvider())();
        $config = new Config([
            'redis' => [
                'default' => [
                    'host' => '127.0.0.1',
                    'port' => $port,
                    'auth' => 'secret',
                    'db' => 0,
                    'timeout' => 2.0,
                    'pool' => [
                        'min_connections' => 1,
                        'max_connections' => 5,
                        'connect_timeout' => 2.0,
                        'wait_timeout' => 2.0,
                        'heartbeat' => -1,
                        'max_idle_time' => 60,
                    ],
                ],
            ],
            'redis_pubsub' => [
                'default' => 'default',
                'connections' => [
                    'default' => [
                        'host' => '127.0.0.1',
                        'port' => $port,
                        'password' => 'secret',
                        'database' => 0,
                        'timeout' => 2.0,
                        'read_timeout' => -1,
                        'publish_pool' => 'default',
                    ],
                ],
                'consumer' => [
                    'enabled' => true,
                    'enabled_groups' => ['*'],
                    'reconnect' => false,
                    'reconnect_interval' => 0.02,
                    'max_reconnect_attempts' => 1,
                ],
                'idempotency' => [
                    'prefix' => 'wire:idemp:',
                ],
            ],
            'processes' => $providerConfig['processes'],
        ]);

        $orderSub = new OrderEventsSubscriber();
        $logger = new SpyLogger();

        $dependencies = $providerConfig['dependencies'];
        $dependencies[ConfigInterface::class] = static fn () => $config;
        $dependencies[LoggerInterface::class] = static fn () => $logger;
        $dependencies[SimpleFrequency::class] = Frequency::class;
        $dependencies[PoolFactory::class] = PoolFactory::class;
        $dependencies[RedisFactory::class] = RedisFactory::class;
        $dependencies[OrderEventsSubscriber::class] = static fn () => $orderSub;

        $container = new Container(new DefinitionSource($dependencies));
        ApplicationContext::setContainer($container);

        $scanner = new Scanner(new ScanConfig(false, ''), new NullScanHandler());
        $scanner->collect(new AnnotationReader(), new ReflectionClass(OrderEventsSubscriber::class));

        $httpServer = new CoroutineHttpServer('127.0.0.1', 0);
        $bootListener = new BootProcessListener($container, $config);
        $bootListener->process((object) [
            'server' => $httpServer,
            'serverConfig' => [],
        ]);

        try {
            // Wait for BootProcessListener coroutine server process to connect & subscribe
            Coroutine::sleep(0.08);
            self::assertNotEmpty($subscribers);

            /** @var PublisherInterface $publisher */
            $publisher = $container->get(PublisherInterface::class);
            $serializer = new JsonSerializer();

            // 1. Publish via REAL ext-redis RedisFactory -> delivered to REAL RedisSubscriberAdapter -> DTO hydrated + idempotent!
            $deliveries = $publisher->publish('orders:created', [
                'event_id' => 'wire-evt-1',
                'order_id' => 888,
                'total' => 49.5,
            ]);
            self::assertSame(1, $deliveries);
            Coroutine::sleep(0.06);

            self::assertCount(1, $orderSub->received);
            self::assertInstanceOf(OrderCreatedEvent::class, $orderSub->received[0]['event']);
            self::assertSame(888, $orderSub->received[0]['event']->orderId);
            self::assertCount(1, $kvStore); // SET NX EX stored via real ext-redis

            // 2. Duplicate message with same event_id -> deduplicated by real ext-redis SET NX EX!
            $publisher->publish('orders:created', [
                'event_id' => 'wire-evt-1',
                'order_id' => 888,
                'total' => 49.5,
            ]);
            Coroutine::sleep(0.05);
            self::assertCount(1, $orderSub->received);

            // 3. Exhausted retries -> real ext-redis DEL releases key AND real ext-redis PUBLISH sends DLQ envelope!
            $orderSub->attempts = 0;
            $orderSub->failUntilAttempt = 99;
            $publisher->publish('orders:created', [
                'event_id' => 'wire-evt-2',
                'order_id' => 889,
                'total' => 15.0,
            ]);
            Coroutine::sleep(0.15);

            self::assertSame(3, $orderSub->attempts);
            self::assertCount(1, $kvStore); // wire-evt-2 key was deleted by real ext-redis DEL!

            $dlqMessages = array_values(array_filter($publishedLog, static fn ($m) => $m['channel'] === 'orders:dlq'));
            self::assertCount(1, $dlqMessages);
            $envelope = $serializer->deserialize($dlqMessages[0]['payload']);
            self::assertSame('orders:created', $envelope['original_channel']);
            self::assertSame(3, $envelope['attempts']);

            // 4. Pattern message over real TCP wire
            $publisher->publish('orders:audit.deleted', ['actor' => 'admin']);
            Coroutine::sleep(0.05);
            self::assertCount(2, $orderSub->received);
            self::assertSame('onAnyOrderAudit', $orderSub->received[1]['method']);
            self::assertSame('orders:audit.*', $orderSub->received[1]['pattern']);
        } finally {
            CoordinatorManager::until(Constants::WORKER_EXIT)->resume();
            Coroutine::sleep(0.25);
            $serverStop = true;
            $server->close();
            $httpServer->shutdown();
        }
    }

    /**
     * @return ?list<string>
     */
    private static function popRespCommand(string &$buffer): ?array
    {
        if (! str_starts_with($buffer, '*')) {
            return null;
        }

        $offset = strpos($buffer, "\r\n");
        if ($offset === false) {
            return null;
        }

        $argCount = (int) substr($buffer, 1, $offset - 1);
        $cursor = $offset + 2;
        $args = [];

        for ($i = 0; $i < $argCount; ++$i) {
            if (! isset($buffer[$cursor]) || $buffer[$cursor] !== '$') {
                return null;
            }
            $lenEnd = strpos($buffer, "\r\n", $cursor);
            if ($lenEnd === false) {
                return null;
            }
            $len = (int) substr($buffer, $cursor + 1, $lenEnd - $cursor - 1);
            $dataStart = $lenEnd + 2;
            if (strlen($buffer) < $dataStart + $len + 2) {
                return null;
            }
            $args[] = substr($buffer, $dataStart, $len);
            $cursor = $dataStart + $len + 2;
        }

        $buffer = substr($buffer, $cursor);

        return $args;
    }

    private static function respAck(string $type, string $channel, int $count): string
    {
        return sprintf(
            "*3\r\n\$%d\r\n%s\r\n\$%d\r\n%s\r\n:%d\r\n",
            strlen($type),
            $type,
            strlen($channel),
            $channel,
            $count
        );
    }

    private static function respMessage(string $channel, string $payload): string
    {
        return sprintf(
            "*3\r\n\$7\r\nmessage\r\n\$%d\r\n%s\r\n\$%d\r\n%s\r\n",
            strlen($channel),
            $channel,
            strlen($payload),
            $payload
        );
    }

    private static function respPMessage(string $pattern, string $channel, string $payload): string
    {
        return sprintf(
            "*4\r\n\$8\r\npmessage\r\n\$%d\r\n%s\r\n\$%d\r\n%s\r\n\$%d\r\n%s\r\n",
            strlen($pattern),
            $pattern,
            strlen($channel),
            $channel,
            strlen($payload),
            $payload
        );
    }
}
