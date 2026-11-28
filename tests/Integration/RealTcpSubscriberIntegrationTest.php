<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Integration;

use Hyperf\Config\Config;
use Hyperf\Contract\ConfigInterface;
use Hyperf\Coordinator\Constants;
use Hyperf\Coordinator\CoordinatorManager;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Di\Container;
use Hyperf\Di\Definition\DefinitionSource;
use Hyperf\Process\ProcessManager;
use Hyperf\Redis\RedisFactory;
use Hyperf\Testing\Concerns\RunTestsInCoroutine;
use HyperfRedisPubSub\ConfigProvider;
use HyperfRedisPubSub\Discovery\DtoHydrator;
use HyperfRedisPubSub\Discovery\HandlerRegistry;
use HyperfRedisPubSub\Dispatcher\MessageDispatcher;
use HyperfRedisPubSub\Serializer\JsonSerializer;
use HyperfRedisPubSub\Subscriber\ConnectionConsumer;
use HyperfRedisPubSub\Subscriber\RedisSubscriberAdapter;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisFactory;
use HyperfRedisPubSub\Tests\Fixtures\SpyLogger;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\OrderEventsSubscriber;
use PHPUnit\Framework\TestCase;
use Swoole\Coroutine\Socket;

class RealTcpSubscriberIntegrationTest extends TestCase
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

    public function testRealRedisSubscriberAdapterOverTcpSocketWithAuthReconnectAndResubscribe(): void
    {
        $server = new Socket(AF_INET, SOCK_STREAM, 0);
        self::assertTrue($server->bind('127.0.0.1', 0));
        self::assertTrue($server->listen(16));
        $addr = $server->getsockname();
        $port = (int) $addr['port'];

        $receivedCommands = [];
        $serverStop = false;

        // Ephemeral RESP TCP stub server inside test coroutine
        Coroutine::create(static function () use ($server, &$receivedCommands, &$serverStop): void {
            $connIndex = 0;

            while (! $serverStop) {
                $client = $server->accept(1.0);
                if (! $client instanceof Socket) {
                    continue;
                }

                ++$connIndex;
                $currentConn = $connIndex;

                Coroutine::create(static function () use ($client, $currentConn, &$receivedCommands, &$serverStop): void {
                    $buf = '';
                    $subscribed = false;
                    $psubscribed = false;

                    while (! $serverStop) {
                        $chunk = $client->recv(65535, 0.2);
                        if ($chunk === '' || ($chunk === false && $client->errCode !== SOCKET_ETIMEDOUT)) {
                            break;
                        }
                        if ($chunk !== false) {
                            $buf .= $chunk;
                            while (($parsed = self::popRespArray($buf)) !== null) {
                                $cmd = strtolower((string) ($parsed[0] ?? ''));
                                $receivedCommands[] = [$currentConn, $cmd, array_slice($parsed, 1)];

                                if ($cmd === 'auth') {
                                    $client->sendAll("+OK\r\n");
                                } elseif ($cmd === 'subscribe') {
                                    foreach (array_slice($parsed, 1) as $idx => $ch) {
                                        $client->sendAll(self::respSubscribeAck('subscribe', (string) $ch, $idx + 1));
                                    }
                                    $subscribed = true;
                                } elseif ($cmd === 'psubscribe') {
                                    foreach (array_slice($parsed, 1) as $idx => $pat) {
                                        $client->sendAll(self::respSubscribeAck('psubscribe', (string) $pat, $idx + 1));
                                    }
                                    $psubscribed = true;
                                } elseif ($cmd === 'ping') {
                                    $client->sendAll("*2\r\n\$4\r\npong\r\n\$0\r\n\r\n");
                                }

                                if ($subscribed && $psubscribed) {
                                    if ($currentConn === 1) {
                                        $client->sendAll(self::respMessage(
                                            'orders:created',
                                            '{"event_id":"tcp-1","order_id":901,"total":120.5}'
                                        ));
                                        $client->sendAll(self::respPMessage(
                                            'orders:audit.*',
                                            'orders:audit.update',
                                            '{"actor":"system"}'
                                        ));
                                        // Simulate abrupt network drop after delivering initial messages
                                        Coroutine::sleep(0.03);
                                        $client->close();
                                        return;
                                    }

                                    if ($currentConn === 2) {
                                        Coroutine::sleep(0.03);
                                        $client->sendAll(self::respMessage(
                                            'raw.ping',
                                            'after-reconnect'
                                        ));
                                        $subscribed = false;
                                        $psubscribed = false;
                                    }
                                }
                            }
                        }
                    }

                    $client->close();
                });
            }
        });

        $subscriber = new OrderEventsSubscriber();
        $config = new Config([
            'redis_pubsub' => [
                'default' => 'default',
                'connections' => [
                    'default' => [
                        'host' => '127.0.0.1',
                        'port' => $port,
                        'password' => 'secret123',
                        'timeout' => 2.0,
                        'read_timeout' => -1,
                        'publish_pool' => 'default',
                    ],
                ],
                'consumer' => [
                    'enabled' => true,
                    'enabled_groups' => ['*'],
                    'reconnect' => true,
                    'reconnect_interval' => 0.02,
                    'max_reconnect_attempts' => 3,
                ],
            ],
        ]);

        $dependencies = (new ConfigProvider())()['dependencies'];
        $dependencies[ConfigInterface::class] = static fn () => $config;
        $dependencies[RedisFactory::class] = static fn () => new InMemoryRedisFactory();
        $dependencies[OrderEventsSubscriber::class] = static fn () => $subscriber;
        $container = new Container(new DefinitionSource($dependencies));

        $registry = new HandlerRegistry($config, autoDiscover: false);
        $registry->registerClass(OrderEventsSubscriber::class);

        $dispatcher = new MessageDispatcher($container, new JsonSerializer(), new DtoHydrator());

        $consumer = new ConnectionConsumer(
            connectionName: 'default',
            connectionConfig: (array) $config->get('redis_pubsub.connections.default'),
            consumerConfig: (array) $config->get('redis_pubsub.consumer'),
            registry: $registry,
            dispatcher: $dispatcher,
            adapterFactory: static fn () => new RedisSubscriberAdapter(),
            logger: new SpyLogger(),
        );

        Coroutine::create(static function () use ($consumer): void {
            $consumer->consume();
        });

        try {
            // Wait for conn 1 (2 messages) -> drop -> disconnect -> reconnect -> conn 2 (1 message)
            Coroutine::sleep(0.25);

            self::assertCount(3, $subscriber->received);
            self::assertSame('onOrderCreated', $subscriber->received[0]['method']);
            self::assertSame(901, $subscriber->received[0]['event']->orderId);
            self::assertSame('onAnyOrderAudit', $subscriber->received[1]['method']);
            self::assertSame('orders:audit.*', $subscriber->received[1]['pattern']);
            self::assertSame('onRawPing', $subscriber->received[2]['method']);

            self::assertSame(['disconnect:default', 'reconnect:default'], $subscriber->lifecycleEvents);

            // Verify real AUTH + SUBSCRIBE + PSUBSCRIBE happened on BOTH connections
            $conn1Cmds = array_values(array_map(static fn ($c) => $c[1], array_filter($receivedCommands, static fn ($c) => $c[0] === 1)));
            $conn2Cmds = array_values(array_map(static fn ($c) => $c[1], array_filter($receivedCommands, static fn ($c) => $c[0] === 2)));

            self::assertSame(['auth', 'subscribe', 'psubscribe'], $conn1Cmds);
            self::assertSame(['auth', 'subscribe', 'psubscribe'], $conn2Cmds);
        } finally {
            $consumer->stop();
            $serverStop = true;
            $server->close();
            Coroutine::sleep(0.05);
        }
    }

    /**
     * @return ?list<string>
     */
    private static function popRespArray(string &$buffer): ?array
    {
        if (! str_starts_with($buffer, '*')) {
            return null;
        }

        $lines = explode("\r\n", $buffer);
        if (count($lines) < 2) {
            return null;
        }

        $count = (int) substr($lines[0], 1);
        $neededLines = 1 + ($count * 2);
        if (count($lines) <= $neededLines) {
            return null;
        }

        $args = [];
        for ($i = 0; $i < $count; ++$i) {
            $args[] = $lines[2 + ($i * 2)];
        }

        $consumed = implode("\r\n", array_slice($lines, 0, $neededLines)) . "\r\n";
        $buffer = substr($buffer, strlen($consumed));

        return $args;
    }

    private static function respSubscribeAck(string $type, string $channel, int $count): string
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
