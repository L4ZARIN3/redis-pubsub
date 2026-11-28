<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Unit;

use Hyperf\Coordinator\Constants;
use Hyperf\Coordinator\CoordinatorManager;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Testing\Concerns\RunTestsInCoroutine;
use HyperfRedisPubSub\Exception\PubSubConnectionException;
use HyperfRedisPubSub\Subscriber\RedisSubscriberAdapter;
use PHPUnit\Framework\TestCase;
use Swoole\Coroutine\Socket;

class RedisSubscriberAdapterTest extends TestCase
{
    use RunTestsInCoroutine;

    protected function setUp(): void
    {
        parent::setUp();
        CoordinatorManager::clear(Constants::WORKER_EXIT);
    }

    public function testThrowsPubSubConnectionExceptionWhenNotConnectedOrConnectFails(): void
    {
        $adapter = new RedisSubscriberAdapter();

        self::assertTrue($adapter->isClosed());
        self::assertFalse($adapter->ping(0.1));
        self::assertNull($adapter->pop(0.01));

        try {
            $adapter->subscribe(['ch']);
            self::fail('Expected PubSubConnectionException');
        } catch (PubSubConnectionException) {
            $this->addToAssertionCount(1);
        }

        try {
            $adapter->psubscribe(['pat.*']);
            self::fail('Expected PubSubConnectionException');
        } catch (PubSubConnectionException) {
            $this->addToAssertionCount(1);
        }

        // Ephemeral unbound port -> connection refused
        $probe = new Socket(AF_INET, SOCK_STREAM, 0);
        $probe->bind('127.0.0.1', 0);
        $port = (int) $probe->getsockname()['port'];
        $probe->close();

        $this->expectException(PubSubConnectionException::class);
        $adapter->connect([
            'host' => '127.0.0.1',
            'port' => $port,
            'timeout' => 0.5,
        ]);
    }

    public function testPopTimeoutReturnsNullWhileConnectionRemainsOpenAndPingWorks(): void
    {
        $server = new Socket(AF_INET, SOCK_STREAM, 0);
        self::assertTrue($server->bind('127.0.0.1', 0));
        self::assertTrue($server->listen(4));
        $port = (int) $server->getsockname()['port'];

        $stop = false;
        Coroutine::create(static function () use ($server, &$stop): void {
            $client = $server->accept(1.0);
            if (! $client instanceof Socket) {
                return;
            }
            while (! $stop) {
                $data = $client->recv(4096, 0.2);
                if ($data === '' || ($data === false && $client->errCode !== SOCKET_ETIMEDOUT)) {
                    break;
                }
                if ($data !== false && str_contains(strtolower($data), 'ping')) {
                    $client->sendAll("*2\r\n\$4\r\npong\r\n\$0\r\n\r\n");
                }
            }
            $client->close();
        });

        $adapter = new RedisSubscriberAdapter();
        try {
            $adapter->connect([
                'host' => '127.0.0.1',
                'port' => $port,
                'timeout' => 1.0,
            ]);

            // Empty subscribe/psubscribe are safe no-ops
            $adapter->subscribe([]);
            $adapter->psubscribe([]);

            self::assertFalse($adapter->isClosed());
            self::assertNull($adapter->pop(0.03)); // timeout with no message
            self::assertFalse($adapter->isClosed()); // still open!
            self::assertTrue($adapter->ping(0.5));
        } finally {
            $adapter->close();
            $stop = true;
            $server->close();
            Coroutine::sleep(0.03);
        }

        self::assertTrue($adapter->isClosed());
    }
}
