<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Subscriber;

use FriendsOfHyperf\Redis\Subscriber\Message;
use FriendsOfHyperf\Redis\Subscriber\Subscriber;
use Hyperf\Contract\StdoutLoggerInterface;
use HyperfRedisPubSub\Contract\SubscriberAdapterInterface;
use HyperfRedisPubSub\Exception\PubSubConnectionException;
use Throwable;

class RedisSubscriberAdapter implements SubscriberAdapterInterface
{
    private ?Subscriber $subscriber = null;

    private string $connectionName = 'default';

    private bool $closed = false;

    public function __construct(
        private readonly ?StdoutLoggerInterface $logger = null,
    ) {
    }

    public function connect(array $config): void
    {
        $this->close();

        $host = (string) ($config['host'] ?? '127.0.0.1');
        $port = (int) ($config['port'] ?? 6379);
        $password = (string) ($config['password'] ?? '');
        $timeout = (float) ($config['timeout'] ?? 5.0);
        $this->connectionName = (string) ($config['name'] ?? 'default');

        try {
            $this->subscriber = new Subscriber(
                host: $host,
                port: $port,
                password: $password,
                timeout: $timeout,
                prefix: '',
                logger: $this->logger,
            );
            $this->closed = false;
        } catch (Throwable $e) {
            $this->subscriber = null;
            $this->closed = true;

            throw new PubSubConnectionException(
                sprintf('Failed to connect Redis Pub/Sub subscriber to %s:%d: %s', $host, $port, $e->getMessage()),
                (int) $e->getCode(),
                $e
            );
        }
    }

    public function subscribe(array $channels): void
    {
        $channels = array_values(array_unique($channels));
        if ($channels === []) {
            return;
        }

        if ($this->subscriber === null) {
            throw new PubSubConnectionException('Cannot subscribe: Redis Pub/Sub subscriber is not connected.');
        }

        try {
            $this->subscriber->subscribe(...$channels);
        } catch (Throwable $e) {
            $this->close();

            throw new PubSubConnectionException(
                sprintf('Failed to subscribe to channels [%s]: %s', implode(', ', $channels), $e->getMessage()),
                (int) $e->getCode(),
                $e
            );
        }
    }

    public function psubscribe(array $patterns): void
    {
        $patterns = array_values(array_unique($patterns));
        if ($patterns === []) {
            return;
        }

        if ($this->subscriber === null) {
            throw new PubSubConnectionException('Cannot psubscribe: Redis Pub/Sub subscriber is not connected.');
        }

        try {
            $this->subscriber->psubscribe(...$patterns);
        } catch (Throwable $e) {
            $this->close();

            throw new PubSubConnectionException(
                sprintf('Failed to psubscribe to patterns [%s]: %s', implode(', ', $patterns), $e->getMessage()),
                (int) $e->getCode(),
                $e
            );
        }
    }

    public function pop(float $timeout = -1.0): ?PubSubMessage
    {
        if ($this->subscriber === null || $this->closed) {
            return null;
        }

        $channel = $this->subscriber->channel();
        $message = $channel->pop($timeout);

        if ($message instanceof Message) {
            return new PubSubMessage(
                channel: $message->channel,
                payload: $message->payload,
                pattern: $message->pattern,
                connection: $this->connectionName,
            );
        }

        if ($message === false) {
            if ($channel->isClosing() || ! $channel->isTimeout()) {
                $this->closed = true;
            }
        }

        return null;
    }

    public function ping(float $timeout = 1.0): bool
    {
        if ($this->subscriber === null || $this->isClosed()) {
            return false;
        }

        try {
            return $this->subscriber->ping($timeout) === 'pong';
        } catch (Throwable) {
            $this->closed = true;

            return false;
        }
    }

    public function isClosed(): bool
    {
        if ($this->closed || $this->subscriber === null || $this->subscriber->closed) {
            return true;
        }

        return $this->subscriber->channel()->isClosing();
    }

    public function close(): void
    {
        $this->closed = true;

        if ($this->subscriber !== null) {
            try {
                $this->subscriber->close();
            } catch (Throwable) {
                // Socket may already be closed by peer.
            }

            $this->subscriber = null;
        }
    }
}
