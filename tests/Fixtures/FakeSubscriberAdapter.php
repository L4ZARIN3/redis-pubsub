<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures;

use Closure;
use Hyperf\Engine\Channel;
use HyperfRedisPubSub\Contract\SubscriberAdapterInterface;
use HyperfRedisPubSub\Exception\PubSubConnectionException;
use HyperfRedisPubSub\Subscriber\PubSubMessage;

class FakeSubscriberAdapter implements SubscriberAdapterInterface
{
    public int $connectCount = 0;

    public int $closeCount = 0;

    /** @var list<list<string>> */
    public array $subscribedChannels = [];

    /** @var list<list<string>> */
    public array $subscribedPatterns = [];

    public bool $closed = false;

    /** @var Channel<PubSubMessage|string> */
    private Channel $queue;

    /** @var ?Closure(int, array<string, mixed>): void */
    public ?Closure $onConnect = null;

    /** @var ?Closure(int): void */
    public ?Closure $onSubscribe = null;

    public function __construct()
    {
        $this->queue = new Channel(100);
    }

    public function connect(array $config): void
    {
        ++$this->connectCount;
        $this->closed = false;
        $this->queue = new Channel(100);

        if ($this->onConnect !== null) {
            ($this->onConnect)($this->connectCount, $config);
        }
    }

    public function subscribe(array $channels): void
    {
        if ($this->onSubscribe !== null) {
            ($this->onSubscribe)($this->connectCount);
        }

        $this->subscribedChannels[] = $channels;
    }

    public function psubscribe(array $patterns): void
    {
        $this->subscribedPatterns[] = $patterns;
    }

    public function pushMessage(PubSubMessage $message): void
    {
        $this->queue->push($message);
    }

    public function simulateDisconnect(): void
    {
        $this->closed = true;
        $this->queue->close();
    }

    public function pop(float $timeout = -1.0): ?PubSubMessage
    {
        if ($this->closed) {
            return null;
        }

        $item = $this->queue->pop($timeout);
        if ($item instanceof PubSubMessage) {
            return $item;
        }

        if ($item === false) {
            if ($this->queue->isClosing() || ! $this->queue->isTimeout()) {
                $this->closed = true;
            }
        }

        return null;
    }

    public function ping(float $timeout = 1.0): bool
    {
        return ! $this->closed;
    }

    public function isClosed(): bool
    {
        return $this->closed || $this->queue->isClosing();
    }

    public function close(): void
    {
        if (! $this->closed) {
            ++$this->closeCount;
        }

        $this->closed = true;
        $this->queue->close();
    }
}
