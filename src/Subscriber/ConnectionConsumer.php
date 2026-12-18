<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Subscriber;

use Closure;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Engine\Channel;
use Hyperf\Process\ProcessManager;
use HyperfRedisPubSub\Contract\MessageDispatcherInterface;
use HyperfRedisPubSub\Contract\SubscriberAdapterInterface;
use HyperfRedisPubSub\Discovery\HandlerDefinition;
use HyperfRedisPubSub\Discovery\HandlerRegistry;
use Psr\Log\LoggerInterface;
use Throwable;

class ConnectionConsumer
{
    private ?SubscriberAdapterInterface $adapter = null;

    private bool $stopped = false;

    private bool $draining = false;

    private int $activeCoroutines = 0;

    /** @var ?Channel<bool> */
    private ?Channel $drainChannel = null;

    /** @var ?Channel<bool> */
    private ?Channel $stopChannel = null;

    /** @var ?Channel<bool> */
    private ?Channel $inFlight = null;

    /** @var Closure(): SubscriberAdapterInterface */
    private readonly Closure $adapterFactory;

    /** @var Closure(): bool */
    private readonly Closure $runningChecker;

    /**
     * @param array<string, mixed> $connectionConfig
     * @param array<string, mixed> $consumerConfig
     * @param null|callable(): SubscriberAdapterInterface $adapterFactory
     * @param null|callable(): bool $runningChecker
     */
    public function __construct(
        private readonly string $connectionName,
        private readonly array $connectionConfig,
        private readonly array $consumerConfig,
        private readonly HandlerRegistry $registry,
        private readonly MessageDispatcherInterface $dispatcher,
        ?callable $adapterFactory = null,
        private readonly ?LoggerInterface $logger = null,
        ?callable $runningChecker = null,
    ) {
        $this->adapterFactory = $adapterFactory !== null
            ? Closure::fromCallable($adapterFactory)
            : static fn (): SubscriberAdapterInterface => new RedisSubscriberAdapter();

        $this->runningChecker = $runningChecker !== null
            ? Closure::fromCallable($runningChecker)
            : static fn (): bool => ProcessManager::isRunning();
    }

    public function consume(): void
    {
        $channels = $this->registry->getChannels($this->connectionName);
        $patterns = $this->registry->getPatterns($this->connectionName);

        if ($channels === [] && $patterns === []) {
            return;
        }

        if ($this->stopped || ! ($this->runningChecker)()) {
            return;
        }

        $this->draining = false;
        $this->activeCoroutines = 0;

        if (Coroutine::inCoroutine()) {
            $this->stopChannel = new Channel(1);
            $this->drainChannel = new Channel(1);
            $maxInFlight = (int) ($this->consumerConfig['max_in_flight'] ?? 1024);
            $this->inFlight = $maxInFlight > 0 ? new Channel($maxInFlight) : null;
        }

        $reconnectEnabled = (bool) ($this->consumerConfig['reconnect'] ?? true);
        $reconnectInterval = (float) ($this->consumerConfig['reconnect_interval'] ?? 3);
        $maxReconnectAttempts = (int) ($this->consumerConfig['max_reconnect_attempts'] ?? 0);
        $readTimeout = (float) ($this->connectionConfig['read_timeout'] ?? -1);
        $pollInterval = $readTimeout > 0.0 ? min($readTimeout, 0.25) : 0.25;

        try {
            // Initial connection (never fires #[OnRedisReconnect])
            try {
                $this->connectAndSubscribe($channels, $patterns);
            } catch (Throwable $e) {
                $this->logger?->error('Redis Pub/Sub initial connection failed.', [
                    'connection' => $this->connectionName,
                    'exception' => $e::class,
                    'message' => $e->getMessage(),
                ]);

                if (! $reconnectEnabled || ! $this->shouldRun()) {
                    return;
                }

                if (! $this->attemptReconnect($channels, $patterns, $reconnectInterval, $maxReconnectAttempts)) {
                    return;
                }
            }

            while ($this->shouldRun()) {
                $adapter = $this->adapter;
                if ($adapter === null) {
                    break;
                }

                $message = $adapter->pop($pollInterval);

                if ($message !== null) {
                    $this->dispatchMessage($message);
                    continue;
                }

                if (! $adapter->isClosed()) {
                    continue;
                }

                $adapter->close();

                if ($this->isStopRequested()) {
                    break;
                }

                $this->dispatchDisconnectHandlers();

                if (! $reconnectEnabled) {
                    break;
                }

                if (! $this->attemptReconnect($channels, $patterns, $reconnectInterval, $maxReconnectAttempts)) {
                    break;
                }

                if (! $this->shouldRun()) {
                    break;
                }

                $this->dispatchReconnectHandlers();
            }
        } finally {
            $this->adapter?->close();
            $this->adapter = null;
            $this->drainActiveCoroutines();
            $this->stopChannel?->close();
            $this->stopChannel = null;
            $this->drainChannel?->close();
            $this->drainChannel = null;
            $this->inFlight?->close();
            $this->inFlight = null;
        }
    }

    public function stop(): void
    {
        $this->stopped = true;
        $this->adapter?->close();
        $this->stopChannel?->close();
        $this->inFlight?->close();
    }

    /**
     * @param list<string> $channels
     * @param list<string> $patterns
     */
    private function connectAndSubscribe(array $channels, array $patterns): void
    {
        $adapter = ($this->adapterFactory)();
        $config = array_merge($this->connectionConfig, ['name' => $this->connectionName]);
        $adapter->connect($config);
        $this->adapter = $adapter;

        try {
            if ($channels !== []) {
                $adapter->subscribe($channels);
            }
            if ($patterns !== []) {
                $adapter->psubscribe($patterns);
            }
        } catch (Throwable $e) {
            $adapter->close();
            if ($this->adapter === $adapter) {
                $this->adapter = null;
            }
            throw $e;
        }
    }

    /**
     * @param list<string> $channels
     * @param list<string> $patterns
     */
    private function attemptReconnect(
        array $channels,
        array $patterns,
        float $reconnectInterval,
        int $maxReconnectAttempts,
    ): bool {
        $attempt = 0;

        while ($this->shouldRun()) {
            if ($maxReconnectAttempts > 0 && $attempt >= $maxReconnectAttempts) {
                $this->logger?->error('Redis Pub/Sub max reconnect attempts reached.', [
                    'connection' => $this->connectionName,
                    'attempts' => $attempt,
                ]);

                return false;
            }

            $this->waitReconnectInterval($reconnectInterval);

            if (! $this->shouldRun()) {
                return false;
            }

            ++$attempt;

            try {
                $this->connectAndSubscribe($channels, $patterns);

                if (! $this->shouldRun()) {
                    $this->adapter?->close();
                    $this->adapter = null;

                    return false;
                }

                return true;
            } catch (Throwable $e) {
                $this->logger?->warning('Redis Pub/Sub reconnect attempt failed.', [
                    'connection' => $this->connectionName,
                    'attempt' => $attempt,
                    'exception' => $e::class,
                    'message' => $e->getMessage(),
                ]);
            }
        }

        return false;
    }

    private function waitReconnectInterval(float $seconds): void
    {
        if ($seconds <= 0.0) {
            return;
        }

        $stopChannel = $this->stopChannel;
        if (! Coroutine::inCoroutine() || $stopChannel === null) {
            Coroutine::sleep($seconds);

            return;
        }

        $remaining = $seconds;
        while ($remaining > 0.0001 && $this->shouldRun()) {
            $slice = min($remaining, 0.25);
            $stopChannel->pop($slice);
            if ($stopChannel->isClosing()) {
                return;
            }
            $remaining -= $slice;
        }
    }

    private function dispatchMessage(PubSubMessage $message): void
    {
        $handlers = $message->pattern !== null
            ? $this->registry->getPatternHandlers($this->connectionName, $message->pattern)
            : $this->registry->getMessageHandlers($this->connectionName, $message->channel);

        foreach ($handlers as $handler) {
            if ($handler->concurrent && Coroutine::inCoroutine()) {
                if ($this->inFlight !== null && ! $this->inFlight->push(true)) {
                    return;
                }
                ++$this->activeCoroutines;
                Coroutine::create(function () use ($handler, $message): void {
                    try {
                        $this->safeDispatch($handler, $message);
                    } finally {
                        $this->inFlight?->pop();
                        $this->decrementActiveCoroutines();
                    }
                });
            } else {
                $this->safeDispatch($handler, $message);
            }
        }
    }

    private function safeDispatch(HandlerDefinition $handler, PubSubMessage $message): void
    {
        try {
            $this->dispatcher->dispatch($handler, $message);
        } catch (Throwable $e) {
            $this->logger?->error('Redis Pub/Sub handler execution failed.', [
                'connection' => $this->connectionName,
                'channel' => $message->channel,
                'pattern' => $message->pattern,
                'handler' => $handler->className . '::' . $handler->methodName,
                'exception' => $e::class,
                'message' => $e->getMessage(),
            ]);
        }
    }

    private function dispatchDisconnectHandlers(): void
    {
        foreach ($this->registry->getDisconnectHandlers($this->connectionName) as $handler) {
            try {
                $this->dispatcher->dispatchLifecycle($handler, $this->connectionName);
            } catch (Throwable $e) {
                $this->logger?->error('Redis Pub/Sub disconnect handler failed.', [
                    'connection' => $this->connectionName,
                    'handler' => $handler->className . '::' . $handler->methodName,
                    'exception' => $e::class,
                    'message' => $e->getMessage(),
                ]);
            }
        }
    }

    private function dispatchReconnectHandlers(): void
    {
        foreach ($this->registry->getReconnectHandlers($this->connectionName) as $handler) {
            if (! $this->shouldRun()) {
                return;
            }

            if ($handler->delayMs > 0 && Coroutine::inCoroutine()) {
                ++$this->activeCoroutines;
                Coroutine::create(function () use ($handler): void {
                    try {
                        $this->waitReconnectInterval($handler->delayMs / 1000.0);
                        if ($this->shouldRun()) {
                            $this->safeDispatchLifecycle($handler);
                        }
                    } finally {
                        $this->decrementActiveCoroutines();
                    }
                });
                continue;
            }

            if ($handler->delayMs > 0) {
                $this->waitReconnectInterval($handler->delayMs / 1000.0);
                if (! $this->shouldRun()) {
                    return;
                }
            }

            $this->safeDispatchLifecycle($handler);
        }
    }

    private function safeDispatchLifecycle(HandlerDefinition $handler): void
    {
        try {
            $this->dispatcher->dispatchLifecycle($handler, $this->connectionName);
        } catch (Throwable $e) {
            $this->logger?->error('Redis Pub/Sub reconnect handler failed.', [
                'connection' => $this->connectionName,
                'handler' => $handler->className . '::' . $handler->methodName,
                'exception' => $e::class,
                'message' => $e->getMessage(),
            ]);
        }
    }

    private function decrementActiveCoroutines(): void
    {
        --$this->activeCoroutines;

        if ($this->draining && $this->activeCoroutines <= 0) {
            $this->drainChannel?->push(true);
        }
    }

    private function drainActiveCoroutines(): void
    {
        $this->draining = true;

        if ($this->activeCoroutines <= 0 || ! Coroutine::inCoroutine() || $this->drainChannel === null) {
            return;
        }

        $drainTimeout = (float) ($this->consumerConfig['drain_timeout'] ?? 5.0);
        if ($drainTimeout <= 0.0) {
            $drainTimeout = -1.0;
        }

        $this->drainChannel->pop($drainTimeout);
    }

    private function shouldRun(): bool
    {
        return ! $this->isStopRequested();
    }

    private function isStopRequested(): bool
    {
        if ($this->stopped || ($this->stopChannel !== null && $this->stopChannel->isClosing())) {
            return true;
        }

        return ! ($this->runningChecker)();
    }
}
