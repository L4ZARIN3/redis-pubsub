<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Process;

use Closure;
use Hyperf\Contract\ConfigInterface;
use Hyperf\Contract\StdoutLoggerInterface;
use Hyperf\Coordinator\Constants;
use Hyperf\Coordinator\CoordinatorManager;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Engine\Channel;
use Hyperf\Process\AbstractProcess;
use Hyperf\Process\ProcessManager;
use HyperfRedisPubSub\Contract\MessageDispatcherInterface;
use HyperfRedisPubSub\Contract\SubscriberAdapterInterface;
use HyperfRedisPubSub\Discovery\HandlerRegistry;
use HyperfRedisPubSub\Subscriber\ConnectionConsumer;
use HyperfRedisPubSub\Subscriber\RedisSubscriberAdapter;
use Psr\Container\ContainerInterface;
use Psr\Log\LoggerInterface;
use Throwable;

class RedisSubscriberProcess extends AbstractProcess
{
    public string $name = 'redis-pubsub-subscriber';

    public int $nums = 1;

    /** @var list<ConnectionConsumer> */
    private array $consumers = [];

    private ?LoggerInterface $logger = null;

    /** @var ?Closure(): SubscriberAdapterInterface */
    private readonly ?Closure $adapterFactory;

    /**
     * @param null|callable(): SubscriberAdapterInterface $adapterFactory
     */
    public function __construct(
        ContainerInterface $container,
        private readonly HandlerRegistry $registry,
        private readonly MessageDispatcherInterface $dispatcher,
        private readonly ConfigInterface $config,
        ?LoggerInterface $logger = null,
        ?callable $adapterFactory = null,
    ) {
        parent::__construct($container);
        $this->logger = $logger ?? $this->resolveLogger();
        $this->adapterFactory = $adapterFactory !== null ? Closure::fromCallable($adapterFactory) : null;
    }

    public function isEnable($server): bool
    {
        $enabled = $this->config->get('redis_pubsub.consumer.enabled', true) === true;

        return $enabled && $this->registry->hasMessageHandlers();
    }

    public function handle(): void
    {
        $connections = $this->registry->getConnections();
        if ($connections === []) {
            return;
        }

        $consumerConfig = (array) $this->config->get('redis_pubsub.consumer', []);
        $connectionsConfig = (array) $this->config->get('redis_pubsub.connections', []);
        $this->consumers = [];

        $stdoutLogger = $this->resolveStdoutLogger();

        $adapterFactory = $this->adapterFactory ?? function () use ($stdoutLogger): SubscriberAdapterInterface {
            if (method_exists($this->container, 'make') && $this->container->has(SubscriberAdapterInterface::class)) {
                $parameters = $stdoutLogger !== null ? ['logger' => $stdoutLogger] : [];
                $adapter = $this->container->make(SubscriberAdapterInterface::class, $parameters);
                if ($adapter instanceof SubscriberAdapterInterface) {
                    return $adapter;
                }
            }

            return new RedisSubscriberAdapter($stdoutLogger);
        };

        $total = count($connections);
        $doneChannel = Coroutine::inCoroutine() ? new Channel($total) : null;
        $shutdownWatcherStop = Coroutine::inCoroutine() ? new Channel(1) : null;

        foreach ($connections as $connectionName) {
            $connConfig = (array) ($connectionsConfig[$connectionName] ?? []);
            $consumer = new ConnectionConsumer(
                connectionName: $connectionName,
                connectionConfig: $connConfig,
                consumerConfig: $consumerConfig,
                registry: $this->registry,
                dispatcher: $this->dispatcher,
                adapterFactory: $adapterFactory,
                logger: $this->logger,
            );
            $this->consumers[] = $consumer;

            if (Coroutine::inCoroutine() && $doneChannel !== null) {
                Coroutine::create(static function () use ($consumer, $doneChannel): void {
                    try {
                        $consumer->consume();
                    } finally {
                        $doneChannel->push(true);
                    }
                });
            } else {
                $consumer->consume();
            }
        }

        if (Coroutine::inCoroutine() && $doneChannel !== null && $shutdownWatcherStop !== null) {
            $watchWorkerExit = ! CoordinatorManager::until(Constants::WORKER_EXIT)->isClosing();

            Coroutine::create(function () use ($shutdownWatcherStop, $watchWorkerExit): void {
                while (ProcessManager::isRunning()) {
                    if ($shutdownWatcherStop->pop(0.1) !== false || $shutdownWatcherStop->isClosing()) {
                        return;
                    }
                    if ($watchWorkerExit && CoordinatorManager::until(Constants::WORKER_EXIT)->yield(0.05)) {
                        ProcessManager::setRunning(false);
                        break;
                    }
                }
                $this->stop();
            });

            for ($i = 0; $i < $total; ++$i) {
                $doneChannel->pop();
            }

            $shutdownWatcherStop->close();
            $doneChannel->close();
        }
    }

    public function stop(): void
    {
        foreach ($this->consumers as $consumer) {
            $consumer->stop();
        }
    }

    private function resolveLogger(): ?LoggerInterface
    {
        try {
            if ($this->container->has(LoggerInterface::class)) {
                $logger = $this->container->get(LoggerInterface::class);
                if ($logger instanceof LoggerInterface) {
                    return $logger;
                }
            }
        } catch (Throwable) {
            // Fall through to StdoutLoggerInterface.
        }

        return $this->resolveStdoutLogger();
    }

    private function resolveStdoutLogger(): ?StdoutLoggerInterface
    {
        try {
            if ($this->container->has(StdoutLoggerInterface::class)) {
                $logger = $this->container->get(StdoutLoggerInterface::class);
                if ($logger instanceof StdoutLoggerInterface) {
                    return $logger;
                }
            }
        } catch (Throwable) {
            return null;
        }

        return null;
    }
}
