<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Aspect;

use DateTimeImmutable;
use DateTimeInterface;
use DateTimeZone;
use Hyperf\Contract\StdoutLoggerInterface;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Di\Aop\AbstractAspect;
use Hyperf\Di\Aop\ProceedingJoinPoint;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\OnRedisPattern;
use HyperfRedisPubSub\Contract\PublisherInterface;
use HyperfRedisPubSub\Dispatcher\AspectMetadataResolver;
use HyperfRedisPubSub\Dispatcher\MessageContext;
use HyperfRedisPubSub\Exception\HandlerTimeoutException;
use JsonException;
use Psr\Container\ContainerInterface;
use Psr\Log\LoggerInterface;
use Throwable;

use function is_array;

class RetryAndDeadLetterAspect extends AbstractAspect
{
    /** @var list<class-string> */
    public array $annotations = [
        OnRedisMessage::class,
        OnRedisPattern::class,
    ];

    public ?int $priority = 100;

    private ?LoggerInterface $logger = null;

    public function __construct(
        private readonly PublisherInterface $publisher,
        private readonly ContainerInterface $container,
        ?LoggerInterface $logger = null,
    ) {
        $this->logger = $logger ?? $this->resolveLogger();
    }

    public function process(ProceedingJoinPoint $proceedingJoinPoint)
    {
        $resolved = AspectMetadataResolver::resolve($proceedingJoinPoint);
        $handler = $resolved['handler'];
        $payload = $resolved['payload'];
        $channel = $resolved['channel'];
        $pattern = $resolved['pattern'];
        $connection = $resolved['connection'];

        $maxRetries = $handler !== null ? max(0, $handler->retry) : 0;
        $retryDelayMs = $handler !== null ? max(0, $handler->retryDelayMs) : 100;
        $backoffMultiplier = $handler !== null ? $handler->backoffMultiplier : 1.0;
        if ($backoffMultiplier <= 0.0) {
            $backoffMultiplier = 1.0;
        }
        $ignoreExceptions = $handler !== null ? $handler->ignoreExceptions : [];
        $deadLetterChannel = $handler?->deadLetterChannel;
        $token = MessageContext::current()?->executionToken;

        // ProceedingJoinPoint::processOriginalMethod() resets $pipe to null, so preserve it across retries.
        $nextPipe = $proceedingJoinPoint->pipe;
        $attempts = 0;
        $lastException = null;

        while (true) {
            if ($token !== null && $token->isCancelled()) {
                throw $lastException ?? new HandlerTimeoutException(sprintf(
                    'Handler "%s::%s" cancelled due to timeout.',
                    $proceedingJoinPoint->className,
                    $proceedingJoinPoint->methodName
                ));
            }

            ++$attempts;

            try {
                $proceedingJoinPoint->pipe = $nextPipe;

                return $proceedingJoinPoint->process();
            } catch (Throwable $e) {
                $lastException = $e;

                if (AspectMetadataResolver::isIgnoredException($e, $ignoreExceptions)) {
                    throw $e;
                }

                $cancelled = $token !== null && $token->isCancelled();
                if ($attempts > $maxRetries || $cancelled) {
                    if (! $cancelled && $deadLetterChannel !== null && $deadLetterChannel !== '') {
                        $this->publishDeadLetter(
                            deadLetterChannel: $deadLetterChannel,
                            originalChannel: $channel,
                            pattern: $pattern,
                            payload: $payload,
                            exception: $e,
                            attempts: $attempts,
                            connection: $connection,
                        );
                    }

                    throw $e;
                }

                $delayMs = $retryDelayMs * ($backoffMultiplier ** ($attempts - 1));
                if ($delayMs > 0.0) {
                    $seconds = $delayMs / 1000.0;
                    if ($token !== null) {
                        if (! $token->sleep($seconds)) {
                            throw $e;
                        }
                    } else {
                        Coroutine::sleep($seconds);
                    }
                }
            }
        }
    }

    /**
     * @param array<mixed> $payload
     */
    private function publishDeadLetter(
        string $deadLetterChannel,
        string $originalChannel,
        ?string $pattern,
        array $payload,
        Throwable $exception,
        int $attempts,
        string $connection,
    ): void {
        $envelopePayload = $this->resolveDeadLetterPayload($payload);

        $envelope = [
            'original_channel' => $originalChannel,
            'pattern' => $pattern,
            'payload' => $envelopePayload,
            'exception_class' => $exception::class,
            'exception_message' => $exception->getMessage(),
            'attempts' => $attempts,
            'failed_at' => (new DateTimeImmutable('now', new DateTimeZone('UTC')))->format(DateTimeInterface::ATOM),
        ];

        try {
            $this->publisher->publish($deadLetterChannel, $envelope, $connection);
        } catch (Throwable $dlqError) {
            $this->logger?->error('Failed to publish message to Redis Pub/Sub dead-letter channel.', [
                'dead_letter_channel' => $deadLetterChannel,
                'original_channel' => $originalChannel,
                'connection' => $connection,
                'exception_class' => $dlqError::class,
                'exception_message' => $dlqError->getMessage(),
            ]);
        }
    }

    /**
     * @param array<mixed> $payload
     * @return array<mixed>|string
     */
    private function resolveDeadLetterPayload(array $payload): array|string
    {
        if ($payload !== []) {
            return $payload;
        }

        $rawPayload = MessageContext::current()?->rawPayload;
        if ($rawPayload === null || $rawPayload === '' || $rawPayload === '{}' || $rawPayload === '[]') {
            return $payload;
        }

        try {
            $decoded = json_decode($rawPayload, true, 512, JSON_THROW_ON_ERROR);

            return is_array($decoded) ? $decoded : $rawPayload;
        } catch (JsonException) {
            return $rawPayload;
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
            // Ignore missing logger config.
        }

        try {
            if ($this->container->has(StdoutLoggerInterface::class)) {
                $logger = $this->container->get(StdoutLoggerInterface::class);
                if ($logger instanceof LoggerInterface) {
                    return $logger;
                }
            }
        } catch (Throwable) {
            return null;
        }

        return null;
    }
}
