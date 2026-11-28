<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Aspect;

use Hyperf\Context\Context;
use Hyperf\Contract\StdoutLoggerInterface;
use Hyperf\Di\Aop\AbstractAspect;
use Hyperf\Di\Aop\ProceedingJoinPoint;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\OnRedisPattern;
use HyperfRedisPubSub\Dispatcher\AspectMetadataResolver;
use HyperfRedisPubSub\Dispatcher\MessageContext;
use Psr\Container\ContainerInterface;
use Psr\Log\LoggerInterface;
use Throwable;

use function is_string;

class ObservabilityAspect extends AbstractAspect
{
    /** @var list<class-string> */
    public array $annotations = [
        OnRedisMessage::class,
        OnRedisPattern::class,
    ];

    public ?int $priority = 500;

    private ?LoggerInterface $logger = null;

    public function __construct(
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
        $logEnabled = $handler !== null && $handler->log;
        $handlerName = ($handler !== null ? $handler->className : $proceedingJoinPoint->className)
            . '::'
            . ($handler !== null ? $handler->methodName : $proceedingJoinPoint->methodName);

        $hadCorrelationId = Context::has(MessageContext::CORRELATION_ID_KEY);
        $previousCorrelationId = $hadCorrelationId ? Context::get(MessageContext::CORRELATION_ID_KEY) : null;

        $hadMessageId = Context::has(MessageContext::MESSAGE_ID_KEY);
        $previousMessageId = $hadMessageId ? Context::get(MessageContext::MESSAGE_ID_KEY) : null;

        $correlationId = $this->extractStringId($payload['correlation_id'] ?? $payload['meta']['correlation_id'] ?? null)
            ?? (is_string($previousCorrelationId) && $previousCorrelationId !== '' ? $previousCorrelationId : null)
            ?? $this->generateUuidV4();

        $messageId = $this->extractStringId($payload['message_id'] ?? $payload['event_id'] ?? null)
            ?? $this->generateUuidV4();

        Context::set(MessageContext::CORRELATION_ID_KEY, $correlationId);
        Context::set(MessageContext::MESSAGE_ID_KEY, $messageId);

        $messageContext = MessageContext::current();
        if ($messageContext !== null) {
            $messageContext->correlationId = $correlationId;
            $messageContext->messageId = $messageId;
        }

        $baseLogContext = [
            'correlation_id' => $correlationId,
            'message_id' => $messageId,
            'connection' => $connection,
            'channel' => $channel,
            'pattern' => $pattern,
            'handler' => $handlerName,
        ];

        if ($logEnabled) {
            $this->logger?->info('Redis Pub/Sub message started.', $baseLogContext);
        }

        $startNs = hrtime(true);

        try {
            $result = $proceedingJoinPoint->process();
            $latencyMs = round((hrtime(true) - $startNs) / 1_000_000, 3);

            if ($logEnabled) {
                if ($messageContext?->filtered) {
                    $this->logger?->debug('Redis Pub/Sub message skipped by filter.', $baseLogContext + [
                        'latency_ms' => $latencyMs,
                    ]);
                } else {
                    $this->logger?->info('Redis Pub/Sub message processed.', $baseLogContext + [
                        'latency_ms' => $latencyMs,
                    ]);
                }
            }

            return $result;
        } catch (Throwable $e) {
            $latencyMs = round((hrtime(true) - $startNs) / 1_000_000, 3);

            if ($logEnabled) {
                $this->logger?->error('Redis Pub/Sub message failed.', $baseLogContext + [
                    'latency_ms' => $latencyMs,
                    'exception_class' => $e::class,
                    'exception_message' => $e->getMessage(),
                ]);
            }

            throw $e;
        } finally {
            if ($hadCorrelationId) {
                Context::set(MessageContext::CORRELATION_ID_KEY, $previousCorrelationId);
            } else {
                Context::destroy(MessageContext::CORRELATION_ID_KEY);
            }

            if ($hadMessageId) {
                Context::set(MessageContext::MESSAGE_ID_KEY, $previousMessageId);
            } else {
                Context::destroy(MessageContext::MESSAGE_ID_KEY);
            }
        }
    }

    private function extractStringId(mixed $value): ?string
    {
        if (is_string($value) && $value !== '') {
            return $value;
        }

        return null;
    }

    private function generateUuidV4(): string
    {
        $bytes = random_bytes(16);
        $bytes[6] = chr((ord($bytes[6]) & 0x0F) | 0x40);
        $bytes[8] = chr((ord($bytes[8]) & 0x3F) | 0x80);

        return vsprintf('%s%s-%s-%s-%s-%s%s%s', str_split(bin2hex($bytes), 4));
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
            // Fall through to StdoutLoggerInterface if logger config is not published.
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
