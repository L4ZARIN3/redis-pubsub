<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Aspect;

use Hyperf\Contract\ConfigInterface;
use Hyperf\Di\Aop\AbstractAspect;
use Hyperf\Di\Aop\ProceedingJoinPoint;
use Hyperf\Redis\RedisFactory;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\OnRedisPattern;
use HyperfRedisPubSub\Dispatcher\AspectMetadataResolver;
use HyperfRedisPubSub\Dispatcher\MessageContext;
use HyperfRedisPubSub\Dispatcher\PayloadFilter;
use HyperfRedisPubSub\Exception\HandlerTimeoutException;
use HyperfRedisPubSub\Exception\SerializationException;
use Throwable;

use function is_scalar;
use function is_string;

class IdempotencyAspect extends AbstractAspect
{
    /** @var list<class-string> */
    public array $annotations = [
        OnRedisMessage::class,
        OnRedisPattern::class,
    ];

    public ?int $priority = 300;

    public function __construct(
        private readonly ConfigInterface $config,
        private readonly RedisFactory $redisFactory,
    ) {
    }

    public function process(ProceedingJoinPoint $proceedingJoinPoint)
    {
        $resolved = AspectMetadataResolver::resolve($proceedingJoinPoint);
        $handler = $resolved['handler'];

        if ($handler === null || ! $handler->idempotent) {
            return $proceedingJoinPoint->process();
        }

        $payload = $resolved['payload'];
        $channel = $resolved['channel'];
        $connection = $resolved['connection'];

        $rawKeyMaterial = $this->resolveKeyMaterial(
            $handler->idempotencyKey,
            $payload,
            $handler->className,
            $handler->methodName
        );

        $hash = hash('sha256', sprintf(
            '%s::%s|%s|%s',
            $handler->className,
            $handler->methodName,
            $channel,
            $rawKeyMaterial
        ));

        $prefix = (string) $this->config->get('redis_pubsub.idempotency.prefix', 'redis_pubsub:idemp:');
        $redisKey = $prefix . $hash;

        $poolName = (string) $this->config->get("redis_pubsub.connections.{$connection}.publish_pool", 'default');
        $redis = $this->redisFactory->get($poolName);

        $acquired = $redis->set($redisKey, '1', ['nx', 'ex' => $handler->idempotencyTtl]);
        if ($acquired !== true) {
            return null;
        }

        try {
            return $proceedingJoinPoint->process();
        } catch (Throwable $e) {
            // A timeout is uncertain: the handler may still complete in its orphaned
            // coroutine, so keep the key to avoid double-processing on redelivery.
            $keepKey = $e instanceof HandlerTimeoutException
                || AspectMetadataResolver::isIgnoredException($e, $handler->ignoreExceptions);

            if (! $keepKey) {
                try {
                    $redis->del($redisKey);
                } catch (Throwable) {
                    // Best-effort cleanup; preserve original exception.
                }
            }

            throw $e;
        }
    }

    /**
     * @param array<mixed> $payload
     */
    private function resolveKeyMaterial(
        ?string $idempotencyKey,
        array $payload,
        string $className,
        string $methodName,
    ): string {
        if ($idempotencyKey !== null && $idempotencyKey !== '') {
            if (! PayloadFilter::has($payload, $idempotencyKey)) {
                throw new SerializationException(sprintf(
                    'Missing idempotency key "%s" in payload for "%s::%s".',
                    $idempotencyKey,
                    $className,
                    $methodName
                ));
            }

            $value = PayloadFilter::get($payload, $idempotencyKey);
            if ($value === null || $value === '') {
                throw new SerializationException(sprintf(
                    'Idempotency key "%s" cannot be null or empty for "%s::%s".',
                    $idempotencyKey,
                    $className,
                    $methodName
                ));
            }

            if (is_scalar($value)) {
                return (string) $value;
            }

            return (string) json_encode($value, JSON_THROW_ON_ERROR);
        }

        $context = MessageContext::current();
        if ($context !== null && $context->rawPayload !== '') {
            return $context->rawPayload;
        }

        return (string) json_encode($payload, JSON_THROW_ON_ERROR);
    }
}
