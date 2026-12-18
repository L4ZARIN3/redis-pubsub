<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Dispatcher;

use Hyperf\Di\Annotation\MultipleAnnotationInterface;
use Hyperf\Di\Aop\ProceedingJoinPoint;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\OnRedisPattern;
use HyperfRedisPubSub\Attribute\RedisSubscriber;
use HyperfRedisPubSub\Discovery\HandlerDefinition;
use HyperfRedisPubSub\Discovery\HandlerType;
use Throwable;

use function is_array;

final class AspectMetadataResolver
{
    /**
     * @return array{handler: ?HandlerDefinition, payload: array<mixed>, channel: string, pattern: ?string, connection: string}
     */
    public static function resolve(ProceedingJoinPoint $joinPoint): array
    {
        $context = MessageContext::current();
        if ($context !== null) {
            return [
                'handler' => $context->handler,
                'payload' => $context->payload,
                'channel' => $context->channel,
                'pattern' => $context->pattern,
                'connection' => $context->connection,
            ];
        }

        $annotationMeta = $joinPoint->getAnnotationMetadata();
        $classAttr = $annotationMeta->class[RedisSubscriber::class] ?? null;
        if (! $classAttr instanceof RedisSubscriber) {
            $classAttr = null;
        }

        $methodAttr = self::extractMethodAttribute($annotationMeta->method);
        $args = $joinPoint->getArguments();
        $rawArg0 = $args[0] ?? [];
        $payload = is_array($rawArg0) ? $rawArg0 : [];

        if ($methodAttr === null) {
            return [
                'handler' => null,
                'payload' => $payload,
                'channel' => (string) ($args[1] ?? ''),
                'pattern' => null,
                'connection' => $classAttr !== null ? $classAttr->connection : 'default',
            ];
        }

        $isPattern = $methodAttr instanceof OnRedisPattern;
        $rawTarget = $isPattern ? $methodAttr->pattern : $methodAttr->channel;
        $prefix = ($methodAttr->usePrefix && $classAttr !== null) ? $classAttr->prefix : '';
        $target = $prefix . $rawTarget;
        $connection = $methodAttr->connection ?? ($classAttr !== null ? $classAttr->connection : 'default');

        /** @var class-string $className */
        $className = $joinPoint->className;

        $handler = new HandlerDefinition(
            id: sprintf('%s::%s#fallback', $joinPoint->className, $joinPoint->methodName),
            type: $isPattern ? HandlerType::Pattern : HandlerType::Message,
            className: $className,
            methodName: $joinPoint->methodName,
            connection: $connection,
            target: $target,
            rawTarget: $rawTarget,
            group: $classAttr?->group,
            concurrent: $methodAttr->concurrent ?? ($classAttr !== null ? $classAttr->concurrent : true),
            retry: $methodAttr->retry ?? ($classAttr !== null ? $classAttr->retry : 0),
            retryDelayMs: $methodAttr->retryDelayMs ?? ($classAttr !== null ? $classAttr->retryDelayMs : 100),
            backoffMultiplier: $methodAttr->backoffMultiplier ?? ($classAttr !== null ? $classAttr->backoffMultiplier : 1.0),
            timeout: $methodAttr->timeout ?? $classAttr?->timeout,
            maxConcurrency: $methodAttr->maxConcurrency,
            idempotent: $methodAttr->idempotent,
            idempotencyKey: $methodAttr->idempotencyKey,
            idempotencyTtl: $methodAttr->idempotencyTtl,
            deadLetterChannel: $methodAttr->deadLetterChannel ?? $classAttr?->deadLetterChannel,
            ignoreExceptions: $methodAttr->ignoreExceptions,
            log: $methodAttr->log ?? ($classAttr !== null && $classAttr->log),
            filter: $methodAttr->filter,
            dtoClass: $methodAttr->dto,
            parameterNames: $joinPoint->arguments['order'] ?? [],
            parameterCount: count($joinPoint->arguments['order'] ?? []),
            expectsPayload: count($joinPoint->arguments['order'] ?? []) >= 1,
        );

        $channel = (string) ($args[1] ?? ($isPattern ? '' : $target));
        $pattern = $isPattern ? (string) ($args[2] ?? $target) : null;

        return [
            'handler' => $handler,
            'payload' => $payload,
            'channel' => $channel,
            'pattern' => $pattern,
            'connection' => $connection,
        ];
    }

    /**
     * @param list<class-string<Throwable>> $ignoreExceptions
     */
    public static function isIgnoredException(Throwable $e, array $ignoreExceptions): bool
    {
        foreach ($ignoreExceptions as $ignored) {
            if ($e instanceof $ignored) {
                return true;
            }
        }

        return false;
    }

    /**
     * @param array<string, mixed> $methodAnnotations
     */
    private static function extractMethodAttribute(array $methodAnnotations): OnRedisMessage|OnRedisPattern|null
    {
        foreach ([OnRedisMessage::class, OnRedisPattern::class] as $attrClass) {
            if (! isset($methodAnnotations[$attrClass])) {
                continue;
            }

            $entry = $methodAnnotations[$attrClass];
            if ($entry instanceof MultipleAnnotationInterface) {
                $first = $entry->toAnnotations()[0] ?? null;

                return ($first instanceof OnRedisMessage || $first instanceof OnRedisPattern) ? $first : null;
            }

            if ($entry instanceof OnRedisMessage || $entry instanceof OnRedisPattern) {
                return $entry;
            }
        }

        return null;
    }
}
