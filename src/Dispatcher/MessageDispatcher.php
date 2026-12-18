<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Dispatcher;

use Hyperf\Context\Context;
use Hyperf\Di\Annotation\AnnotationCollector;
use Hyperf\Di\Annotation\AspectCollector;
use Hyperf\Di\Aop\Aspect;
use Hyperf\Di\Aop\Pipeline;
use Hyperf\Di\Aop\ProceedingJoinPoint;
use Hyperf\Di\Aop\ProxyTrait;
use HyperfRedisPubSub\Aspect\ConcurrencyAndTimeoutAspect;
use HyperfRedisPubSub\Aspect\IdempotencyAspect;
use HyperfRedisPubSub\Aspect\ObservabilityAspect;
use HyperfRedisPubSub\Aspect\PayloadAndFilterAspect;
use HyperfRedisPubSub\Aspect\RetryAndDeadLetterAspect;
use HyperfRedisPubSub\Contract\MessageDispatcherInterface;
use HyperfRedisPubSub\Contract\SerializerInterface;
use HyperfRedisPubSub\Discovery\DtoHydrator;
use HyperfRedisPubSub\Discovery\HandlerDefinition;
use HyperfRedisPubSub\Discovery\HandlerType;
use HyperfRedisPubSub\Exception\SerializationException;
use HyperfRedisPubSub\Subscriber\PubSubMessage;
use Psr\Container\ContainerInterface;
use ReflectionClass;
use ReflectionException;
use ReflectionMethod;

use function array_key_exists;
use function Hyperf\Support\class_uses_recursive;
use function in_array;
use function is_array;
use function is_file;
use function is_string;

class MessageDispatcher implements MessageDispatcherInterface
{
    /** @var list<class-string> */
    private const array ASPECT_PIPELINE = [
        ObservabilityAspect::class,
        PayloadAndFilterAspect::class,
        IdempotencyAspect::class,
        ConcurrencyAndTimeoutAspect::class,
        RetryAndDeadLetterAspect::class,
    ];

    /** @var array<class-string, bool> */
    private array $proxiedClassCache = [];

    /** @var array<string, ?list<class-string>> */
    private array $proxiedMethodTargetCache = [];

    /** @var array<string, bool> */
    private array $activeAspectCache = [];

    public function __construct(
        private readonly ContainerInterface $container,
        private readonly SerializerInterface $serializer,
        private readonly DtoHydrator $hydrator,
    ) {
    }

    public function dispatch(HandlerDefinition $handler, PubSubMessage $message): void
    {
        $needsPayloadDecode = $handler->expectsPayload
            || $handler->filter !== null
            || $handler->idempotencyKey !== null
            || $handler->dtoClass !== null;

        try {
            $decodedPayload = $needsPayloadDecode
                ? $this->serializer->deserialize($message->payload)
                : [];
        } catch (SerializationException $e) {
            $this->runObservedFailure($handler, $message, $e);

            throw $e;
        }

        $instance = $this->container->get($handler->className);
        $proxyTargets = $this->resolveProxyTargets($instance, $handler);
        $isAopProxied = $proxyTargets !== null && $this->hasActivePackageAspect($proxyTargets, $handler->methodName);

        $context = new MessageContext(
            handler: $handler,
            channel: $message->channel,
            pattern: $message->pattern,
            connection: $message->connection,
            payload: $decodedPayload,
            rawPayload: $message->payload,
        );

        $hasPrevious = Context::has(MessageContext::CONTEXT_KEY);
        $previous = $hasPrevious ? Context::get(MessageContext::CONTEXT_KEY) : null;
        Context::set(MessageContext::CONTEXT_KEY, $context);

        try {
            if ($isAopProxied) {
                $this->dispatchViaProxy($instance, $handler, $decodedPayload, $message, $proxyTargets);
            } else {
                $this->dispatchViaPipeline($instance, $handler, $decodedPayload, $message);
            }
        } finally {
            if ($hasPrevious) {
                Context::set(MessageContext::CONTEXT_KEY, $previous);
            } else {
                Context::destroy(MessageContext::CONTEXT_KEY);
            }
        }
    }

    public function dispatchLifecycle(HandlerDefinition $handler, string $connection): void
    {
        $instance = $this->container->get($handler->className);
        $args = $handler->parameterCount >= 1 ? [$connection] : [];

        $instance->{$handler->methodName}(...$args);
    }

    /**
     * @param array<mixed> $decodedPayload
     * @param list<class-string> $proxyTargets
     */
    private function dispatchViaProxy(
        object $instance,
        HandlerDefinition $handler,
        array $decodedPayload,
        PubSubMessage $message,
        array $proxyTargets,
    ): void {
        if ($handler->firstParamRequiresDtoClass) {
            if ($handler->filter !== null && $handler->filter !== [] && ! PayloadFilter::matches($decodedPayload, $handler->filter)) {
                $this->runPreProxyAbortPipeline($handler, $decodedPayload, $message, null, $proxyTargets);

                return;
            }

            try {
                if ($handler->dtoMetadata !== null) {
                    $firstArg = $this->hydrator->hydrate($decodedPayload, $handler->dtoMetadata);
                } elseif ($handler->dtoClass !== null) {
                    $firstArg = $this->hydrator->hydrateByClass($decodedPayload, $handler->dtoClass);
                } else {
                    $firstArg = $decodedPayload;
                }
            } catch (SerializationException $e) {
                $this->runPreProxyAbortPipeline($handler, $decodedPayload, $message, $e, $proxyTargets);

                throw $e;
            }
        } else {
            $firstArg = $decodedPayload;
        }

        $args = $this->buildPositionalArguments($handler, $firstArg, $message);
        $instance->{$handler->methodName}(...$args);
    }

    private function runObservedFailure(HandlerDefinition $handler, PubSubMessage $message, SerializationException $exception): void
    {
        if (! $this->container->has(ObservabilityAspect::class)) {
            return;
        }

        $context = new MessageContext(
            handler: $handler,
            channel: $message->channel,
            pattern: $message->pattern,
            connection: $message->connection,
            payload: [],
            rawPayload: $message->payload,
        );

        $hasPrevious = Context::has(MessageContext::CONTEXT_KEY);
        $previous = $hasPrevious ? Context::get(MessageContext::CONTEXT_KEY) : null;
        Context::set(MessageContext::CONTEXT_KEY, $context);

        try {
            $joinPoint = new ProceedingJoinPoint(
                originalMethod: static function () use ($exception): never {
                    throw $exception;
                },
                className: $handler->className,
                methodName: $handler->methodName,
                arguments: ['order' => [], 'keys' => [], 'variadic' => ''],
            );

            $pipeline = new Pipeline($this->container);
            $pipeline->via('process')
                ->through([$this->container->get(ObservabilityAspect::class)])
                ->send($joinPoint)
                ->then(static fn (ProceedingJoinPoint $point): mixed => $point->processOriginalMethod());
        } finally {
            if ($hasPrevious) {
                Context::set(MessageContext::CONTEXT_KEY, $previous);
            } else {
                Context::destroy(MessageContext::CONTEXT_KEY);
            }
        }
    }

    /**
     * @param array<mixed> $decodedPayload
     * @param list<class-string> $proxyTargets
     */
    private function runPreProxyAbortPipeline(
        HandlerDefinition $handler,
        array $decodedPayload,
        PubSubMessage $message,
        ?SerializationException $hydrationError = null,
        array $proxyTargets = [],
    ): void {
        $args = $this->buildPositionalArguments($handler, $decodedPayload, $message);
        $keys = [];
        foreach ($handler->parameterNames as $index => $paramName) {
            $keys[$paramName] = $args[$index];
        }

        $joinPoint = new ProceedingJoinPoint(
            originalMethod: static function () use ($hydrationError): mixed {
                if ($hydrationError !== null) {
                    throw $hydrationError;
                }

                return null;
            },
            className: $handler->className,
            methodName: $handler->methodName,
            arguments: [
                'order' => $handler->parameterNames,
                'keys' => $keys,
                'variadic' => '',
            ],
        );

        $pipes = [];
        if (
            $this->container->has(ObservabilityAspect::class)
            && ($proxyTargets === [] || $this->hasActivePackageAspect($proxyTargets, $handler->methodName, ObservabilityAspect::class))
        ) {
            $pipes[] = $this->container->get(ObservabilityAspect::class);
        }
        if ($proxyTargets === [] || $this->hasActivePackageAspect($proxyTargets, $handler->methodName, PayloadAndFilterAspect::class)) {
            $pipes[] = $this->container->has(PayloadAndFilterAspect::class)
                ? $this->container->get(PayloadAndFilterAspect::class)
                : new PayloadAndFilterAspect($this->hydrator);
        }

        if ($pipes === []) {
            $joinPoint->processOriginalMethod();

            return;
        }

        $pipeline = new Pipeline($this->container);
        $pipeline->via('process')
            ->through($pipes)
            ->send($joinPoint)
            ->then(static fn (ProceedingJoinPoint $point): mixed => $point->processOriginalMethod());
    }

    /**
     * @param array<mixed> $decodedPayload
     */
    private function dispatchViaPipeline(
        object $instance,
        HandlerDefinition $handler,
        array $decodedPayload,
        PubSubMessage $message,
    ): void {
        $args = $this->buildPositionalArguments($handler, $decodedPayload, $message);
        $keys = [];
        foreach ($handler->parameterNames as $index => $paramName) {
            $keys[$paramName] = $args[$index];
        }

        $methodName = $handler->methodName;
        $closure = (function (mixed ...$callArgs) use ($methodName): mixed {
            return $this->{$methodName}(...$callArgs);
        })->bindTo($instance, $instance);

        $joinPoint = new ProceedingJoinPoint(
            originalMethod: $closure,
            className: $handler->className,
            methodName: $handler->methodName,
            arguments: [
                'order' => $handler->parameterNames,
                'keys' => $keys,
                'variadic' => '',
            ],
        );

        $pipes = [];
        foreach (self::ASPECT_PIPELINE as $aspectClass) {
            if ($this->container->has($aspectClass)) {
                $pipes[] = $this->container->get($aspectClass);
            }
        }

        if ($pipes === []) {
            $joinPoint->processOriginalMethod();

            return;
        }

        $pipeline = new Pipeline($this->container);
        $pipeline->via('process')
            ->through($pipes)
            ->send($joinPoint)
            ->then(static fn (ProceedingJoinPoint $point): mixed => $point->processOriginalMethod());
    }

    /**
     * @return list<mixed>
     */
    private function buildPositionalArguments(
        HandlerDefinition $handler,
        mixed $firstArg,
        PubSubMessage $message,
    ): array {
        if ($handler->parameterCount === 0) {
            return [];
        }

        if ($handler->type === HandlerType::Pattern) {
            return array_slice([
                $firstArg,
                $message->channel,
                $message->pattern ?? $handler->target,
                $message->connection,
            ], 0, $handler->parameterCount);
        }

        return array_slice([
            $firstArg,
            $message->channel,
            $message->connection,
        ], 0, $handler->parameterCount);
    }

    /**
     * @return ?list<class-string>
     */
    private function resolveProxyTargets(object $instance, HandlerDefinition $handler): ?array
    {
        $actualClass = $instance::class;
        $hasAnyProxyTrait = $this->proxiedClassCache[$actualClass]
            ??= in_array(ProxyTrait::class, class_uses_recursive($instance), true);

        if (! $hasAnyProxyTrait) {
            return null;
        }

        $cacheKey = $actualClass . '::' . $handler->methodName;
        if (! array_key_exists($cacheKey, $this->proxiedMethodTargetCache)) {
            $this->proxiedMethodTargetCache[$cacheKey] = $this->inspectMethodProxyTargets($actualClass, $handler->methodName);
        }

        return $this->proxiedMethodTargetCache[$cacheKey];
    }

    /**
     * @param class-string $actualClass
     * @return ?list<class-string>
     */
    private function inspectMethodProxyTargets(string $actualClass, string $methodName): ?array
    {
        try {
            $reflectionMethod = new ReflectionMethod($actualClass, $methodName);
        } catch (ReflectionException) {
            return null;
        }

        $declaringClass = $reflectionMethod->getDeclaringClass();
        $declaringClassName = $declaringClass->getName();

        $matchedTrait = $this->findDeclaringTrait($declaringClassName, $reflectionMethod);
        $sourceUnit = $matchedTrait ?? $declaringClassName;

        if (! in_array(ProxyTrait::class, class_uses($sourceUnit) ?: [], true)) {
            return null;
        }

        $file = $reflectionMethod->getFileName();
        $startLine = $reflectionMethod->getStartLine();
        $endLine = $reflectionMethod->getEndLine();

        if (is_string($file) && $file !== '' && is_file($file) && $startLine !== false && $endLine !== false) {
            if (! $this->methodSourceContainsProxyCall($file, $startLine, $endLine)) {
                return null;
            }
        }

        if ($matchedTrait !== null) {
            return array_values(array_unique([$matchedTrait, $declaringClassName]));
        }

        return [$declaringClassName];
    }

    /**
     * @param class-string $declaringClassName
     * @return ?class-string
     */
    private function findDeclaringTrait(string $declaringClassName, ReflectionMethod $reflectionMethod): ?string
    {
        $methodFile = $reflectionMethod->getFileName();
        $methodStart = $reflectionMethod->getStartLine();
        $methodEnd = $reflectionMethod->getEndLine();

        if (! is_string($methodFile) || $methodStart === false || $methodEnd === false) {
            return null;
        }

        foreach ($this->collectOwnTraits($declaringClassName) as $trait) {
            if (! trait_exists($trait)) {
                continue;
            }

            $traitReflection = new ReflectionClass($trait);
            $traitStart = $traitReflection->getStartLine();
            $traitEnd = $traitReflection->getEndLine();

            if (
                $traitReflection->getFileName() === $methodFile
                && $traitStart !== false
                && $traitEnd !== false
                && $methodStart >= $traitStart
                && $methodEnd <= $traitEnd
            ) {
                return $trait;
            }
        }

        return null;
    }

    /**
     * @param class-string $classOrTrait
     * @return list<class-string>
     */
    private function collectOwnTraits(string $classOrTrait): array
    {
        /** @var array<class-string, class-string> $visited */
        $visited = [];
        /** @var list<class-string> $stack */
        $stack = array_values(class_uses($classOrTrait) ?: []);

        while ($stack !== []) {
            $trait = array_pop($stack);
            if (isset($visited[$trait])) {
                continue;
            }

            $visited[$trait] = $trait;
            foreach (class_uses($trait) ?: [] as $nested) {
                if (! isset($visited[$nested])) {
                    $stack[] = $nested;
                }
            }
        }

        return array_values($visited);
    }

    private function methodSourceContainsProxyCall(string $file, int $startLine, int $endLine): bool
    {
        $lines = @file($file);
        if ($lines === false) {
            return true;
        }

        $slice = array_slice($lines, max(0, $startLine - 1), max(1, $endLine - $startLine + 1));

        return preg_match('/__proxyCall\s*\(/', implode('', $slice)) === 1;
    }

    /**
     * @param list<class-string> $targetClasses
     * @param ?class-string $specificAspect
     */
    private function hasActivePackageAspect(array $targetClasses, string $methodName, ?string $specificAspect = null): bool
    {
        $key = implode('|', $targetClasses) . '::' . $methodName . '::' . ($specificAspect ?? '*');

        return $this->activeAspectCache[$key] ??= $this->computeActivePackageAspect($targetClasses, $methodName, $specificAspect);
    }

    /**
     * @param list<class-string> $targetClasses
     * @param ?class-string $specificAspect
     */
    protected function computeActivePackageAspect(array $targetClasses, string $methodName, ?string $specificAspect): bool
    {
        $aspectsToCheck = $specificAspect !== null ? [$specificAspect] : self::ASPECT_PIPELINE;
        $classAspects = AspectCollector::get('classes', []);
        $annotationAspects = AspectCollector::get('annotations', []);

        foreach ($targetClasses as $targetClass) {
            foreach ($aspectsToCheck as $aspectClass) {
                $classRules = is_array($classAspects) ? ($classAspects[$aspectClass] ?? []) : [];
                if (is_array($classRules)) {
                    foreach ($classRules as $rule) {
                        if (is_string($rule) && Aspect::isMatch($targetClass, $methodName, $rule)) {
                            return true;
                        }
                    }
                }
            }

            $classAnnotations = AnnotationCollector::get($targetClass . '._c', []);
            $methodAnnotations = AnnotationCollector::get($targetClass . '._m.' . $methodName, []);
            $annotations = array_unique(array_merge(
                is_array($classAnnotations) ? array_keys($classAnnotations) : [],
                is_array($methodAnnotations) ? array_keys($methodAnnotations) : [],
            ));

            if ($annotations === []) {
                continue;
            }

            foreach ($aspectsToCheck as $aspectClass) {
                $annotationRules = is_array($annotationAspects) ? ($annotationAspects[$aspectClass] ?? []) : [];
                if (! is_array($annotationRules)) {
                    continue;
                }

                foreach ($annotationRules as $rule) {
                    if (! is_string($rule)) {
                        continue;
                    }

                    foreach ($annotations as $annotation) {
                        $annotationName = (string) $annotation;
                        if (str_contains($rule, '*')) {
                            $preg = str_replace(['*', '\\'], ['.*', '\\\\'], $rule);
                            if (preg_match("/^{$preg}$/", $annotationName) === 1) {
                                return true;
                            }
                        } elseif ($rule === $annotationName) {
                            return true;
                        }
                    }
                }
            }
        }

        return false;
    }
}
