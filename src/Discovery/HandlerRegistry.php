<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Discovery;

use Hyperf\Contract\ConfigInterface;
use Hyperf\Di\Annotation\AnnotationCollector;
use Hyperf\Di\Annotation\MultipleAnnotationInterface;
use HyperfRedisPubSub\Attribute\OnRedisDisconnect;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\OnRedisPattern;
use HyperfRedisPubSub\Attribute\OnRedisReconnect;
use HyperfRedisPubSub\Attribute\RedisSubscriber;
use HyperfRedisPubSub\Exception\InvalidHandlerException;
use ReflectionClass;
use ReflectionMethod;
use ReflectionNamedType;
use ReflectionParameter;
use ReflectionType;
use ReflectionUnionType;
use Throwable;

use function in_array;
use function is_a;
use function is_array;
use function is_string;

class HandlerRegistry
{
    private readonly DtoHydrator $hydrator;

    /**
     * @var array<string, array<string, list<HandlerDefinition>>> [connection][channel] => handlers
     */
    private array $messageHandlers = [];

    /**
     * @var array<string, array<string, list<HandlerDefinition>>> [connection][pattern] => handlers
     */
    private array $patternHandlers = [];

    /**
     * @var list<HandlerDefinition>
     */
    private array $reconnectHandlers = [];

    /**
     * @var list<HandlerDefinition>
     */
    private array $disconnectHandlers = [];

    /**
     * @var list<HandlerDefinition>
     */
    private array $allHandlers = [];

    /**
     * @var array<string, list<HandlerDefinition>> [class::method] => handlers
     */
    private array $byClassMethod = [];

    public function __construct(
        private readonly ConfigInterface $config,
        ?DtoHydrator $hydrator = null,
        bool $autoDiscover = true,
    ) {
        $this->hydrator = $hydrator ?? new DtoHydrator();

        if ($autoDiscover) {
            $this->discover();
        }
    }

    public function discover(): void
    {
        $this->clear();

        $container = AnnotationCollector::getContainer();
        foreach ($container as $className => $metadata) {
            if (! is_string($className) || ! is_array($metadata)) {
                continue;
            }

            $classAnnotations = $metadata['_c'] ?? [];
            $methodAnnotations = $metadata['_m'] ?? [];

            $classAttr = $classAnnotations[RedisSubscriber::class] ?? null;
            if (! $classAttr instanceof RedisSubscriber) {
                $classAttr = null;
            }

            if ($classAttr === null && empty($methodAnnotations)) {
                continue;
            }

            $extractedMethods = [];
            foreach ($methodAnnotations as $methodName => $annotations) {
                if (! is_string($methodName) || ! is_array($annotations)) {
                    continue;
                }

                $list = [];
                foreach ([OnRedisMessage::class, OnRedisPattern::class, OnRedisReconnect::class, OnRedisDisconnect::class] as $attrClass) {
                    if (! isset($annotations[$attrClass])) {
                        continue;
                    }

                    $entry = $annotations[$attrClass];
                    if ($entry instanceof MultipleAnnotationInterface) {
                        foreach ($entry->toAnnotations() as $item) {
                            $list[] = $item;
                        }
                    } elseif ($entry instanceof $attrClass) {
                        $list[] = $entry;
                    }
                }

                if ($list !== []) {
                    $extractedMethods[$methodName] = $list;
                }
            }

            if (($classAttr !== null || $extractedMethods !== []) && class_exists($className)) {
                $this->registerClass($className, $classAttr, $extractedMethods);
            }
        }
    }

    /**
     * Register a subscriber class directly (also supports reading native PHP attributes if $methodAttributes is omitted).
     *
     * @param class-string $className
     * @param array<string, list<object>> $methodAttributes
     */
    public function registerClass(string $className, ?RedisSubscriber $classAttr = null, array $methodAttributes = []): void
    {
        if (! class_exists($className)) {
            throw new InvalidHandlerException(sprintf('Subscriber class "%s" does not exist.', $className));
        }

        $reflectionClass = new ReflectionClass($className);
        if ($reflectionClass->isAbstract()) {
            return;
        }

        if ($classAttr === null) {
            $attrs = $reflectionClass->getAttributes(RedisSubscriber::class);
            if ($attrs !== []) {
                $classAttr = $attrs[0]->newInstance();
            }
        }

        if ($methodAttributes === []) {
            $methodAttributes = $this->extractNativeMethodAttributes($reflectionClass);
        }

        if ($methodAttributes === []) {
            return;
        }

        $group = $classAttr?->group;
        $groupEnabled = $this->isGroupEnabled($group);
        $defaultConnection = (string) $this->config->get('redis_pubsub.default', 'default');

        foreach ($methodAttributes as $methodName => $attributes) {
            if (! $reflectionClass->hasMethod($methodName)) {
                throw new InvalidHandlerException(sprintf('Handler method "%s::%s" does not exist.', $className, $methodName));
            }

            $reflectionMethod = $reflectionClass->getMethod($methodName);
            $index = 0;

            foreach ($attributes as $attribute) {
                $definition = match (true) {
                    $attribute instanceof OnRedisMessage => $this->buildMessageOrPatternDefinition(
                        type: HandlerType::Message,
                        className: $className,
                        method: $reflectionMethod,
                        classAttr: $classAttr,
                        methodAttr: $attribute,
                        rawTarget: $attribute->channel,
                        defaultConnection: $defaultConnection,
                        index: $index++,
                    ),
                    $attribute instanceof OnRedisPattern => $this->buildMessageOrPatternDefinition(
                        type: HandlerType::Pattern,
                        className: $className,
                        method: $reflectionMethod,
                        classAttr: $classAttr,
                        methodAttr: $attribute,
                        rawTarget: $attribute->pattern,
                        defaultConnection: $defaultConnection,
                        index: $index++,
                    ),
                    $attribute instanceof OnRedisReconnect => $this->buildReconnectDefinition(
                        className: $className,
                        method: $reflectionMethod,
                        classAttr: $classAttr,
                        methodAttr: $attribute,
                        index: $index++,
                    ),
                    $attribute instanceof OnRedisDisconnect => $this->buildDisconnectDefinition(
                        className: $className,
                        method: $reflectionMethod,
                        classAttr: $classAttr,
                        methodAttr: $attribute,
                        index: $index++,
                    ),
                    default => null,
                };

                if ($definition === null || ! $groupEnabled) {
                    continue;
                }

                $this->storeDefinition($definition);
            }
        }
    }

    public function clear(): void
    {
        $this->messageHandlers = [];
        $this->patternHandlers = [];
        $this->reconnectHandlers = [];
        $this->disconnectHandlers = [];
        $this->allHandlers = [];
        $this->byClassMethod = [];
    }

    public function hasMessageHandlers(): bool
    {
        return $this->messageHandlers !== [] || $this->patternHandlers !== [];
    }

    public function isEmpty(): bool
    {
        return $this->allHandlers === [];
    }

    /**
     * @return list<string>
     */
    public function getConnections(): array
    {
        return array_values(array_unique(array_merge(
            array_keys($this->messageHandlers),
            array_keys($this->patternHandlers),
        )));
    }

    /**
     * @return list<string>
     */
    public function getChannels(string $connection): array
    {
        return array_keys($this->messageHandlers[$connection] ?? []);
    }

    /**
     * @return list<string>
     */
    public function getPatterns(string $connection): array
    {
        return array_keys($this->patternHandlers[$connection] ?? []);
    }

    /**
     * @return list<HandlerDefinition>
     */
    public function getMessageHandlers(string $connection, string $channel): array
    {
        return $this->messageHandlers[$connection][$channel] ?? [];
    }

    /**
     * @return list<HandlerDefinition>
     */
    public function getPatternHandlers(string $connection, string $pattern): array
    {
        return $this->patternHandlers[$connection][$pattern] ?? [];
    }

    /**
     * @return list<HandlerDefinition>
     */
    public function getReconnectHandlers(string $connection): array
    {
        $matched = [];
        foreach ($this->reconnectHandlers as $handler) {
            if ($handler->connection === null || $handler->connection === $connection) {
                $matched[] = $handler;
            }
        }

        return $matched;
    }

    /**
     * @return list<HandlerDefinition>
     */
    public function getDisconnectHandlers(string $connection): array
    {
        $matched = [];
        foreach ($this->disconnectHandlers as $handler) {
            if ($handler->connection === null || $handler->connection === $connection) {
                $matched[] = $handler;
            }
        }

        return $matched;
    }

    /**
     * @return list<HandlerDefinition>
     */
    public function getAllHandlers(): array
    {
        return $this->allHandlers;
    }

    public function findHandler(string $className, string $methodName, ?string $target = null): ?HandlerDefinition
    {
        $candidates = $this->byClassMethod[$className . '::' . $methodName] ?? [];
        if ($candidates === []) {
            return null;
        }

        if ($target === null) {
            return $candidates[0];
        }

        foreach ($candidates as $candidate) {
            if ($candidate->target === $target || $candidate->rawTarget === $target) {
                return $candidate;
            }
        }

        return $candidates[0];
    }

    private function storeDefinition(HandlerDefinition $definition): void
    {
        $this->allHandlers[] = $definition;
        $this->byClassMethod[$definition->className . '::' . $definition->methodName][] = $definition;

        match ($definition->type) {
            HandlerType::Message => $this->messageHandlers[(string) $definition->connection][$definition->target][] = $definition,
            HandlerType::Pattern => $this->patternHandlers[(string) $definition->connection][$definition->target][] = $definition,
            HandlerType::Reconnect => $this->reconnectHandlers[] = $definition,
            HandlerType::Disconnect => $this->disconnectHandlers[] = $definition,
        };
    }

    /**
     * @param class-string $className
     */
    private function buildMessageOrPatternDefinition(
        HandlerType $type,
        string $className,
        ReflectionMethod $method,
        ?RedisSubscriber $classAttr,
        OnRedisMessage|OnRedisPattern $methodAttr,
        string $rawTarget,
        string $defaultConnection,
        int $index,
    ): HandlerDefinition {
        $this->assertValidHandlerMethod($className, $method);

        if ($rawTarget === '') {
            throw new InvalidHandlerException(sprintf(
                'Handler "%s::%s" must specify a non-empty %s.',
                $className,
                $method->getName(),
                $type === HandlerType::Message ? 'channel' : 'pattern'
            ));
        }

        $prefix = ($methodAttr->usePrefix && $classAttr !== null) ? $classAttr->prefix : '';
        $resolvedTarget = $prefix . $rawTarget;

        $connection = $methodAttr->connection ?? ($classAttr !== null ? $classAttr->connection : $defaultConnection);
        $retry = $methodAttr->retry ?? ($classAttr !== null ? $classAttr->retry : 0);
        $retryDelayMs = $methodAttr->retryDelayMs ?? ($classAttr !== null ? $classAttr->retryDelayMs : 100);
        $backoffMultiplier = $methodAttr->backoffMultiplier ?? ($classAttr !== null ? $classAttr->backoffMultiplier : 1.0);
        $timeout = $methodAttr->timeout ?? $classAttr?->timeout;
        $deadLetterChannel = $methodAttr->deadLetterChannel ?? $classAttr?->deadLetterChannel;
        $log = $methodAttr->log ?? ($classAttr !== null && $classAttr->log);
        $concurrent = $methodAttr->concurrent ?? ($classAttr !== null ? $classAttr->concurrent : true);
        $group = $classAttr?->group;

        if ($retry < 0) {
            throw new InvalidHandlerException(sprintf('Handler "%s::%s" retry must be >= 0.', $className, $method->getName()));
        }
        if ($retryDelayMs < 0) {
            throw new InvalidHandlerException(sprintf('Handler "%s::%s" retryDelayMs must be >= 0.', $className, $method->getName()));
        }
        if ($backoffMultiplier <= 0.0) {
            throw new InvalidHandlerException(sprintf('Handler "%s::%s" backoffMultiplier must be > 0.', $className, $method->getName()));
        }
        if ($timeout !== null && $timeout <= 0.0) {
            throw new InvalidHandlerException(sprintf('Handler "%s::%s" timeout must be > 0.', $className, $method->getName()));
        }
        if ($methodAttr->maxConcurrency !== null && $methodAttr->maxConcurrency < 1) {
            throw new InvalidHandlerException(sprintf('Handler "%s::%s" maxConcurrency must be >= 1.', $className, $method->getName()));
        }
        if ($methodAttr->idempotent && $methodAttr->idempotencyTtl < 1) {
            throw new InvalidHandlerException(sprintf('Handler "%s::%s" idempotencyTtl must be >= 1.', $className, $method->getName()));
        }
        foreach ($methodAttr->ignoreExceptions as $ignoredClass) {
            if (
                ! is_string($ignoredClass)
                || (! class_exists($ignoredClass) && ! interface_exists($ignoredClass))
                || ! is_a($ignoredClass, Throwable::class, true)
            ) {
                throw new InvalidHandlerException(sprintf(
                    'Handler "%s::%s" ignoreExceptions entry "%s" must be a Throwable class or interface.',
                    $className,
                    $method->getName(),
                    (string) $ignoredClass
                ));
            }
        }

        $maxParams = $type === HandlerType::Message ? 3 : 4;
        $params = $method->getParameters();
        if (count($params) > $maxParams) {
            throw new InvalidHandlerException(sprintf(
                'Handler "%s::%s" accepts at most %d parameters, %d declared.',
                $className,
                $method->getName(),
                $maxParams,
                count($params)
            ));
        }

        $parameterNames = [];
        foreach ($params as $pos => $param) {
            $parameterNames[] = $param->getName();
            if ($pos > 0) {
                $this->assertAcceptsString($className, $method->getName(), $param);
            }
        }

        [$dtoClass, $firstParamRequiresDtoClass] = $this->resolveDtoConfiguration(
            $className,
            $method->getName(),
            $params[0] ?? null,
            $methodAttr->dto
        );

        $dtoMetadata = $dtoClass !== null ? $this->hydrator->compile($dtoClass) : null;

        return new HandlerDefinition(
            id: sprintf('%s::%s#%s:%d', $className, $method->getName(), $type->value, $index),
            type: $type,
            className: $className,
            methodName: $method->getName(),
            connection: $connection,
            target: $resolvedTarget,
            rawTarget: $rawTarget,
            group: $group,
            concurrent: $concurrent,
            retry: $retry,
            retryDelayMs: $retryDelayMs,
            backoffMultiplier: $backoffMultiplier,
            timeout: $timeout,
            maxConcurrency: $methodAttr->maxConcurrency,
            idempotent: $methodAttr->idempotent,
            idempotencyKey: $methodAttr->idempotencyKey,
            idempotencyTtl: $methodAttr->idempotencyTtl,
            deadLetterChannel: $deadLetterChannel,
            ignoreExceptions: $methodAttr->ignoreExceptions,
            log: $log,
            filter: $methodAttr->filter,
            dtoClass: $dtoClass,
            dtoMetadata: $dtoMetadata,
            parameterNames: $parameterNames,
            parameterCount: count($params),
            firstParamRequiresDtoClass: $firstParamRequiresDtoClass,
            expectsPayload: count($params) >= 1,
        );
    }

    /**
     * @param class-string $className
     */
    private function buildReconnectDefinition(
        string $className,
        ReflectionMethod $method,
        ?RedisSubscriber $classAttr,
        OnRedisReconnect $methodAttr,
        int $index,
    ): HandlerDefinition {
        $this->assertValidHandlerMethod($className, $method);

        $params = $method->getParameters();
        if (count($params) > 1) {
            throw new InvalidHandlerException(sprintf(
                'Reconnect handler "%s::%s" accepts at most 1 parameter.',
                $className,
                $method->getName()
            ));
        }

        $parameterNames = [];
        if (isset($params[0])) {
            $this->assertAcceptsString($className, $method->getName(), $params[0]);
            $parameterNames[] = $params[0]->getName();
        }

        if ($methodAttr->delayMs < 0) {
            throw new InvalidHandlerException(sprintf(
                'Reconnect handler "%s::%s" delayMs must be >= 0.',
                $className,
                $method->getName()
            ));
        }

        $connection = $methodAttr->connection ?? $classAttr?->connection;

        return new HandlerDefinition(
            id: sprintf('%s::%s#reconnect:%d', $className, $method->getName(), $index),
            type: HandlerType::Reconnect,
            className: $className,
            methodName: $method->getName(),
            connection: $connection,
            group: $classAttr?->group,
            log: $classAttr !== null && $classAttr->log,
            parameterNames: $parameterNames,
            parameterCount: count($params),
            delayMs: $methodAttr->delayMs,
        );
    }

    /**
     * @param class-string $className
     */
    private function buildDisconnectDefinition(
        string $className,
        ReflectionMethod $method,
        ?RedisSubscriber $classAttr,
        OnRedisDisconnect $methodAttr,
        int $index,
    ): HandlerDefinition {
        $this->assertValidHandlerMethod($className, $method);

        $params = $method->getParameters();
        if (count($params) > 1) {
            throw new InvalidHandlerException(sprintf(
                'Disconnect handler "%s::%s" accepts at most 1 parameter.',
                $className,
                $method->getName()
            ));
        }

        $parameterNames = [];
        if (isset($params[0])) {
            $this->assertAcceptsString($className, $method->getName(), $params[0]);
            $parameterNames[] = $params[0]->getName();
        }

        $connection = $methodAttr->connection ?? $classAttr?->connection;

        return new HandlerDefinition(
            id: sprintf('%s::%s#disconnect:%d', $className, $method->getName(), $index),
            type: HandlerType::Disconnect,
            className: $className,
            methodName: $method->getName(),
            connection: $connection,
            group: $classAttr?->group,
            log: $classAttr !== null && $classAttr->log,
            parameterNames: $parameterNames,
            parameterCount: count($params),
        );
    }

    private function assertValidHandlerMethod(string $className, ReflectionMethod $method): void
    {
        if (! $method->isPublic() || $method->isStatic() || $method->isAbstract()) {
            throw new InvalidHandlerException(sprintf(
                'Handler "%s::%s" must be a public non-static concrete method.',
                $className,
                $method->getName()
            ));
        }
    }

    private function assertAcceptsString(string $className, string $methodName, ReflectionParameter $param): void
    {
        $type = $param->getType();
        if ($type === null) {
            return;
        }

        if ($this->typeAccepts($type, 'string')) {
            return;
        }

        throw new InvalidHandlerException(sprintf(
            'Parameter "$%s" on "%s::%s" must accept string.',
            $param->getName(),
            $className,
            $methodName
        ));
    }

    /**
     * @param ?class-string $explicitDto
     * @return array{0: ?class-string, 1: bool} [resolvedDtoClass, firstParamRequiresDtoClass]
     */
    private function resolveDtoConfiguration(
        string $className,
        string $methodName,
        ?ReflectionParameter $firstParam,
        ?string $explicitDto,
    ): array {
        if ($explicitDto !== null && ! class_exists($explicitDto)) {
            throw new InvalidHandlerException(sprintf(
                'Explicit DTO class "%s" on "%s::%s" does not exist.',
                $explicitDto,
                $className,
                $methodName
            ));
        }

        if ($firstParam === null) {
            return [$explicitDto, false];
        }

        $type = $firstParam->getType();
        if ($type === null) {
            return [$explicitDto, false];
        }

        if ($type instanceof ReflectionNamedType) {
            if ($type->isBuiltin()) {
                $typeName = $type->getName();
                if ($typeName === 'mixed') {
                    return [$explicitDto, false];
                }
                if ($typeName === 'object') {
                    if ($explicitDto === null) {
                        throw new InvalidHandlerException(sprintf(
                            'Handler "%s::%s" parameter "$%s" is typed as object without an explicit dto class.',
                            $className,
                            $methodName,
                            $firstParam->getName()
                        ));
                    }

                    return [$explicitDto, true];
                }
                if ($typeName === 'array') {
                    if ($explicitDto !== null) {
                        throw new InvalidHandlerException(sprintf(
                            'Handler "%s::%s" declares explicit DTO "%s" but parameter "$%s" is typed as array.',
                            $className,
                            $methodName,
                            $explicitDto,
                            $firstParam->getName()
                        ));
                    }

                    return [null, false];
                }

                throw new InvalidHandlerException(sprintf(
                    'First parameter "$%s" on "%s::%s" must accept array, mixed, object or a DTO class, "%s" given.',
                    $firstParam->getName(),
                    $className,
                    $methodName,
                    $typeName
                ));
            }

            /** @var class-string $paramClass */
            $paramClass = $type->getName();
            if ($explicitDto !== null) {
                if (! is_a($explicitDto, $paramClass, true)) {
                    throw new InvalidHandlerException(sprintf(
                        'Explicit DTO "%s" is not compatible with parameter type "%s" on "%s::%s".',
                        $explicitDto,
                        $paramClass,
                        $className,
                        $methodName
                    ));
                }

                return [$explicitDto, true];
            }

            return [$paramClass, true];
        }

        if ($type instanceof ReflectionUnionType) {
            $acceptsArray = $this->typeAccepts($type, 'array');
            if ($explicitDto !== null) {
                if (! $this->typeAcceptsClass($type, $explicitDto)) {
                    throw new InvalidHandlerException(sprintf(
                        'Explicit DTO "%s" is not compatible with union type on "%s::%s".',
                        $explicitDto,
                        $className,
                        $methodName
                    ));
                }

                return [$explicitDto, ! $acceptsArray];
            }

            $classCandidate = $this->findFirstClassInUnion($type);
            if ($classCandidate !== null && ! $acceptsArray) {
                return [$classCandidate, true];
            }

            if ($acceptsArray) {
                return [null, false];
            }
        }

        throw new InvalidHandlerException(sprintf(
            'Unsupported parameter type for "$%s" on "%s::%s".',
            $firstParam->getName(),
            $className,
            $methodName
        ));
    }

    private function typeAccepts(ReflectionType $type, string $builtin): bool
    {
        if ($type instanceof ReflectionNamedType) {
            return $type->getName() === $builtin || $type->getName() === 'mixed';
        }
        if ($type instanceof ReflectionUnionType) {
            foreach ($type->getTypes() as $inner) {
                if ($this->typeAccepts($inner, $builtin)) {
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * @param class-string $className
     */
    private function typeAcceptsClass(ReflectionUnionType $type, string $className): bool
    {
        foreach ($type->getTypes() as $inner) {
            if ($inner instanceof ReflectionNamedType) {
                if ($inner->getName() === 'mixed' || $inner->getName() === 'object') {
                    return true;
                }
                if (! $inner->isBuiltin() && is_a($className, $inner->getName(), true)) {
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * @return ?class-string
     */
    private function findFirstClassInUnion(ReflectionUnionType $type): ?string
    {
        foreach ($type->getTypes() as $inner) {
            if ($inner instanceof ReflectionNamedType && ! $inner->isBuiltin()) {
                /** @var class-string $name */
                $name = $inner->getName();

                return $name;
            }
        }

        return null;
    }

    /**
     * @param ReflectionClass<object> $reflectionClass
     * @return array<string, list<object>>
     */
    private function extractNativeMethodAttributes(ReflectionClass $reflectionClass): array
    {
        $attributeClasses = [
            OnRedisMessage::class,
            OnRedisPattern::class,
            OnRedisReconnect::class,
            OnRedisDisconnect::class,
        ];

        $methods = [];
        foreach ($reflectionClass->getMethods() as $method) {
            $collected = [];
            foreach ($method->getAttributes() as $attr) {
                if (in_array($attr->getName(), $attributeClasses, true)) {
                    $collected[] = $attr->newInstance();
                }
            }

            if ($collected !== []) {
                $methods[$method->getName()] = $collected;
            }
        }

        return $methods;
    }

    private function isGroupEnabled(?string $group): bool
    {
        $enabledGroups = $this->config->get('redis_pubsub.consumer.enabled_groups', ['*']);
        if (! is_array($enabledGroups)) {
            return true;
        }

        if (in_array('*', $enabledGroups, true)) {
            return true;
        }

        if ($group === null) {
            return false;
        }

        return in_array($group, $enabledGroups, true);
    }
}
