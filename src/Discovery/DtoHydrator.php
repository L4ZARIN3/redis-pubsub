<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Discovery;

use BackedEnum;
use DateTime;
use DateTimeImmutable;
use DateTimeInterface;
use HyperfRedisPubSub\Exception\InvalidHandlerException;
use HyperfRedisPubSub\Exception\SerializationException;
use PropertyHookType;
use ReflectionClass;
use ReflectionEnum;
use ReflectionIntersectionType;
use ReflectionNamedType;
use ReflectionParameter;
use ReflectionProperty;
use ReflectionType;
use ReflectionUnionType;
use stdClass;
use Throwable;
use UnitEnum;

use function array_key_exists;
use function enum_exists;
use function in_array;
use function is_a;
use function is_array;
use function is_bool;
use function is_float;
use function is_int;
use function is_object;
use function is_string;

class DtoHydrator
{
    /**
     * @var array<class-string, DtoMetadata>
     */
    private array $metadataCache = [];

    private stdClass $missingSentinel;

    public function __construct()
    {
        $this->missingSentinel = new stdClass();
    }

    /**
     * Compile DTO metadata once at boot time (uses Reflection only during compilation).
     *
     * @param class-string $dtoClass
     * @param array<class-string, true> $visiting
     */
    public function compile(string $dtoClass, array $visiting = []): DtoMetadata
    {
        if (isset($this->metadataCache[$dtoClass])) {
            return $this->metadataCache[$dtoClass];
        }

        if (! class_exists($dtoClass)) {
            throw new InvalidHandlerException(sprintf('DTO class "%s" does not exist.', $dtoClass));
        }

        $reflection = new ReflectionClass($dtoClass);
        if (! $reflection->isInstantiable() || $reflection->isEnum()) {
            throw new InvalidHandlerException(sprintf('DTO class "%s" is not instantiable.', $dtoClass));
        }

        $visiting[$dtoClass] = true;

        $constructor = $reflection->getConstructor();
        if ($constructor !== null && ! $constructor->isPublic()) {
            throw new InvalidHandlerException(sprintf('DTO class "%s" constructor must be public.', $dtoClass));
        }

        $constructorParams = [];
        $constructorParamNames = [];

        if ($constructor !== null) {
            foreach ($constructor->getParameters() as $param) {
                $constructorParamNames[$param->getName()] = true;
                $constructorParams[] = $this->compileParameter($dtoClass, $param, $visiting);
            }
        }

        $publicProperties = [];
        foreach ($reflection->getProperties(ReflectionProperty::IS_PUBLIC) as $property) {
            if (
                $property->isStatic()
                || $property->isReadOnly()
                || $property->isPrivateSet()
                || $property->isProtectedSet()
                || ($property->isVirtual() && ! $property->hasHook(PropertyHookType::Set))
            ) {
                continue;
            }
            if (isset($constructorParamNames[$property->getName()])) {
                continue;
            }
            $publicProperties[] = $this->compileProperty($dtoClass, $property, $visiting);
        }

        return $this->metadataCache[$dtoClass] = new DtoMetadata(
            className: $dtoClass,
            hasConstructor: $constructor !== null,
            constructorParams: $constructorParams,
            publicProperties: $publicProperties,
        );
    }

    /**
     * @param array<mixed> $payload
     * @param class-string $dtoClass
     */
    public function hydrateByClass(array $payload, string $dtoClass): object
    {
        $metadata = $this->metadataCache[$dtoClass] ?? $this->compile($dtoClass);

        return $this->hydrate($payload, $metadata);
    }

    /**
     * Hydrate DTO instance from array using pre-compiled metadata (zero runtime Reflection).
     *
     * @param array<mixed> $payload
     */
    public function hydrate(array $payload, DtoMetadata $metadata): object
    {
        $args = [];
        foreach ($metadata->constructorParams as $paramDef) {
            $raw = $this->extractValue($payload, $paramDef->lookupKeys);

            if ($raw === $this->missingSentinel) {
                if ($paramDef->hasDefault) {
                    $args[] = $paramDef->defaultValue;
                    continue;
                }
                if ($paramDef->allowsNull) {
                    $args[] = null;
                    continue;
                }

                throw new SerializationException(sprintf(
                    'Missing required DTO field "%s" for "%s".',
                    $paramDef->name,
                    $metadata->className
                ));
            }

            $args[] = $this->castValue($raw, $paramDef, $metadata->className);
        }

        $className = $metadata->className;
        $instance = $metadata->hasConstructor ? new $className(...$args) : new $className();

        foreach ($metadata->publicProperties as $propDef) {
            $raw = $this->extractValue($payload, $propDef->lookupKeys);

            if ($raw === $this->missingSentinel) {
                if ($propDef->isRequired) {
                    throw new SerializationException(sprintf(
                        'Missing required DTO property "%s" for "%s".',
                        $propDef->name,
                        $metadata->className
                    ));
                }
                continue;
            }

            $instance->{$propDef->name} = $this->castValue($raw, $propDef, $metadata->className);
        }

        return $instance;
    }

    /**
     * @param class-string $dtoClass
     * @param array<class-string, true> $visiting
     */
    private function compileParameter(string $dtoClass, ReflectionParameter $param, array $visiting): DtoPropertyDefinition
    {
        if ($param->isVariadic()) {
            throw new InvalidHandlerException(sprintf(
                'Variadic constructor parameter "$%s" is not supported on DTO "%s".',
                $param->getName(),
                $dtoClass
            ));
        }

        $typeInfo = $this->analyzeType($param->getType(), $visiting);
        $hasDefault = $param->isDefaultValueAvailable();
        $defaultValue = $hasDefault ? $param->getDefaultValue() : null;

        return new DtoPropertyDefinition(
            name: $param->getName(),
            lookupKeys: $this->buildLookupKeys($param->getName()),
            hasDefault: $hasDefault,
            defaultValue: $defaultValue,
            allowsNull: $typeInfo['allowsNull'],
            isRequired: ! $hasDefault && ! $typeInfo['allowsNull'],
            classType: $typeInfo['classType'],
            backedEnumClass: $typeInfo['backedEnumClass'],
            isDateTimeImmutable: $typeInfo['isDateTimeImmutable'],
            isDateTime: $typeInfo['isDateTime'],
            builtinTypes: $typeInfo['builtinTypes'],
            unitEnumClass: $typeInfo['unitEnumClass'],
            backedEnumBackingType: $typeInfo['backedEnumBackingType'],
            unitEnumCases: $typeInfo['unitEnumCases'],
        );
    }

    /**
     * @param class-string $dtoClass
     * @param array<class-string, true> $visiting
     */
    private function compileProperty(string $dtoClass, ReflectionProperty $property, array $visiting): DtoPropertyDefinition
    {
        $typeInfo = $this->analyzeType($property->getType(), $visiting);
        $hasDefault = $property->hasDefaultValue();
        $defaultValue = $hasDefault ? $property->getDefaultValue() : null;

        return new DtoPropertyDefinition(
            name: $property->getName(),
            lookupKeys: $this->buildLookupKeys($property->getName()),
            hasDefault: $hasDefault,
            defaultValue: $defaultValue,
            allowsNull: $typeInfo['allowsNull'],
            isRequired: ! $hasDefault && ! $typeInfo['allowsNull'],
            classType: $typeInfo['classType'],
            backedEnumClass: $typeInfo['backedEnumClass'],
            isDateTimeImmutable: $typeInfo['isDateTimeImmutable'],
            isDateTime: $typeInfo['isDateTime'],
            builtinTypes: $typeInfo['builtinTypes'],
            unitEnumClass: $typeInfo['unitEnumClass'],
            backedEnumBackingType: $typeInfo['backedEnumBackingType'],
            unitEnumCases: $typeInfo['unitEnumCases'],
        );
    }

    /**
     * @param array<class-string, true> $visiting
     * @return array{
     *     allowsNull: bool,
     *     classType: ?class-string,
     *     backedEnumClass: ?class-string<BackedEnum>,
     *     backedEnumBackingType: ?string,
     *     unitEnumClass: ?class-string<UnitEnum>,
     *     unitEnumCases: array<string, UnitEnum>,
     *     isDateTimeImmutable: bool,
     *     isDateTime: bool,
     *     builtinTypes: list<string>,
     * }
     */
    private function analyzeType(?ReflectionType $type, array $visiting): array
    {
        $result = [
            'allowsNull' => true,
            'classType' => null,
            'backedEnumClass' => null,
            'backedEnumBackingType' => null,
            'unitEnumClass' => null,
            'unitEnumCases' => [],
            'isDateTimeImmutable' => false,
            'isDateTime' => false,
            'builtinTypes' => [],
        ];

        if ($type === null) {
            return $result;
        }

        $result['allowsNull'] = $type->allowsNull();
        $namedTypes = [];

        if ($type instanceof ReflectionNamedType) {
            $namedTypes[] = $type;
        } elseif ($type instanceof ReflectionUnionType) {
            foreach ($type->getTypes() as $inner) {
                if ($inner instanceof ReflectionNamedType) {
                    $namedTypes[] = $inner;
                }
            }
        } elseif ($type instanceof ReflectionIntersectionType) {
            return $result;
        }

        foreach ($namedTypes as $namedType) {
            $typeName = $namedType->getName();
            if ($typeName === 'null') {
                continue;
            }

            if ($namedType->isBuiltin()) {
                $result['builtinTypes'][] = $typeName;
                continue;
            }

            if (enum_exists($typeName)) {
                if (is_a($typeName, BackedEnum::class, true)) {
                    $result['backedEnumClass'] = $typeName;
                    $backingType = (new ReflectionEnum($typeName))->getBackingType();
                    $result['backedEnumBackingType'] = $backingType instanceof ReflectionNamedType
                        ? $backingType->getName()
                        : null;
                } elseif (is_a($typeName, UnitEnum::class, true)) {
                    $result['unitEnumClass'] = $typeName;
                    $cases = [];
                    foreach ($typeName::cases() as $case) {
                        $cases[$case->name] = $case;
                    }
                    $result['unitEnumCases'] = $cases;
                }
                continue;
            }

            if ($typeName === DateTimeImmutable::class || $typeName === DateTimeInterface::class) {
                $result['isDateTimeImmutable'] = true;
                continue;
            }

            if ($typeName === DateTime::class) {
                $result['isDateTime'] = true;
                continue;
            }

            if (class_exists($typeName)) {
                $nestedReflection = new ReflectionClass($typeName);
                if (! $nestedReflection->isInstantiable()) {
                    continue;
                }

                $result['classType'] = $typeName;
                if (! isset($visiting[$typeName]) && ! isset($this->metadataCache[$typeName])) {
                    $this->compile($typeName, $visiting);
                }
            }
        }

        return $result;
    }

    /**
     * @param array<mixed> $payload
     * @param list<string> $keys
     */
    private function extractValue(array $payload, array $keys): mixed
    {
        foreach ($keys as $key) {
            if (array_key_exists($key, $payload)) {
                return $payload[$key];
            }
        }

        return $this->missingSentinel;
    }

    /**
     * @param class-string $dtoClass
     */
    private function castValue(mixed $value, DtoPropertyDefinition $propDef, string $dtoClass): mixed
    {
        if ($value === null) {
            if ($propDef->allowsNull) {
                return null;
            }

            throw new SerializationException(sprintf(
                'DTO field "%s" on "%s" does not accept null.',
                $propDef->name,
                $dtoClass
            ));
        }

        if ($propDef->backedEnumClass !== null) {
            $enumClass = $propDef->backedEnumClass;
            if ($value instanceof $enumClass) {
                return $value;
            }
            $matchesBackingType = match ($propDef->backedEnumBackingType) {
                'int' => is_int($value),
                'string' => is_string($value),
                default => is_int($value) || is_string($value),
            };
            if ($matchesBackingType) {
                /** @var int|string $value */
                $resolved = $enumClass::tryFrom($value);
                if ($resolved !== null) {
                    return $resolved;
                }
            }
            if (
                $propDef->unitEnumClass === null
                && ! $propDef->isDateTimeImmutable
                && ! $propDef->isDateTime
                && $propDef->classType === null
                && empty($propDef->builtinTypes)
            ) {
                if (! is_int($value) && ! is_string($value)) {
                    throw new SerializationException(sprintf(
                        'Invalid enum value type for "%s" on "%s".',
                        $propDef->name,
                        $dtoClass
                    ));
                }

                throw new SerializationException(sprintf(
                    'Invalid enum value "%s" for "%s" (%s) on "%s".',
                    (string) $value,
                    $propDef->name,
                    $enumClass,
                    $dtoClass
                ));
            }
        }

        if ($propDef->unitEnumClass !== null) {
            $enumClass = $propDef->unitEnumClass;
            if ($value instanceof $enumClass) {
                return $value;
            }
            $unitEnumCases = $propDef->unitEnumCases;
            if ($unitEnumCases === []) {
                foreach ($enumClass::cases() as $case) {
                    $unitEnumCases[$case->name] = $case;
                }
            }
            if (is_string($value) && isset($unitEnumCases[$value])) {
                return $unitEnumCases[$value];
            }
            if (
                empty($propDef->builtinTypes)
                && $propDef->classType === null
                && ! $propDef->isDateTimeImmutable
                && ! $propDef->isDateTime
            ) {
                throw new SerializationException(sprintf(
                    'Invalid unit enum value for "%s" (%s) on "%s".',
                    $propDef->name,
                    $enumClass,
                    $dtoClass
                ));
            }
        }

        $allowsStringFallback = in_array('string', $propDef->builtinTypes, true)
            || in_array('mixed', $propDef->builtinTypes, true);

        if ($propDef->isDateTimeImmutable) {
            if ($value instanceof DateTimeImmutable) {
                return $value;
            }
            if ($value instanceof DateTimeInterface) {
                return DateTimeImmutable::createFromInterface($value);
            }
            if (is_string($value)) {
                try {
                    return new DateTimeImmutable($value);
                } catch (Throwable $e) {
                    if (! $allowsStringFallback) {
                        throw new SerializationException(sprintf(
                            'Invalid DateTimeImmutable string "%s" for "%s" on "%s".',
                            $value,
                            $propDef->name,
                            $dtoClass
                        ), 0, $e);
                    }
                }
            } elseif (empty($propDef->builtinTypes) && $propDef->classType === null && ! $propDef->isDateTime) {
                throw new SerializationException(sprintf(
                    'DTO field "%s" on "%s" expects DateTimeImmutable string, got %s.',
                    $propDef->name,
                    $dtoClass,
                    get_debug_type($value)
                ));
            }
        }

        if ($propDef->isDateTime) {
            if ($value instanceof DateTime) {
                return $value;
            }
            if ($value instanceof DateTimeInterface) {
                return DateTime::createFromInterface($value);
            }
            if (is_string($value)) {
                try {
                    return new DateTime($value);
                } catch (Throwable $e) {
                    if (! $allowsStringFallback) {
                        throw new SerializationException(sprintf(
                            'Invalid DateTime string "%s" for "%s" on "%s".',
                            $value,
                            $propDef->name,
                            $dtoClass
                        ), 0, $e);
                    }
                }
            } elseif (empty($propDef->builtinTypes) && $propDef->classType === null) {
                throw new SerializationException(sprintf(
                    'DTO field "%s" on "%s" expects DateTime string, got %s.',
                    $propDef->name,
                    $dtoClass,
                    get_debug_type($value)
                ));
            }
        }

        if ($propDef->classType !== null) {
            $nestedClass = $propDef->classType;
            if (is_object($value) && $value instanceof $nestedClass) {
                return $value;
            }
            if (is_array($value)) {
                return $this->hydrateByClass($value, $nestedClass);
            }
            if (empty($propDef->builtinTypes)) {
                throw new SerializationException(sprintf(
                    'DTO field "%s" on "%s" expects %s or array.',
                    $propDef->name,
                    $dtoClass,
                    $nestedClass
                ));
            }
        }

        if (! empty($propDef->builtinTypes)) {
            return $this->coerceBuiltin($value, $propDef, $dtoClass);
        }

        return $value;
    }

    /**
     * @param class-string $dtoClass
     */
    private function coerceBuiltin(mixed $value, DtoPropertyDefinition $propDef, string $dtoClass): mixed
    {
        $types = $propDef->builtinTypes;

        if (in_array('mixed', $types, true)) {
            return $value;
        }

        if (is_int($value) && in_array('int', $types, true)) {
            return $value;
        }
        if (is_float($value) && in_array('float', $types, true)) {
            return $value;
        }
        if (is_int($value) && in_array('float', $types, true)) {
            return (float) $value;
        }
        if (is_string($value) && in_array('string', $types, true)) {
            return $value;
        }
        if (is_bool($value) && in_array('bool', $types, true)) {
            return $value;
        }
        if (is_array($value) && in_array('array', $types, true)) {
            return $value;
        }
        if (is_object($value) && in_array('object', $types, true)) {
            return $value;
        }
        if (is_array($value) && in_array('object', $types, true)) {
            return (object) $value;
        }

        throw new SerializationException(sprintf(
            'Type mismatch for DTO field "%s" on "%s": expected %s, got %s.',
            $propDef->name,
            $dtoClass,
            implode('|', $types),
            get_debug_type($value)
        ));
    }

    /**
     * @return list<string>
     */
    private function buildLookupKeys(string $name): array
    {
        $snake = strtolower((string) preg_replace('/(?<!^)[A-Z]/', '_$0', $name));
        $camel = lcfirst(str_replace(' ', '', ucwords(str_replace('_', ' ', $name))));

        return array_values(array_unique([$name, $snake, $camel]));
    }
}
