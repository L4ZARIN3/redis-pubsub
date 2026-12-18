<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Unit;

use Hyperf\Di\Annotation\AspectCollector;
use Hyperf\Di\Container;
use Hyperf\Di\Definition\DefinitionSource;
use HyperfRedisPubSub\Discovery\DtoHydrator;
use HyperfRedisPubSub\Dispatcher\MessageDispatcher;
use HyperfRedisPubSub\Serializer\JsonSerializer;
use PHPUnit\Framework\TestCase;
use ReflectionMethod;
use ReflectionProperty;

class CountingMessageDispatcher extends MessageDispatcher
{
    public int $computeCalls = 0;

    protected function computeActivePackageAspect(array $targetClasses, string $methodName, ?string $specificAspect): bool
    {
        ++$this->computeCalls;

        return parent::computeActivePackageAspect($targetClasses, $methodName, $specificAspect);
    }
}

class AspectResolutionCacheTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();
        AspectCollector::clear();
    }

    protected function tearDown(): void
    {
        AspectCollector::clear();
        parent::tearDown();
    }

    public function testHasActivePackageAspectIsMemoizedPerClassMethod(): void
    {
        $dispatcher = new CountingMessageDispatcher(
            new Container(new DefinitionSource([])),
            new JsonSerializer(),
            new DtoHydrator(),
        );

        $ref = new ReflectionMethod($dispatcher, 'hasActivePackageAspect');
        $ref->setAccessible(true);
        $targets = ['App\\Subscriber\\ExampleSubscriber'];

        $first = $ref->invoke($dispatcher, $targets, 'onMessage', null);
        $second = $ref->invoke($dispatcher, $targets, 'onMessage', null);

        self::assertSame($first, $second);
        self::assertSame(1, $dispatcher->computeCalls, 'Repeated resolution for the same class::method must be computed once.');

        $prop = new ReflectionProperty(MessageDispatcher::class, 'activeAspectCache');
        $prop->setAccessible(true);
        self::assertCount(1, $prop->getValue($dispatcher));

        $ref->invoke($dispatcher, $targets, 'otherMethod', null);
        self::assertSame(2, $dispatcher->computeCalls, 'A different method must produce a separate cache entry.');
        self::assertCount(2, $prop->getValue($dispatcher));
    }
}
