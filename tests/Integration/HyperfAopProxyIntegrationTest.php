<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Integration;

use Hyperf\Config\Config;
use Hyperf\Context\ApplicationContext;
use Hyperf\Contract\ConfigInterface;
use Hyperf\Coordinator\Constants;
use Hyperf\Coordinator\CoordinatorManager;
use Hyperf\Di\Annotation\AnnotationCollector;
use Hyperf\Di\Annotation\AnnotationReader;
use Hyperf\Di\Annotation\AspectCollector;
use Hyperf\Di\Annotation\Scanner;
use Hyperf\Di\Annotation\ScanConfig;
use Hyperf\Di\Aop\Aspect;
use Hyperf\Di\Aop\Ast;
use Hyperf\Di\Aop\AstVisitorRegistry;
use Hyperf\Di\Aop\PropertyHandlerVisitor;
use Hyperf\Di\Aop\ProxyCallVisitor;
use Hyperf\Di\Aop\ProxyTrait;
use Hyperf\Di\Container;
use Hyperf\Di\Definition\DefinitionSource;
use Hyperf\Di\ScanHandler\NullScanHandler;
use Hyperf\Redis\RedisFactory;
use Hyperf\Testing\Concerns\RunTestsInCoroutine;
use HyperfRedisPubSub\Aspect\ConcurrencyAndTimeoutAspect;
use HyperfRedisPubSub\Aspect\IdempotencyAspect;
use HyperfRedisPubSub\Aspect\ObservabilityAspect;
use HyperfRedisPubSub\Aspect\PayloadAndFilterAspect;
use HyperfRedisPubSub\Aspect\RetryAndDeadLetterAspect;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\OnRedisPattern;
use HyperfRedisPubSub\ConfigProvider;
use HyperfRedisPubSub\Contract\MessageDispatcherInterface;
use HyperfRedisPubSub\Discovery\HandlerRegistry;
use HyperfRedisPubSub\Exception\SerializationException;
use HyperfRedisPubSub\Subscriber\PubSubMessage;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisFactory;
use HyperfRedisPubSub\Tests\Fixtures\InMemoryRedisProxy;
use HyperfRedisPubSub\Tests\Fixtures\OrderCreatedEvent;
use HyperfRedisPubSub\Tests\Fixtures\SpyLogger;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\ChildOverridingProxiedOrderSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\ChildProxiedOrderSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\CustomMarkerAspect;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\IndirectProxyTrait;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\NonPackageProxiedSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\ProxiedOrderSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\RealAstProxiedTrait;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\RealAstTraitComposedSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\StrippedObservabilityProxiedSubscriber;
use HyperfRedisPubSub\Tests\Fixtures\Subscribers\TraitComposedProxiedSubscriber;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use ReflectionClass;
use RuntimeException;

class HyperfAopProxyIntegrationTest extends TestCase
{
    use RunTestsInCoroutine;

    protected function setUp(): void
    {
        parent::setUp();
        CoordinatorManager::clear(Constants::WORKER_EXIT);
        AnnotationCollector::clear();
        AspectCollector::clear();
    }

    protected function tearDown(): void
    {
        AnnotationCollector::clear();
        AspectCollector::clear();
        parent::tearDown();
    }

    public function testExecutesThroughRealHyperfAstProxyAndAspectPipelineOnce(): void
    {
        // Register Hyperf's AST visitors if not already registered
        if (! AstVisitorRegistry::exists(PropertyHandlerVisitor::class)) {
            AstVisitorRegistry::insert(PropertyHandlerVisitor::class);
        }
        if (! AstVisitorRegistry::exists(ProxyCallVisitor::class)) {
            AstVisitorRegistry::insert(ProxyCallVisitor::class);
        }

        $pool = new InMemoryRedisProxy('default');
        $redisFactory = new InMemoryRedisFactory(['default' => $pool]);
        $logger = new SpyLogger();
        $config = new Config([
            'redis_pubsub' => [
                'default' => 'default',
                'connections' => ['default' => ['publish_pool' => 'default']],
                'consumer' => ['enabled_groups' => ['*']],
                'idempotency' => ['prefix' => 'aop_proxy:'],
            ],
        ]);

        $providerConfig = (new ConfigProvider())();
        $dependencies = $providerConfig['dependencies'];
        $dependencies[ConfigInterface::class] = static fn () => $config;
        $dependencies[RedisFactory::class] = static fn () => $redisFactory;
        $dependencies[LoggerInterface::class] = static fn () => $logger;

        $container = new Container(new DefinitionSource($dependencies));
        ApplicationContext::setContainer($container);

        // Register all 5 package Aspects into Hyperf's AspectCollector BEFORE generating AST proxy!
        foreach ($providerConfig['aspects'] as $aspectClass => $priority) {
            AspectCollector::setAround(
                $aspectClass,
                [],
                [OnRedisMessage::class, OnRedisPattern::class],
                $priority
            );
        }

        // Pre-populate AnnotationCollector entries for ProxiedOrderSubscriber so Aspect::parse() knows which methods to rewrite
        AnnotationCollector::collectMethod(
            ProxiedOrderSubscriber::class,
            'onCreated',
            OnRedisMessage::class,
            new OnRedisMessage(channel: 'created')
        );
        AnnotationCollector::collectMethod(
            ProxiedOrderSubscriber::class,
            'onSecurityAudit',
            OnRedisPattern::class,
            new OnRedisPattern(pattern: 'audit.*')
        );

        if (! class_exists(ProxiedOrderSubscriber::class, false)) {
            // Generate real Hyperf AST-rewritten proxy class file!
            $proxyCode = (new Ast())->proxy(ProxiedOrderSubscriber::class);
            $tmpProxyFile = sys_get_temp_dir() . '/ProxiedOrderSubscriber_' . getmypid() . '.proxy.php';
            file_put_contents($tmpProxyFile, $proxyCode);
            require_once $tmpProxyFile;
            @unlink($tmpProxyFile);
        }

        // Re-collect real attributes from the loaded proxy class via Hyperf Scanner
        AnnotationCollector::clear();
        $scanner = new Scanner(new ScanConfig(false, ''), new NullScanHandler());
        $scanner->collect(new AnnotationReader(), new ReflectionClass(ProxiedOrderSubscriber::class));

        $subscriber = $container->get(ProxiedOrderSubscriber::class);
        self::assertContains(ProxyTrait::class, class_uses($subscriber) ?: []);

        // Ensure AspectCollector has our 5 aspects cleanly
        self::assertNotEmpty(AspectCollector::get('annotations.' . ObservabilityAspect::class));
        self::assertNotEmpty(AspectCollector::get('annotations.' . PayloadAndFilterAspect::class));
        self::assertNotEmpty(AspectCollector::get('annotations.' . IdempotencyAspect::class));
        self::assertNotEmpty(AspectCollector::get('annotations.' . ConcurrencyAndTimeoutAspect::class));
        self::assertNotEmpty(AspectCollector::get('annotations.' . RetryAndDeadLetterAspect::class));

        // Verify Aspect::parse() selected BOTH methods
        $rewrite = Aspect::parse(ProxiedOrderSubscriber::class);
        self::assertTrue($rewrite->shouldRewrite('onCreated'));
        self::assertTrue($rewrite->shouldRewrite('onSecurityAudit'));

        $registry = $container->get(HandlerRegistry::class);
        /** @var MessageDispatcherInterface $dispatcher */
        $dispatcher = $container->get(MessageDispatcherInterface::class);

        // 1. DTO-typed proxied method: filter mismatch skips silently via Observability + PayloadAndFilter (without crashing DTO hydration!)
        $createdHandler = $registry->getMessageHandlers('default', 'aop:created')[0];
        $dispatcher->dispatch($createdHandler, new PubSubMessage('aop:created', '{"active":false}', null, 'default'));
        self::assertCount(0, $subscriber->calls);
        self::assertCount(2, $logger->records);
        self::assertSame('info', $logger->records[0]['level']);
        self::assertSame('debug', $logger->records[1]['level']);
        self::assertSame('Redis Pub/Sub message skipped by filter.', $logger->records[1]['message']);

        // 1b. Invalid DTO payload & malformed JSON still run ObservabilityAspect before throwing SerializationException
        $logger->records = [];
        try {
            $dispatcher->dispatch($createdHandler, new PubSubMessage('aop:created', '{"active":true}', null, 'default'));
            self::fail('Expected SerializationException for missing DTO fields');
        } catch (SerializationException) {
            self::assertCount(2, $logger->records);
            self::assertSame('error', $logger->records[1]['level']);
            self::assertSame(SerializationException::class, $logger->records[1]['context']['exception_class']);
        }

        $logger->records = [];
        try {
            $dispatcher->dispatch($createdHandler, new PubSubMessage('aop:created', '{bad-json', null, 'default'));
            self::fail('Expected SerializationException for malformed JSON');
        } catch (SerializationException) {
            self::assertCount(2, $logger->records);
            self::assertSame('error', $logger->records[1]['level']);
            self::assertSame(SerializationException::class, $logger->records[1]['context']['exception_class']);
        }

        // 2. DTO-typed proxied method: transient failure retries once via RetryAndDeadLetterAspect -> succeeds -> idempotency deduplicates 2nd delivery
        $logger->records = [];
        $subscriber->failCount = 1;
        $validJson = '{"active":true,"event_id":"e-aop-1","order_id":55,"total":19.99}';
        $dispatcher->dispatch($createdHandler, new PubSubMessage('aop:created', $validJson, null, 'default'));
        self::assertCount(1, $subscriber->calls);
        self::assertInstanceOf(OrderCreatedEvent::class, $subscriber->calls[0]['event']);
        self::assertSame(55, $subscriber->calls[0]['event']->orderId);
        // Verify ObservabilityAspect ran ONCE (1 start + 1 processed = 2 logs, not 4!)
        self::assertCount(2, $logger->records);

        // Duplicate blocked by IdempotencyAspect inside ProxyTrait pipeline
        $dispatcher->dispatch($createdHandler, new PubSubMessage('aop:created', $validJson, null, 'default'));
        self::assertCount(1, $subscriber->calls);

        // 3. Array-typed pattern method through ProxyTrait pipeline: exhaust retries -> DLQ + release idempotency key!
        $auditHandler = $registry->getPatternHandlers('default', 'aop:audit.*')[0];
        $subscriber->failCount = 10;
        try {
            $dispatcher->dispatch(
                $auditHandler,
                new PubSubMessage('aop:audit.login', '{"kind":"security","id":"aud-1"}', 'aop:audit.*', 'default')
            );
            self::fail('Expected RuntimeException');
        } catch (RuntimeException) {
            self::assertCount(1, $pool->published);
            self::assertSame('aop:dlq', $pool->published[0]['channel']);
        }

        // Subsequent delivery after failure succeeds because IdempotencyAspect released the key!
        $subscriber->failCount = 0;
        $dispatcher->dispatch(
            $auditHandler,
            new PubSubMessage('aop:audit.login', '{"kind":"security","id":"aud-1"}', 'aop:audit.*', 'default')
        );
        self::assertCount(2, $subscriber->calls);
        self::assertSame('onSecurityAudit', $subscriber->calls[1]['method']);
    }

    public function testDetectsInheritedAndTraitComposedProxyTraitWithoutDoubleRunningAspects(): void
    {
        if (! AstVisitorRegistry::exists(PropertyHandlerVisitor::class)) {
            AstVisitorRegistry::insert(PropertyHandlerVisitor::class);
        }
        if (! AstVisitorRegistry::exists(ProxyCallVisitor::class)) {
            AstVisitorRegistry::insert(ProxyCallVisitor::class);
        }

        $pool = new InMemoryRedisProxy('default');
        $redisFactory = new InMemoryRedisFactory(['default' => $pool]);
        $logger = new SpyLogger();
        $config = new Config([
            'redis_pubsub' => [
                'default' => 'default',
                'connections' => ['default' => ['publish_pool' => 'default']],
                'consumer' => ['enabled_groups' => ['*']],
                'idempotency' => ['prefix' => 'aop_inherit:'],
            ],
        ]);

        $providerConfig = (new ConfigProvider())();
        $dependencies = $providerConfig['dependencies'];
        $dependencies[ConfigInterface::class] = static fn () => $config;
        $dependencies[RedisFactory::class] = static fn () => $redisFactory;
        $dependencies[LoggerInterface::class] = static fn () => $logger;

        $container = new Container(new DefinitionSource($dependencies));
        ApplicationContext::setContainer($container);

        foreach ($providerConfig['aspects'] as $aspectClass => $priority) {
            AspectCollector::setAround(
                $aspectClass,
                [],
                [OnRedisMessage::class, OnRedisPattern::class],
                $priority
            );
        }

        if (! class_exists(ProxiedOrderSubscriber::class, false)) {
            AnnotationCollector::collectMethod(
                ProxiedOrderSubscriber::class,
                'onCreated',
                OnRedisMessage::class,
                new OnRedisMessage(channel: 'created')
            );
            AnnotationCollector::collectMethod(
                ProxiedOrderSubscriber::class,
                'onSecurityAudit',
                OnRedisPattern::class,
                new OnRedisPattern(pattern: 'audit.*')
            );
            $proxyCode = (new Ast())->proxy(ProxiedOrderSubscriber::class);
            $tmpProxyFile = sys_get_temp_dir() . '/ProxiedOrderSubscriber_' . getmypid() . '.proxy.php';
            file_put_contents($tmpProxyFile, $proxyCode);
            require_once $tmpProxyFile;
            @unlink($tmpProxyFile);
            AnnotationCollector::clear();
        }

        $scanner = new Scanner(new ScanConfig(false, ''), new NullScanHandler());
        $reader = new AnnotationReader();
        $scanner->collect($reader, new ReflectionClass(ProxiedOrderSubscriber::class));
        $scanner->collect($reader, new ReflectionClass(ChildProxiedOrderSubscriber::class));
        $scanner->collect($reader, new ReflectionClass(TraitComposedProxiedSubscriber::class));

        /** @var ChildProxiedOrderSubscriber $childSubscriber */
        $childSubscriber = $container->get(ChildProxiedOrderSubscriber::class);
        self::assertNotContains(ProxyTrait::class, class_uses($childSubscriber) ?: []);

        /** @var TraitComposedProxiedSubscriber $traitSubscriber */
        $traitSubscriber = $container->get(TraitComposedProxiedSubscriber::class);
        self::assertSame([IndirectProxyTrait::class => IndirectProxyTrait::class], class_uses($traitSubscriber));

        $registry = $container->get(HandlerRegistry::class);
        /** @var MessageDispatcherInterface $dispatcher */
        $dispatcher = $container->get(MessageDispatcherInterface::class);

        // 1. Subclass inheriting ProxyTrait from ProxiedOrderSubscriber runs aspects ONCE
        $childHandler = $registry->getMessageHandlers('default', 'aop-child:created')[0];
        $childSubscriber->failCount = 1;
        $childPayload = '{"active":true,"event_id":"e-child-1","order_id":77,"total":42.0}';
        $dispatcher->dispatch($childHandler, new PubSubMessage('aop-child:created', $childPayload, null, 'default'));

        self::assertCount(1, $childSubscriber->calls);
        self::assertSame(77, $childSubscriber->calls[0]['event']->orderId);
        // 1 start + 1 processed (would be 4 if aspects ran twice, or 0 calls if idempotency self-blocked)
        self::assertCount(2, $logger->records);

        // Duplicate delivery is blocked by IdempotencyAspect
        $dispatcher->dispatch($childHandler, new PubSubMessage('aop-child:created', $childPayload, null, 'default'));
        self::assertCount(1, $childSubscriber->calls);

        // 2. Class using nested trait (IndirectProxyTrait -> ProxyTrait) runs aspects ONCE
        $logger->records = [];
        $traitHandler = $registry->getMessageHandlers('default', 'aop-trait:trait.created')[0];
        $traitPayload = '{"event_id":"e-trait-1","order_id":88,"total":99.5}';
        $dispatcher->dispatch($traitHandler, new PubSubMessage('aop-trait:trait.created', $traitPayload, null, 'default'));

        self::assertCount(1, $traitSubscriber->traitCalls);
        self::assertSame(88, $traitSubscriber->traitCalls[0]['event']->orderId);
        self::assertCount(2, $logger->records);

        // Duplicate delivery is blocked by IdempotencyAspect
        $dispatcher->dispatch($traitHandler, new PubSubMessage('aop-trait:trait.created', $traitPayload, null, 'default'));
        self::assertCount(1, $traitSubscriber->traitCalls);
    }

    public function testUnproxiedChildOverridesAndNewMethodsStillRunPipelineWhileInheritedProxiedMethodRunsViaProxyOnce(): void
    {
        if (! AstVisitorRegistry::exists(PropertyHandlerVisitor::class)) {
            AstVisitorRegistry::insert(PropertyHandlerVisitor::class);
        }
        if (! AstVisitorRegistry::exists(ProxyCallVisitor::class)) {
            AstVisitorRegistry::insert(ProxyCallVisitor::class);
        }

        $pool = new InMemoryRedisProxy('default');
        $redisFactory = new InMemoryRedisFactory(['default' => $pool]);
        $logger = new SpyLogger();
        $config = new Config([
            'redis_pubsub' => [
                'default' => 'default',
                'connections' => ['default' => ['publish_pool' => 'default']],
                'consumer' => ['enabled_groups' => ['*']],
                'idempotency' => ['prefix' => 'aop_override:'],
            ],
        ]);

        $providerConfig = (new ConfigProvider())();
        $dependencies = $providerConfig['dependencies'];
        $dependencies[ConfigInterface::class] = static fn () => $config;
        $dependencies[RedisFactory::class] = static fn () => $redisFactory;
        $dependencies[LoggerInterface::class] = static fn () => $logger;

        $container = new Container(new DefinitionSource($dependencies));
        ApplicationContext::setContainer($container);

        foreach ($providerConfig['aspects'] as $aspectClass => $priority) {
            AspectCollector::setAround(
                $aspectClass,
                [],
                [OnRedisMessage::class, OnRedisPattern::class],
                $priority
            );
        }

        if (! class_exists(ProxiedOrderSubscriber::class, false)) {
            AnnotationCollector::collectMethod(
                ProxiedOrderSubscriber::class,
                'onCreated',
                OnRedisMessage::class,
                new OnRedisMessage(channel: 'created')
            );
            AnnotationCollector::collectMethod(
                ProxiedOrderSubscriber::class,
                'onSecurityAudit',
                OnRedisPattern::class,
                new OnRedisPattern(pattern: 'audit.*')
            );
            $proxyCode = (new Ast())->proxy(ProxiedOrderSubscriber::class);
            $tmpProxyFile = sys_get_temp_dir() . '/ProxiedOrderSubscriber_' . getmypid() . '.proxy.php';
            file_put_contents($tmpProxyFile, $proxyCode);
            require_once $tmpProxyFile;
            @unlink($tmpProxyFile);
            AnnotationCollector::clear();
        }

        $scanner = new Scanner(new ScanConfig(false, ''), new NullScanHandler());
        $reader = new AnnotationReader();
        $scanner->collect($reader, new ReflectionClass(ProxiedOrderSubscriber::class));
        $scanner->collect($reader, new ReflectionClass(ChildOverridingProxiedOrderSubscriber::class));

        /** @var ChildOverridingProxiedOrderSubscriber $child */
        $child = $container->get(ChildOverridingProxiedOrderSubscriber::class);
        self::assertContains(ProxyTrait::class, \Hyperf\Support\class_uses_recursive($child));
        self::assertNotContains(ProxyTrait::class, class_uses($child) ?: []);

        $registry = $container->get(HandlerRegistry::class);
        /** @var MessageDispatcherInterface $dispatcher */
        $dispatcher = $container->get(MessageDispatcherInterface::class);

        // 1. Overridden onCreated() on unproxied child STILL runs all 5 aspects via pipeline (retry, idempotency, observability)
        $createdHandler = $registry->getMessageHandlers('default', 'aop-override:created')[0];
        $child->failCount = 1;
        $payload = '{"active":true,"event_id":"ovr-1","order_id":301,"total":12.5}';
        $dispatcher->dispatch($createdHandler, new PubSubMessage('aop-override:created', $payload, null, 'default'));

        self::assertCount(1, $child->calls);
        self::assertSame('child::onCreated', $child->calls[0]['method']);
        self::assertCount(2, $logger->records);
        self::assertSame(ChildOverridingProxiedOrderSubscriber::class . '::onCreated', $logger->records[0]['context']['handler']);

        // Duplicate delivery blocked by IdempotencyAspect
        $dispatcher->dispatch($createdHandler, new PubSubMessage('aop-override:created', $payload, null, 'default'));
        self::assertCount(1, $child->calls);

        // 2. Child-only unproxied method STILL runs all 5 aspects via pipeline (not bypassed by inherited ProxyTrait!)
        $logger->records = [];
        $childOnlyHandler = $registry->getMessageHandlers('default', 'aop-override:child.only')[0];
        $dispatcher->dispatch($childOnlyHandler, new PubSubMessage('aop-override:child.only', '{"event_id":"ovr-2"}', null, 'default'));
        self::assertCount(2, $child->calls);
        self::assertSame('child::onChildOnly', $child->calls[1]['method']);
        self::assertCount(2, $logger->records);

        $dispatcher->dispatch($childOnlyHandler, new PubSubMessage('aop-override:child.only', '{"event_id":"ovr-2"}', null, 'default'));
        self::assertCount(2, $child->calls);

        // 3. Inherited non-overridden onSecurityAudit() runs ONCE via parent ProxyTrait and logs child handler name!
        $logger->records = [];
        $auditHandler = $registry->getPatternHandlers('default', 'aop-override:audit.*')[0];
        $dispatcher->dispatch(
            $auditHandler,
            new PubSubMessage('aop-override:audit.login', '{"kind":"security","id":"ovr-aud-1"}', 'aop-override:audit.*', 'default')
        );
        self::assertCount(3, $child->calls);
        self::assertSame('onSecurityAudit', $child->calls[2]['method']);
        self::assertCount(2, $logger->records);
        self::assertSame(ChildOverridingProxiedOrderSubscriber::class . '::onSecurityAudit', $logger->records[0]['context']['handler']);
    }

    public function testRealAstProxiedTraitWithMacroTraitAndUnproxiedLocalMethod(): void
    {
        if (! AstVisitorRegistry::exists(PropertyHandlerVisitor::class)) {
            AstVisitorRegistry::insert(PropertyHandlerVisitor::class);
        }
        if (! AstVisitorRegistry::exists(ProxyCallVisitor::class)) {
            AstVisitorRegistry::insert(ProxyCallVisitor::class);
        }

        $pool = new InMemoryRedisProxy('default');
        $redisFactory = new InMemoryRedisFactory(['default' => $pool]);
        $logger = new SpyLogger();
        $config = new Config([
            'redis_pubsub' => [
                'default' => 'default',
                'connections' => ['default' => ['publish_pool' => 'default']],
                'consumer' => ['enabled_groups' => ['*']],
                'idempotency' => ['prefix' => 'real_trait:'],
            ],
        ]);

        $providerConfig = (new ConfigProvider())();
        $dependencies = $providerConfig['dependencies'];
        $dependencies[ConfigInterface::class] = static fn () => $config;
        $dependencies[RedisFactory::class] = static fn () => $redisFactory;
        $dependencies[LoggerInterface::class] = static fn () => $logger;

        $container = new Container(new DefinitionSource($dependencies));
        ApplicationContext::setContainer($container);

        foreach ($providerConfig['aspects'] as $aspectClass => $priority) {
            AspectCollector::setAround(
                $aspectClass,
                [],
                [OnRedisMessage::class, OnRedisPattern::class],
                $priority
            );
        }

        if (! trait_exists(RealAstProxiedTrait::class, false)) {
            AnnotationCollector::collectMethod(
                RealAstProxiedTrait::class,
                'onRealTraitCreated',
                OnRedisMessage::class,
                new OnRedisMessage(channel: 'real.trait.created')
            );
            $traitProxyCode = (new Ast())->proxy(RealAstProxiedTrait::class);
            self::assertStringContainsString('__proxyCall(__TRAIT__', $traitProxyCode);
            $tmpTraitFile = sys_get_temp_dir() . '/RealAstProxiedTrait_' . getmypid() . '.proxy.php';
            file_put_contents($tmpTraitFile, $traitProxyCode);
            require_once $tmpTraitFile;
            @unlink($tmpTraitFile);
            AnnotationCollector::clear();
        }

        $scanner = new Scanner(new ScanConfig(false, ''), new NullScanHandler());
        $reader = new AnnotationReader();
        $scanner->collect($reader, new ReflectionClass(RealAstProxiedTrait::class));
        $scanner->collect($reader, new ReflectionClass(RealAstTraitComposedSubscriber::class));

        /** @var RealAstTraitComposedSubscriber $subscriber */
        $subscriber = $container->get(RealAstTraitComposedSubscriber::class);
        $registry = $container->get(HandlerRegistry::class);
        /** @var MessageDispatcherInterface $dispatcher */
        $dispatcher = $container->get(MessageDispatcherInterface::class);

        // 1. AST-proxied trait method (__TRAIT__) executes aspects ONCE and logs concrete subscriber name
        $traitHandler = $registry->getMessageHandlers('default', 'real-trait:real.trait.created')[0];
        $traitJson = '{"event_id":"rt-1","order_id":501,"total":19.0}';
        $dispatcher->dispatch($traitHandler, new PubSubMessage('real-trait:real.trait.created', $traitJson, null, 'default'));

        self::assertCount(1, $subscriber->realTraitCalls);
        self::assertCount(2, $logger->records);
        self::assertSame(RealAstTraitComposedSubscriber::class . '::onRealTraitCreated', $logger->records[0]['context']['handler']);

        $dispatcher->dispatch($traitHandler, new PubSubMessage('real-trait:real.trait.created', $traitJson, null, 'default'));
        self::assertCount(1, $subscriber->realTraitCalls);

        // 2. Unproxied method defined directly on RealAstTraitComposedSubscriber STILL runs all 5 aspects via pipeline!
        $logger->records = [];
        $localHandler = $registry->getMessageHandlers('default', 'real-trait:local.only')[0];
        $dispatcher->dispatch($localHandler, new PubSubMessage('real-trait:local.only', '{"event_id":"loc-1"}', null, 'default'));

        self::assertCount(1, $subscriber->localCalls);
        self::assertCount(2, $logger->records);
        self::assertSame(RealAstTraitComposedSubscriber::class . '::onLocalUnproxied', $logger->records[0]['context']['handler']);

        $dispatcher->dispatch($localHandler, new PubSubMessage('real-trait:local.only', '{"event_id":"loc-1"}', null, 'default'));
        self::assertCount(1, $subscriber->localCalls);
    }

    public function testStrippedObservabilityAspectStillRunsRemainingProxiedAspectsOnce(): void
    {
        if (! AstVisitorRegistry::exists(PropertyHandlerVisitor::class)) {
            AstVisitorRegistry::insert(PropertyHandlerVisitor::class);
        }
        if (! AstVisitorRegistry::exists(ProxyCallVisitor::class)) {
            AstVisitorRegistry::insert(ProxyCallVisitor::class);
        }

        $pool = new InMemoryRedisProxy('default');
        $redisFactory = new InMemoryRedisFactory(['default' => $pool]);
        $logger = new SpyLogger();
        $config = new Config([
            'redis_pubsub' => [
                'default' => 'default',
                'connections' => ['default' => ['publish_pool' => 'default']],
                'consumer' => ['enabled_groups' => ['*']],
                'idempotency' => ['prefix' => 'stripped_obs:'],
            ],
        ]);

        $providerConfig = (new ConfigProvider())();
        $dependencies = $providerConfig['dependencies'];
        $dependencies[ConfigInterface::class] = static fn () => $config;
        $dependencies[RedisFactory::class] = static fn () => $redisFactory;
        $dependencies[LoggerInterface::class] = static fn () => $logger;

        $container = new Container(new DefinitionSource($dependencies));
        ApplicationContext::setContainer($container);

        // Strip ObservabilityAspect from AspectCollector while keeping the remaining 4 aspects!
        foreach ($providerConfig['aspects'] as $aspectClass => $priority) {
            if ($aspectClass === ObservabilityAspect::class) {
                continue;
            }
            AspectCollector::setAround(
                $aspectClass,
                [],
                [OnRedisMessage::class, OnRedisPattern::class],
                $priority
            );
        }

        if (! class_exists(StrippedObservabilityProxiedSubscriber::class, false)) {
            AnnotationCollector::collectMethod(
                StrippedObservabilityProxiedSubscriber::class,
                'onCreated',
                OnRedisMessage::class,
                new OnRedisMessage(channel: 'created')
            );
            $proxyCode = (new Ast())->proxy(StrippedObservabilityProxiedSubscriber::class);
            $tmpProxyFile = sys_get_temp_dir() . '/StrippedObservabilityProxiedSubscriber_' . getmypid() . '.proxy.php';
            file_put_contents($tmpProxyFile, $proxyCode);
            require_once $tmpProxyFile;
            @unlink($tmpProxyFile);
            AnnotationCollector::clear();
        }

        $scanner = new Scanner(new ScanConfig(false, ''), new NullScanHandler());
        $scanner->collect(new AnnotationReader(), new ReflectionClass(StrippedObservabilityProxiedSubscriber::class));

        /** @var StrippedObservabilityProxiedSubscriber $subscriber */
        $subscriber = $container->get(StrippedObservabilityProxiedSubscriber::class);
        $registry = $container->get(HandlerRegistry::class);
        /** @var MessageDispatcherInterface $dispatcher */
        $dispatcher = $container->get(MessageDispatcherInterface::class);

        $handler = $registry->getMessageHandlers('default', 'stripped-obs:created')[0];

        // 1. Filter mismatch skips without ObservabilityAspect logs
        $dispatcher->dispatch($handler, new PubSubMessage('stripped-obs:created', '{"active":false}', null, 'default'));
        self::assertCount(0, $subscriber->calls);
        self::assertCount(0, $logger->records);

        // 2. Transient retry succeeds and IdempotencyAspect runs ONCE (not twice!)
        $subscriber->failCount = 1;
        $validJson = '{"active":true,"event_id":"so-1","order_id":601,"total":33.0}';
        $dispatcher->dispatch($handler, new PubSubMessage('stripped-obs:created', $validJson, null, 'default'));

        self::assertCount(1, $subscriber->calls);
        self::assertCount(0, $logger->records);

        // Duplicate delivery is blocked
        $dispatcher->dispatch($handler, new PubSubMessage('stripped-obs:created', $validJson, null, 'default'));
        self::assertCount(1, $subscriber->calls);
    }

    public function testProxyTraitUsedOnlyForNonPackageAspectStillRunsPackagePipelineOnce(): void
    {
        if (! AstVisitorRegistry::exists(PropertyHandlerVisitor::class)) {
            AstVisitorRegistry::insert(PropertyHandlerVisitor::class);
        }
        if (! AstVisitorRegistry::exists(ProxyCallVisitor::class)) {
            AstVisitorRegistry::insert(ProxyCallVisitor::class);
        }

        $pool = new InMemoryRedisProxy('default');
        $redisFactory = new InMemoryRedisFactory(['default' => $pool]);
        $logger = new SpyLogger();
        $customAspect = new CustomMarkerAspect();
        $config = new Config([
            'redis_pubsub' => [
                'default' => 'default',
                'connections' => ['default' => ['publish_pool' => 'default']],
                'consumer' => ['enabled_groups' => ['*']],
                'idempotency' => ['prefix' => 'custom_aop:'],
            ],
        ]);

        $providerConfig = (new ConfigProvider())();
        $dependencies = $providerConfig['dependencies'];
        $dependencies[ConfigInterface::class] = static fn () => $config;
        $dependencies[RedisFactory::class] = static fn () => $redisFactory;
        $dependencies[LoggerInterface::class] = static fn () => $logger;
        $dependencies[CustomMarkerAspect::class] = static fn () => $customAspect;

        $container = new Container(new DefinitionSource($dependencies));
        ApplicationContext::setContainer($container);

        // Register ONLY a non-package aspect in AspectCollector (zero HyperfRedisPubSub\Aspect\* aspects)
        AspectCollector::setAround(
            CustomMarkerAspect::class,
            [NonPackageProxiedSubscriber::class],
            [],
            100
        );

        if (! class_exists(NonPackageProxiedSubscriber::class, false)) {
            $proxyCode = (new Ast())->proxy(NonPackageProxiedSubscriber::class);
            $tmpProxyFile = sys_get_temp_dir() . '/NonPackageProxiedSubscriber_' . getmypid() . '.proxy.php';
            file_put_contents($tmpProxyFile, $proxyCode);
            require_once $tmpProxyFile;
            @unlink($tmpProxyFile);
        }

        $scanner = new Scanner(new ScanConfig(false, ''), new NullScanHandler());
        $scanner->collect(new AnnotationReader(), new ReflectionClass(NonPackageProxiedSubscriber::class));

        /** @var NonPackageProxiedSubscriber $subscriber */
        $subscriber = $container->get(NonPackageProxiedSubscriber::class);
        self::assertContains(ProxyTrait::class, class_uses($subscriber) ?: []);

        $registry = $container->get(HandlerRegistry::class);
        /** @var MessageDispatcherInterface $dispatcher */
        $dispatcher = $container->get(MessageDispatcherInterface::class);

        $handler = $registry->getMessageHandlers('default', 'custom-aop:event')[0];
        $dispatcher->dispatch($handler, new PubSubMessage('custom-aop:event', '{"event_id":"cust-1"}', null, 'default'));

        self::assertCount(1, $subscriber->calls);
        self::assertSame(1, $customAspect->invocations);
        self::assertCount(2, $logger->records);

        // Duplicate delivery blocked by package IdempotencyAspect (pipeline) BEFORE reaching CustomMarkerAspect again
        $dispatcher->dispatch($handler, new PubSubMessage('custom-aop:event', '{"event_id":"cust-1"}', null, 'default'));
        self::assertCount(1, $subscriber->calls);
        self::assertSame(1, $customAspect->invocations);
    }
}
