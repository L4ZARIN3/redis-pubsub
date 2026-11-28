<?php

declare(strict_types=1);

namespace HyperfRedisPubSub;

use Hyperf\Contract\ConfigInterface;
use HyperfRedisPubSub\Aspect\ConcurrencyAndTimeoutAspect;
use HyperfRedisPubSub\Aspect\IdempotencyAspect;
use HyperfRedisPubSub\Aspect\ObservabilityAspect;
use HyperfRedisPubSub\Aspect\PayloadAndFilterAspect;
use HyperfRedisPubSub\Aspect\RetryAndDeadLetterAspect;
use HyperfRedisPubSub\Contract\MessageDispatcherInterface;
use HyperfRedisPubSub\Contract\PublisherInterface;
use HyperfRedisPubSub\Contract\SerializerInterface;
use HyperfRedisPubSub\Contract\SubscriberAdapterInterface;
use HyperfRedisPubSub\Discovery\DtoHydrator;
use HyperfRedisPubSub\Discovery\HandlerRegistry;
use HyperfRedisPubSub\Dispatcher\MessageDispatcher;
use HyperfRedisPubSub\Process\RedisSubscriberProcess;
use HyperfRedisPubSub\Publisher\RedisPubSub;
use HyperfRedisPubSub\Serializer\JsonSerializer;
use HyperfRedisPubSub\Subscriber\RedisSubscriberAdapter;
use Psr\Container\ContainerInterface;

class ConfigProvider
{
    /**
     * @return array<string, mixed>
     */
    public function __invoke(): array
    {
        $basePath = defined('BASE_PATH') ? BASE_PATH : dirname(__DIR__);

        return [
            'dependencies' => [
                PublisherInterface::class => static fn (ContainerInterface $container): RedisPubSub => $container->get(RedisPubSub::class),
                RedisPubSub::class => RedisPubSub::class,
                SerializerInterface::class => JsonSerializer::class,
                MessageDispatcherInterface::class => MessageDispatcher::class,
                SubscriberAdapterInterface::class => RedisSubscriberAdapter::class,
                DtoHydrator::class => DtoHydrator::class,
                HandlerRegistry::class => static fn (ContainerInterface $container): HandlerRegistry => new HandlerRegistry(
                    config: $container->get(ConfigInterface::class),
                    hydrator: $container->get(DtoHydrator::class),
                ),
                PayloadAndFilterAspect::class => static fn (ContainerInterface $container): PayloadAndFilterAspect => new PayloadAndFilterAspect(
                    hydrator: $container->get(DtoHydrator::class),
                ),
            ],
            'processes' => [
                RedisSubscriberProcess::class,
            ],
            'aspects' => [
                ObservabilityAspect::class => 500,
                PayloadAndFilterAspect::class => 400,
                IdempotencyAspect::class => 300,
                ConcurrencyAndTimeoutAspect::class => 200,
                RetryAndDeadLetterAspect::class => 100,
            ],
            'annotations' => [
                'scan' => [
                    'paths' => [
                        __DIR__,
                    ],
                ],
            ],
            'publish' => [
                [
                    'id' => 'config',
                    'description' => 'The config for Redis Pub/Sub AOP package.',
                    'source' => __DIR__ . '/../publish/redis_pubsub.php',
                    'destination' => $basePath . '/config/autoload/redis_pubsub.php',
                ],
            ],
        ];
    }
}
