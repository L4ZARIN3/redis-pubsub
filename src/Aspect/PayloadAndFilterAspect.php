<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Aspect;

use Hyperf\Di\Aop\AbstractAspect;
use Hyperf\Di\Aop\ProceedingJoinPoint;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\OnRedisPattern;
use HyperfRedisPubSub\Discovery\DtoHydrator;
use HyperfRedisPubSub\Dispatcher\AspectMetadataResolver;
use HyperfRedisPubSub\Dispatcher\MessageContext;
use HyperfRedisPubSub\Dispatcher\PayloadFilter;

class PayloadAndFilterAspect extends AbstractAspect
{
    /** @var list<class-string> */
    public array $annotations = [
        OnRedisMessage::class,
        OnRedisPattern::class,
    ];

    public ?int $priority = 400;

    private readonly DtoHydrator $hydrator;

    public function __construct(?DtoHydrator $hydrator = null)
    {
        $this->hydrator = $hydrator ?? new DtoHydrator();
    }

    public function process(ProceedingJoinPoint $proceedingJoinPoint)
    {
        $resolved = AspectMetadataResolver::resolve($proceedingJoinPoint);
        $handler = $resolved['handler'];
        $payload = $resolved['payload'];

        if ($handler === null) {
            return $proceedingJoinPoint->process();
        }

        if ($handler->filter !== null && $handler->filter !== [] && ! PayloadFilter::matches($payload, $handler->filter)) {
            $context = MessageContext::current();
            if ($context !== null) {
                $context->filtered = true;
            }

            return null;
        }

        if ($handler->dtoClass !== null) {
            $firstParamName = $proceedingJoinPoint->arguments['order'][0] ?? null;
            if ($firstParamName !== null) {
                $currentArg = $proceedingJoinPoint->arguments['keys'][$firstParamName] ?? null;
                $dtoClass = $handler->dtoClass;

                if (! ($currentArg instanceof $dtoClass)) {
                    $dto = $handler->dtoMetadata !== null
                        ? $this->hydrator->hydrate($payload, $handler->dtoMetadata)
                        : $this->hydrator->hydrateByClass($payload, $dtoClass);

                    $proceedingJoinPoint->arguments['keys'][$firstParamName] = $dto;
                }
            }
        }

        return $proceedingJoinPoint->process();
    }
}
