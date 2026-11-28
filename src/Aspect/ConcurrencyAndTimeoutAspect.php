<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Aspect;

use Hyperf\Context\Context;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Di\Aop\AbstractAspect;
use Hyperf\Di\Aop\ProceedingJoinPoint;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\OnRedisPattern;
use HyperfRedisPubSub\Dispatcher\AspectMetadataResolver;
use HyperfRedisPubSub\Dispatcher\ExecutionToken;
use HyperfRedisPubSub\Dispatcher\MessageContext;
use HyperfRedisPubSub\Exception\HandlerTimeoutException;
use Swoole\Coroutine\Channel;
use Throwable;

class ConcurrencyAndTimeoutAspect extends AbstractAspect
{
    /** @var list<class-string> */
    public array $annotations = [
        OnRedisMessage::class,
        OnRedisPattern::class,
    ];

    public ?int $priority = 200;

    /**
     * @var array<string, Channel>
     */
    private array $semaphores = [];

    public function process(ProceedingJoinPoint $proceedingJoinPoint)
    {
        $resolved = AspectMetadataResolver::resolve($proceedingJoinPoint);
        $handler = $resolved['handler'];

        $maxConcurrency = $handler?->maxConcurrency;
        $timeout = $handler?->timeout;
        $handlerKey = $handler !== null ? $handler->id : ($proceedingJoinPoint->className . '::' . $proceedingJoinPoint->methodName);

        $semaphore = null;
        $acquired = false;

        if ($maxConcurrency !== null && $maxConcurrency > 0 && Coroutine::inCoroutine()) {
            $semaphore = $this->getSemaphore($handlerKey, $maxConcurrency);
            $acquired = $semaphore->push(true);
            if (! $acquired) {
                return null;
            }
        }

        try {
            if ($timeout !== null && $timeout > 0.0 && Coroutine::inCoroutine()) {
                return $this->runWithTimeout($proceedingJoinPoint, $timeout);
            }

            return $proceedingJoinPoint->process();
        } finally {
            if ($acquired && $semaphore !== null) {
                $semaphore->pop();
            }
        }
    }

    private function getSemaphore(string $handlerKey, int $maxConcurrency): Channel
    {
        if (! isset($this->semaphores[$handlerKey]) || $this->semaphores[$handlerKey]->capacity !== $maxConcurrency) {
            $this->semaphores[$handlerKey] = new Channel($maxConcurrency);
        }

        return $this->semaphores[$handlerKey];
    }

    private function runWithTimeout(ProceedingJoinPoint $proceedingJoinPoint, float $timeout): mixed
    {
        $parentCid = Coroutine::id();
        $resultChannel = new Channel(1);
        $token = new ExecutionToken();

        $context = MessageContext::current();
        if ($context !== null) {
            $context->executionToken = $token;
        }

        Coroutine::create(static function () use ($proceedingJoinPoint, $parentCid, $resultChannel, $token): void {
            if ($parentCid > 0) {
                Context::copy($parentCid);
            }

            try {
                $result = $proceedingJoinPoint->process();
                if (! $token->isCancelled()) {
                    $resultChannel->push(['ok' => true, 'result' => $result]);
                }
            } catch (Throwable $e) {
                if (! $token->isCancelled()) {
                    $resultChannel->push(['ok' => false, 'exception' => $e]);
                }
            }
        });

        $response = $resultChannel->pop($timeout);
        if ($response === false) {
            $token->cancel();
            $resultChannel->close();

            $className = $context?->handler->className ?? $proceedingJoinPoint->className;
            $methodName = $context?->handler->methodName ?? $proceedingJoinPoint->methodName;

            throw new HandlerTimeoutException(sprintf(
                'Handler "%s::%s" timed out after %.3f seconds.',
                $className,
                $methodName,
                $timeout
            ));
        }

        $resultChannel->close();
        $token->close();

        if (! $response['ok']) {
            throw $response['exception'];
        }

        return $response['result'];
    }
}
