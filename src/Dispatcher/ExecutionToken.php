<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Dispatcher;

use Hyperf\Coroutine\Coroutine;
use Hyperf\Engine\Channel;

final class ExecutionToken
{
    private bool $cancelled = false;

    /** @var ?Channel<bool> */
    private ?Channel $cancelChannel = null;

    public function __construct()
    {
        if (Coroutine::inCoroutine()) {
            $this->cancelChannel = new Channel(1);
        }
    }

    public function cancel(): void
    {
        $this->cancelled = true;
        $this->cancelChannel?->close();
    }

    public function close(): void
    {
        $this->cancelChannel?->close();
    }

    public function isCancelled(): bool
    {
        return $this->cancelled;
    }

    public function sleep(float $seconds): bool
    {
        if ($this->cancelled) {
            return false;
        }

        if ($seconds <= 0.0) {
            return true;
        }

        if ($this->cancelChannel !== null && Coroutine::inCoroutine()) {
            $this->cancelChannel->pop($seconds);

            return ! $this->cancelChannel->isClosing();
        }

        Coroutine::sleep($seconds);

        return true;
    }
}
