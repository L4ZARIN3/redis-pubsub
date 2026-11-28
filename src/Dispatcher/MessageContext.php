<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Dispatcher;

use Hyperf\Context\Context;
use HyperfRedisPubSub\Discovery\HandlerDefinition;

final class MessageContext
{
    public const string CONTEXT_KEY = 'redis_pubsub.message_context';

    public const string CORRELATION_ID_KEY = 'correlation_id';

    public const string MESSAGE_ID_KEY = 'message_id';

    public bool $filtered = false;

    public ?ExecutionToken $executionToken = null;

    /**
     * @param array<mixed> $payload
     */
    public function __construct(
        public readonly HandlerDefinition $handler,
        public readonly string $channel,
        public readonly ?string $pattern,
        public readonly string $connection,
        public readonly array $payload,
        public readonly string $rawPayload,
        public ?string $correlationId = null,
        public ?string $messageId = null,
    ) {
    }

    public static function current(): ?self
    {
        $context = Context::get(self::CONTEXT_KEY);

        return $context instanceof self ? $context : null;
    }
}
