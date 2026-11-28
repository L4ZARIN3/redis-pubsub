<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Discovery;

enum HandlerType: string
{
    case Message = 'message';
    case Pattern = 'pattern';
    case Reconnect = 'reconnect';
    case Disconnect = 'disconnect';
}
