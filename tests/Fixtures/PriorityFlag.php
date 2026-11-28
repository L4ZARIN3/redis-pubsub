<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Fixtures;

enum PriorityFlag
{
    public const string FOO = 'bar';
    public const int NUMERIC = 42;
    public const self ALIAS = self::Normal;

    case Normal;
    case High;
}
