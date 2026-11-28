<?php

declare(strict_types=1);

use function Hyperf\Support\env;

return [
    'default' => 'default',

    'connections' => [
        'default' => [
            'host' => env('REDIS_PUBSUB_HOST', '127.0.0.1'),
            'port' => (int) env('REDIS_PUBSUB_PORT', 6379),
            'password' => env('REDIS_PUBSUB_PASSWORD'),
            'database' => (int) env('REDIS_PUBSUB_DATABASE', 0),
            'timeout' => 5.0,
            'read_timeout' => -1,
            'publish_pool' => 'default',
        ],
    ],

    'consumer' => [
        'enabled' => true,
        'enabled_groups' => ['*'],
        'reconnect' => true,
        'reconnect_interval' => 3,
        'max_reconnect_attempts' => 0,
    ],

    'idempotency' => [
        'prefix' => 'redis_pubsub:idemp:',
    ],
];
