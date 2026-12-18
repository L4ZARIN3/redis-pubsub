# Hyperf Redis Pub/Sub AOP (`l4zarin3/redis-pubsub`)

Camada declarativa de consumo, interceptação AOP e publicação sobre **Redis Pub/Sub** nativa para **Hyperf ^3.2** e **PHP ^8.4**, utilizando PHP Attributes nativos, corrotinas Swoole e `friendsofhyperf/redis-subscriber`.

---

## Requisitos

- **PHP** `^8.4`
- **Extensões PHP**: `ext-swoole`, `ext-redis`, `ext-json`
- **Hyperf** `^3.2` (`hyperf/di`, `hyperf/process`, `hyperf/redis`, `hyperf/config`, `hyperf/logger`, `hyperf/context`, `hyperf/coroutine`, `hyperf/coordinator`)
- **Motor de consumo**: `friendsofhyperf/redis-subscriber` `^3.2`

---

## Instalação

```bash
composer require l4zarin3/redis-pubsub
```

Publique o arquivo de configuração padrão:

```bash
php bin/hyperf.php vendor:publish l4zarin3/redis-pubsub
```

O comando criará `config/autoload/redis_pubsub.php`.

> **Descoberta automática:** O pacote registra `HyperfRedisPubSub\ConfigProvider` via `extra.hyperf.config` no `composer.json`, configurando automaticamente dependências, processo consumidor, Aspects AOP e paths de scan de anotações.

---

## Configuração (`config/autoload/redis_pubsub.php`)

```php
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
            'publish_pool' => 'default', // Pool do hyperf/redis usado por Publisher e IdempotencyAspect
        ],
    ],

    'consumer' => [
        'enabled' => true,
        'enabled_groups' => ['*'], // ['*'] = todos; ou lista: ['order-projections']
        'reconnect' => true,
        'reconnect_interval' => 3,
        'max_reconnect_attempts' => 0, // 0 = ilimitado
        'max_in_flight' => 1024, // 0 = ilimitado; teto de corrotinas de handlers concorrentes (backpressure)
        'drain_timeout' => 5.0, // espera máx. (s) por handlers in-flight no shutdown; <=0 = sem limite
    ],

    'idempotency' => [
        'prefix' => 'redis_pubsub:idemp:',
    ],
];
```

> **Nota:** Canais Redis Pub/Sub são globais por servidor Redis (não isolados por índice de database). A opção `publish_pool` aponta para um pool configurado em `config/autoload/redis.php`, garantindo que comandos `PUBLISH`, `SET` e `DEL` jamais reutilizem a conexão dedicada de `SUBSCRIBE`/`PSUBSCRIBE`.

---

## Uso

### 1. Declarando Subscribers com PHP Attributes

Os subscribers são descobertos automaticamente no boot via `AnnotationCollector` (zero varredura em runtime) e resolvidos via `ContainerInterface` com suporte completo ao proxy AOP do Hyperf.

```php
<?php

declare(strict_types=1);

namespace App\Subscriber;

use App\DTO\OrderCreatedEvent;
use App\Exception\InvalidOrderStateException;
use App\Service\NotificationService;
use App\Service\OrderProjectionService;
use HyperfRedisPubSub\Attribute\OnRedisDisconnect;
use HyperfRedisPubSub\Attribute\OnRedisMessage;
use HyperfRedisPubSub\Attribute\OnRedisPattern;
use HyperfRedisPubSub\Attribute\OnRedisReconnect;
use HyperfRedisPubSub\Attribute\RedisSubscriber;

#[RedisSubscriber(
    connection: 'default',
    prefix: 'orders:',
    group: 'order-projections',
    concurrent: true,
    retry: 3,
    retryDelayMs: 200,
    backoffMultiplier: 1.0,
    timeout: 5.0,
    deadLetterChannel: 'orders:dlq',
    log: true,
)]
class OrderEventsSubscriber
{
    public function __construct(
        private readonly OrderProjectionService $projectionService,
        private readonly NotificationService $notificationService,
    ) {
    }

    /** Canal resolvido: "orders:created" (prefix + channel) */
    #[OnRedisMessage(
        channel: 'created',
        idempotent: true,
        idempotencyKey: 'event_id',
        idempotencyTtl: 300,
        maxConcurrency: 20,
        ignoreExceptions: [InvalidOrderStateException::class],
    )]
    public function onOrderCreated(OrderCreatedEvent $event): void
    {
        $this->projectionService->project($event);
    }

    /** Filtro com dot-notation e sobrescrita de retry/backoff */
    #[OnRedisMessage(
        channel: 'status.changed',
        filter: ['new_status' => 'paid'],
        retry: 5,
        backoffMultiplier: 2.0,
    )]
    public function onOrderPaid(array $payload, string $channel): void
    {
        $this->notificationService->sendPaymentReceipt((int) $payload['order_id']);
    }

    /** Padrão resolvido: "orders:audit.*" */
    #[OnRedisPattern(pattern: 'audit.*', usePrefix: true, retry: 0)]
    public function onAnyOrderAudit(array $payload, string $channel, string $pattern): void
    {
    }

    #[OnRedisReconnect(delayMs: 500)]
    public function onReconnect(string $connection): void
    {
        $this->projectionService->resyncMissedWindow($connection);
    }

    #[OnRedisDisconnect]
    public function onDisconnect(string $connection): void
    {
    }
}
```

Classes que possuem métodos anotados com `#[OnRedisMessage]`, `#[OnRedisPattern]`, `#[OnRedisReconnect]` ou `#[OnRedisDisconnect]` também funcionam **sem** `#[RedisSubscriber]` na classe, assumindo os valores padrão.

Todos os Attributes de método suportam `Attribute::IS_REPEATABLE`, permitindo múltiplos canais, padrões ou hooks no mesmo método.

`concurrent` pode ser sobrescrito por método (ex.: `#[OnRedisMessage(channel: 'x', concurrent: false)]`); sem override, vale o `concurrent` da classe (default `true`).

---

### 2. Hidratação de DTOs

O `HandlerRegistry` compila o plano de hidratação no boot (zero `Reflection` por mensagem em runtime). É possível usar:

- **Inferência pelo type-hint** do primeiro parâmetro (`onOrderCreated(OrderCreatedEvent $event)`)
- **Configuração explícita** via `dto: OrderCreatedEvent::class`

Suporta construtores com propriedades `readonly`, propriedades públicas tipadas, `BackedEnum`, DTOs aninhados e conversão automática `snake_case` → `camelCase`.

---

### 3. Assinaturas suportadas

| Attribute | Assinaturas suportadas |
| --- | --- |
| `#[OnRedisMessage]` | `()` · `($payload)` · `($payload, string $channel)` · `($payload, string $channel, string $connection)` |
| `#[OnRedisPattern]` | `()` · `($payload)` · `($payload, string $channel)` · `($payload, string $channel, string $pattern)` · `($payload, string $channel, string $pattern, string $connection)` |
| `#[OnRedisReconnect]` | `()` · `(string $connection)` |
| `#[OnRedisDisconnect]` | `()` · `(string $connection)` |

---

### 4. Publicando mensagens (`PublisherInterface` / `RedisPubSub`)

Ambos `HyperfRedisPubSub\Contract\PublisherInterface` e a implementação concreta `HyperfRedisPubSub\Publisher\RedisPubSub` estão registrados no `ConfigProvider`:

```php
<?php

declare(strict_types=1);

namespace App\Service;

use HyperfRedisPubSub\Contract\PublisherInterface;

class OrderService
{
    public function __construct(
        private readonly PublisherInterface $pubsub,
    ) {
    }

    public function create(array $orderData): void
    {
        $this->pubsub->publish('orders:created', [
            'event_id' => $orderData['uuid'],
            'order_id' => $orderData['id'],
            'total' => $orderData['total'],
        ]);
    }
}
```

---

### 5. Pipeline AOP (Aspects)

Executados em ordem decrescente de prioridade:

1. `ObservabilityAspect` (`500`): injeta `correlation_id` e `message_id` em `Hyperf\Context\Context`, mede latência e emite logs estruturados quando `log: true`.
2. `PayloadAndFilterAspect` (`400`): avalia `filter` com dot-notation (aborta silenciosamente quando não corresponde) e hidrata o DTO.
3. `IdempotencyAspect` (`300`): deduplicação via `SET {prefix}{hash} 1 NX EX {ttl}` usando o `publish_pool`. Libera a chave automaticamente em exceções não-ignoradas.
4. `ConcurrencyAndTimeoutAspect` (`200`): controla `maxConcurrency` via semáforo `Swoole\Coroutine\Channel` e aplica `timeout` em corrotina isolada.
5. `RetryAndDeadLetterAspect` (`100`): retentativas com backoff exponencial via `Coroutine::sleep()`, respeita `ignoreExceptions` e publica envelope completo na `deadLetterChannel` (`original_channel`, `pattern`, `payload`, `exception_class`, `exception_message`, `attempts`, `failed_at`) ao esgotar as tentativas.

---

## 6. Concorrência, backpressure e modo de servidor

### `max_in_flight` (backpressure)

Handlers `concurrent: true` rodam em corrotinas separadas. Sem limite, uma rajada de mensagens
spawnava corrotinas ilimitadamente (verificado: 50 mensagens → 52 corrotinas vivas). O consumer
agora aplica um semáforo `consumer.max_in_flight` (default `1024`, `0` = ilimitado): antes de
spawnar cada handler concorrente ele adquire um slot; se saturado, bloqueia a entrada de novas
mensagens (backpressure), limitando memória. O shutdown continua responsivo (`stop()` fecha o canal).

> **Limitação do vendor:** o `friendsofhyperf/redis-subscriber` usa um buffer de mensagens de 100
> posições e **força disconnect se ficar cheio por 30s** (log `Message channel (...) is 30 seconds
> full, disconnected`). Sob overload sustentado além da capacidade, ainda pode haver
> disconnect+reconnect — e Redis Pub/Sub não replays mensagens perdidas. Mitigue com handlers
> rápidos, `maxConcurrency` por handler e monitorando esse log. `max_in_flight` limita o acúmulo
> de corrotinas, mas não elimina essa válvula do vendor.

### Trade-off do timeout (semântica intencional)

Quando um handler com `timeout` estoura, o slot de `maxConcurrency` é **liberado imediatamente**
para novas mensagens (favorece throughput/recuperação). A corrotina filha não é morta (Swoole não
mata corrotinas): o timeout é **cooperativo** via `ExecutionToken`, e o handler pode completar
efeitos colaterais depois do timeout. Custo aceito: a concorrência real pode exceder
`maxConcurrency` transitoriamente enquanto filhos órfãos terminam. Comportamento coberto por teste.

### Modo de servidor: `SWOOLE_BASE` e `SWOOLE_PROCESS`

O pacote é **independente do modo de servidor**. O consumo roda num custom process
(`RedisSubscriberProcess`, `AbstractProcess` com `enableCoroutine=true`), que tem contexto de
corrotinas próprio em qualquer modo. O pacote **não usa** `sendMessage`/`pipeMessage`/IPC
dependente de modo (verificado: zero ocorrências no `src/`). A concorrência é por corrotinas +
`Swoole\Coroutine\Channel`, não por pipes entre workers. Trocar `SWOOLE_BASE` ↔ `SWOOLE_PROCESS`
no serviço hospedeiro não altera o funcionamento do pacote.

---

## Testes e Análise Estática

```bash
composer test
composer analyse
```
