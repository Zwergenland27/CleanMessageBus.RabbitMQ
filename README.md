# CleanMessageBus.RabbitMQ

RabbitMQ transport for CleanMessageBus (RabbitMQ.Client 7, fully async).

```csharp
builder.Services.AddCleanMessageBus(bus =>
{
    bus.ApplicationName = "dbetter";
    bus.UseRabbitMq(o =>
    {
        o.ConnectionString = builder.Configuration.GetConnectionString("rabbitmq")!;
        o.QueueType = RabbitMqQueueType.Quorum; // default
    });
});

var app = builder.Build();

app.MapIntegrationEventHandler<FormationUpdated>(
    "formation-service",
    (FormationUpdated e, IDbApi api, CancellationToken ct) => api.FetchAsync(e.TrainNumber, ct),
    o =>
    {
        o.PrefetchCount = 1;           // fetch the next message only when the previous one is done
        o.UseSingleActiveConsumer();   // optional: only one instance consumes at a time
    });
```

## Topology

| Purpose | Name | Type |
| --- | --- | --- |
| Domain events of an application | `{application}.domain` | topic exchange, routing key = event name |
| Integration events of an application | `{application}.integration` | topic exchange, routing key = event name |
| Handler queue (consuming application) | `{application}.{handlerName}` | quorum/classic queue |
| Dead letters of a handler | `{application}.{handlerName}.error` | quorum/classic queue |
| Delayed retries | `{application}.delay` → `{application}.delay.{ms}ms` | headers exchange, classic queues with TTL |

Every application has exactly these two event exchanges. They are declared when the transport starts and when the
publish channel is created, so publishing works before the transport has started and event types never need to be
registered. A consumer also declares the exchange of the source application it binds to, so it does not matter
which application starts first. Handler and error queues are declared when the host starts.
`RabbitMqNames` exposes all names.

Note that a message published before any handler queue is bound to its exchange is dropped by RabbitMQ;
start the consuming application at least once before relying on its subscription.

## Consuming

Every handler gets its own channel with a consumer dispatch concurrency of 1, so messages of a handler are
processed one after another. `PrefetchCount` is passed to `basic.qos` and limits the unacknowledged messages
fetched by an instance; with `1`, all other messages stay in the broker for other instances.
`UseSingleActiveConsumer()` sets `x-single-active-consumer` on the queue for strictly serial processing across instances.

Changing queue arguments (queue type, single active consumer) of an existing queue makes the declaration fail
with `PRECONDITION_FAILED`; delete the queue first.

## Retries and dead letters

| Result from CleanMessageBus.Hosting | Transport action |
| --- | --- |
| succeeded | `basic.ack` |
| retry without delay | republish to the handler queue, then ack |
| retry with delay | republish via `{application}.delay` into the delay queue of the next delay level (1s, 2s, 5s, 10s, 30s, 1m, 2m, 5m, 10m, 30m, 1h, 2h, 6h, 12h, 24h), then ack; on expiry the message returns to the handler queue |
| dead letter | republish to `{queue}.error` with `cmb-failed-handler`, `cmb-error-reason`, `cmb-exception-*`, `cmb-attempt` headers, then ack |
| shutdown | `basic.nack` with requeue |

Retry delays are rounded up to the next delay level, so each application has at most one queue per level and no
message blocks another with a longer TTL. The attempt counter travels in the `cmb-attempt` header.
If republishing fails, the message is requeued (retry) or rejected (dead letter); the handler queue's
dead-letter configuration then moves it into the error queue without error details.

Processing is at-least-once: handlers should be idempotent.

## Connections

The transport uses one connection for consuming and one for publishing (with publisher confirms), named
`{application}-consumer` and `{application}-publisher`. Automatic connection and topology recovery of
RabbitMQ.Client is enabled. If the broker is unreachable at startup, the host still starts and the transport
start is retried in the background; `RabbitMqTransport.IsStarted` tells whether all consumers are running.

## Build & test

```bash
dotnet test
```

The integration tests start RabbitMQ via Testcontainers (Docker required). To use an existing broker instead,
set `CLEANMESSAGEBUS_RABBITMQ`, e.g. `amqp://guest:guest@localhost:5672/`. Each test uses its own application
name and removes its queues and exchanges afterwards.

For local development against unreleased versions of the other packages, see the README of
CleanMessageBus.Hosting (local NuGet feed).
