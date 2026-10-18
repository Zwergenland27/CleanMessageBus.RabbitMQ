using System.Globalization;
using CleanMessageBus.Abstractions;
using RabbitMQ.Client;

namespace CleanMessageBus.RabbitMQ.Internals;

/// <summary>
/// Declares exchanges, queues and bindings. All declarations are idempotent.
/// </summary>
internal static class RabbitMqTopology
{
    public const string SingleActiveConsumerProperty = "rabbitmq.single-active-consumer";

    /// <summary>
    /// Exchange of an application for the given event kind. Both exchanges are topic exchanges.
    /// </summary>
    public static string ExchangeOf(EventKind kind, string application) =>
        kind == EventKind.Domain
            ? RabbitMqNames.DomainExchange(application)
            : RabbitMqNames.IntegrationExchange(application);

    /// <summary>
    /// Declares the domain and the integration exchange of <paramref name="application"/>.
    /// </summary>
    public static async Task DeclareApplicationExchangesAsync(
        IChannel channel,
        string application,
        CancellationToken cancellationToken)
    {
        await DeclareExchangeAsync(channel, RabbitMqNames.DomainExchange(application), cancellationToken).ConfigureAwait(false);
        await DeclareExchangeAsync(channel, RabbitMqNames.IntegrationExchange(application), cancellationToken).ConfigureAwait(false);
    }

    public static async Task DeclareHandlerAsync(
        IChannel channel,
        string application,
        EventHandlerDescriptor handler,
        RabbitMqQueueType queueType,
        CancellationToken cancellationToken)
    {
        var queue = RabbitMqNames.HandlerQueue(application, handler.Name);
        var errorQueue = RabbitMqNames.ErrorQueue(queue);

        await channel.QueueDeclareAsync(
            errorQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: QueueArguments(queueType),
            cancellationToken: cancellationToken).ConfigureAwait(false);

        // Messages rejected without requeue (or exceeding a quorum queue's delivery limit) end up in the error queue too.
        var arguments = QueueArguments(queueType);
        arguments["x-dead-letter-exchange"] = string.Empty;
        arguments["x-dead-letter-routing-key"] = errorQueue;
        if (handler.Properties.TryGetValue(SingleActiveConsumerProperty, out var singleActiveConsumer) && singleActiveConsumer is true)
        {
            arguments["x-single-active-consumer"] = true;
        }

        await channel.QueueDeclareAsync(
            queue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: arguments,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        // The source exchange is declared here too, so it does not matter whether publisher or consumer starts first.
        var exchange = ExchangeOf(handler.Kind, handler.SourceApplication);
        await DeclareExchangeAsync(channel, exchange, cancellationToken).ConfigureAwait(false);
        await channel.QueueBindAsync(queue, exchange, handler.EventName, cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    private static Task DeclareExchangeAsync(IChannel channel, string exchange, CancellationToken cancellationToken) =>
        channel.ExchangeDeclareAsync(exchange, ExchangeType.Topic, durable: true, autoDelete: false, cancellationToken: cancellationToken);

    /// <summary>
    /// Declares the delay queue of a level. Expired messages are dead-lettered through the default exchange
    /// using their original routing key, which is the name of the handler queue.
    /// </summary>
    public static async Task DeclareDelayLevelAsync(
        IChannel channel,
        string application,
        TimeSpan level,
        CancellationToken cancellationToken)
    {
        var exchange = RabbitMqNames.DelayExchange(application);
        var queue = RabbitMqNames.DelayQueue(application, level);

        await channel
            .ExchangeDeclareAsync(exchange, ExchangeType.Headers, durable: true, autoDelete: false, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        await channel.QueueDeclareAsync(
            queue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "classic",
                ["x-message-ttl"] = (long)level.TotalMilliseconds,
                ["x-dead-letter-exchange"] = string.Empty,
            },
            cancellationToken: cancellationToken).ConfigureAwait(false);

        await channel.QueueBindAsync(
            queue,
            exchange,
            routingKey: string.Empty,
            arguments: new Dictionary<string, object?>
            {
                ["x-match"] = "all",
                [RabbitMqHeaders.Delay] = DelayHeaderValue(level),
            },
            cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    public static string DelayHeaderValue(TimeSpan level) =>
        ((long)level.TotalMilliseconds).ToString(CultureInfo.InvariantCulture);

    private static Dictionary<string, object?> QueueArguments(RabbitMqQueueType queueType) => new()
    {
        ["x-queue-type"] = queueType == RabbitMqQueueType.Quorum ? "quorum" : "classic",
    };
}