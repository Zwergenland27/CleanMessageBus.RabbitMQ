using CleanMessageBus.RabbitMQ.Internals;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace CleanMessageBus.RabbitMQ.Tests.TestSupport;

/// <summary>
/// Direct broker access to inspect and clean up the topology created by the tests.
/// </summary>
internal sealed class BrokerClient : IAsyncDisposable
{
    private readonly IConnection _connection;

    private BrokerClient(IConnection connection) => _connection = connection;

    public static async Task<BrokerClient> ConnectAsync(string connectionString)
    {
        var factory = new ConnectionFactory { Uri = new Uri(connectionString) };
        return new BrokerClient(await factory.CreateConnectionAsync("cmb-test-inspector"));
    }

    public async Task<QueueDeclareOk?> InspectQueueAsync(string queue)
    {
        await using var channel = await _connection.CreateChannelAsync();
        try
        {
            return await channel.QueueDeclarePassiveAsync(queue);
        }
        catch (OperationInterruptedException)
        {
            return null;
        }
    }

    public async Task<bool> ExchangeExistsAsync(string exchange)
    {
        await using var channel = await _connection.CreateChannelAsync();
        try
        {
            await channel.ExchangeDeclarePassiveAsync(exchange);
            return true;
        }
        catch (OperationInterruptedException)
        {
            return false;
        }
    }

    public async Task<uint> CountReadyMessagesAsync(string queue) =>
        (await InspectQueueAsync(queue))?.MessageCount ?? 0;

    /// <summary>
    /// Waits until the broker reports the number of ready (not delivered) messages of a queue.
    /// </summary>
    public Task WaitForReadyMessagesAsync(string queue, uint count) =>
        Eventually.AssertAsync(
            async () => await CountReadyMessagesAsync(queue) == count,
            $"queue {queue} should contain {count} ready message(s)");

    /// <summary>
    /// Takes the next message of a queue (acknowledged), waiting until one arrives.
    /// </summary>
    public async Task<BasicGetResult> TakeMessageAsync(string queue)
    {
        BasicGetResult? message = null;
        await Eventually.AssertAsync(
            async () => (message = await GetAsync(queue)) is not null,
            $"a message should arrive in queue {queue}");
        return message!;
    }

    /// <summary>
    /// Takes the next message of a queue and rejects it without requeueing.
    /// </summary>
    public async Task RejectNextMessageAsync(string queue)
    {
        await using var channel = await _connection.CreateChannelAsync();
        BasicGetResult? message = null;
        await Eventually.AssertAsync(
            async () => (message = await channel.BasicGetAsync(queue, autoAck: false)) is not null,
            $"a message should arrive in queue {queue}");
        await channel.BasicNackAsync(message!.DeliveryTag, multiple: false, requeue: false);
    }

    public async Task PublishAsync(string exchange, string routingKey, BasicProperties properties, byte[] body)
    {
        await using var channel = await _connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true));
        await channel.BasicPublishAsync(exchange, routingKey, mandatory: false, properties, body);
    }

    /// <summary>
    /// Removes everything the transport may have declared for an application.
    /// </summary>
    public async Task DeleteTopologyAsync(string application, IEnumerable<string> handlerNames)
    {
        var queues = new List<string>();
        foreach (var handlerName in handlerNames)
        {
            var queue = RabbitMqNames.HandlerQueue(application, handlerName);
            queues.Add(queue);
            queues.Add(RabbitMqNames.ErrorQueue(queue));
        }

        queues.AddRange(DelayLevels.All.Select(level => RabbitMqNames.DelayQueue(application, level)));

        foreach (var queue in queues)
        {
            await IgnoreErrorsAsync(channel => channel.QueueDeleteAsync(queue, ifUnused: false, ifEmpty: false));
        }

        foreach (var exchange in new[]
                 {
                     RabbitMqNames.DomainExchange(application),
                     RabbitMqNames.IntegrationExchange(application),
                     RabbitMqNames.DelayExchange(application),
                 })
        {
            await IgnoreErrorsAsync(channel => channel.ExchangeDeleteAsync(exchange));
        }
    }

    public ValueTask DisposeAsync() => _connection.DisposeAsync();

    private async Task<BasicGetResult?> GetAsync(string queue)
    {
        await using var channel = await _connection.CreateChannelAsync();
        return await channel.BasicGetAsync(queue, autoAck: true);
    }

    private async Task IgnoreErrorsAsync(Func<IChannel, Task> action)
    {
        try
        {
            await using var channel = await _connection.CreateChannelAsync();
            await action(channel);
        }
        catch (OperationInterruptedException)
        {
        }
    }
}