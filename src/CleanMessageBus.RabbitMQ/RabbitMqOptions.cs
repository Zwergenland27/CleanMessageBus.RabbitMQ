using RabbitMQ.Client;

namespace CleanMessageBus.RabbitMQ;

/// <summary>
/// Options of the RabbitMQ transport.
/// </summary>
public sealed class RabbitMqOptions
{
    /// <summary>
    /// AMQP URI, e.g. <c>amqp://user:password@host:5672/vhost</c>.
    /// </summary>
    public string ConnectionString { get; set; } = "amqp://guest:guest@localhost:5672/";

    /// <summary>
    /// Type of handler and error queues. Defaults to <see cref="RabbitMqQueueType.Quorum"/>.
    /// Changing it for existing queues requires deleting them first.
    /// </summary>
    public RabbitMqQueueType QueueType { get; set; } = RabbitMqQueueType.Quorum;

    /// <summary>
    /// Optional hook to adjust the connection factory (TLS, heartbeats, timeouts, ...).
    /// </summary>
    public Action<ConnectionFactory>? ConfigureConnectionFactory { get; set; }

    internal ConnectionFactory CreateConnectionFactory()
    {
        if (!Uri.TryCreate(ConnectionString, UriKind.Absolute, out var uri))
        {
            throw new InvalidOperationException($"The RabbitMQ connection string '{ConnectionString}' is not a valid URI.");
        }

        var factory = new ConnectionFactory
        {
            Uri = uri,
            AutomaticRecoveryEnabled = true,
            TopologyRecoveryEnabled = true,
        };

        ConfigureConnectionFactory?.Invoke(factory);
        return factory;
    }
}