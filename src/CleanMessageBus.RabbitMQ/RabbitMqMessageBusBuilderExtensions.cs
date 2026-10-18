using CleanMessageBus.Hosting;
using Microsoft.Extensions.DependencyInjection;

namespace CleanMessageBus.RabbitMQ;

/// <summary>
/// Registers the RabbitMQ transport.
/// </summary>
public static class RabbitMqMessageBusBuilderExtensions
{
    /// <summary>
    /// Uses RabbitMQ as transport of the message bus.
    /// </summary>
    public static MessageBusBuilder UseRabbitMq(this MessageBusBuilder bus, Action<RabbitMqOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(bus);

        var options = new RabbitMqOptions();
        configure?.Invoke(options);

        // Validates the connection string now instead of at startup.
        _ = options.CreateConnectionFactory();

        bus.Services.AddSingleton(options);
        return bus.UseTransport<RabbitMqTransport>();
    }
}