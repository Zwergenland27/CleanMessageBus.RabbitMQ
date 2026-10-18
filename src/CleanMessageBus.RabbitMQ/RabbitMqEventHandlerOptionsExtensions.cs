using CleanMessageBus.Hosting;
using CleanMessageBus.RabbitMQ.Internals;

namespace CleanMessageBus.RabbitMQ;

/// <summary>
/// RabbitMQ-specific handler options.
/// </summary>
public static class RabbitMqEventHandlerOptionsExtensions
{
    /// <summary>
    /// Only one consumer of the handler queue receives messages at a time, across all application instances;
    /// the others take over if it disconnects. Use it for strictly serial processing across instances.
    /// Changing this for an existing queue requires deleting the queue first.
    /// </summary>
    public static EventHandlerOptions UseSingleActiveConsumer(this EventHandlerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.Properties[RabbitMqTopology.SingleActiveConsumerProperty] = true;
        return options;
    }
}