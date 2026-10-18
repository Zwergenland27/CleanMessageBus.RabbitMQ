namespace CleanMessageBus.RabbitMQ;

/// <summary>
/// RabbitMQ queue types.
/// </summary>
public enum RabbitMqQueueType
{
    /// <summary>
    /// Replicated quorum queue (recommended).
    /// </summary>
    Quorum,

    /// <summary>
    /// Classic queue.
    /// </summary>
    Classic,
}