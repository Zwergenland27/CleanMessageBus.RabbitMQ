using System.Globalization;

namespace CleanMessageBus.RabbitMQ;

/// <summary>
/// Names of all exchanges and queues created by the transport.
/// </summary>
/// <remarks>
/// <list type="bullet">
/// <item>Domain events: topic exchange <c>{application}.domain</c>, routing key = event name.</item>
/// <item>Integration events: topic exchange <c>{application}.integration</c>, routing key = event name.</item>
/// <item>Handler queue: <c>{application}.{handlerName}</c> of the consuming application, with error queue <c>{queue}.error</c>.</item>
/// <item>Delayed retries: headers exchange <c>{application}.delay</c> with one queue per delay level <c>{application}.delay.{ms}ms</c>.</item>
/// </list>
/// </remarks>
public static class RabbitMqNames
{
    /// <summary>
    /// Exchange receiving all domain events of <paramref name="application"/>.
    /// </summary>
    public static string DomainExchange(string application) => $"{application}.domain";

    /// <summary>
    /// Exchange receiving all integration events of <paramref name="application"/>.
    /// </summary>
    public static string IntegrationExchange(string application) => $"{application}.integration";

    /// <summary>
    /// Queue of a handler of the consuming <paramref name="application"/>.
    /// </summary>
    public static string HandlerQueue(string application, string handlerName) => $"{application}.{handlerName}";

    /// <summary>
    /// Dead-letter queue of a handler queue.
    /// </summary>
    public static string ErrorQueue(string handlerQueue) => $"{handlerQueue}.error";

    /// <summary>
    /// Exchange routing retries of <paramref name="application"/> into the delay queues.
    /// </summary>
    public static string DelayExchange(string application) => $"{application}.delay";

    /// <summary>
    /// Queue holding retries of <paramref name="application"/> for the given delay level.
    /// </summary>
    public static string DelayQueue(string application, TimeSpan level) =>
        $"{application}.delay.{((long)level.TotalMilliseconds).ToString(CultureInfo.InvariantCulture)}ms";
}