using System.Diagnostics;
using CleanMessageBus.Hosting;

namespace CleanMessageBus.RabbitMQ.Tests.TestSupport;

/// <summary>
/// A received event with its metadata and the time it arrived.
/// </summary>
public sealed record Received<TEvent>(TEvent Event, EventContext Context)
{
    public long ReceivedAt { get; } = Stopwatch.GetTimestamp();
}