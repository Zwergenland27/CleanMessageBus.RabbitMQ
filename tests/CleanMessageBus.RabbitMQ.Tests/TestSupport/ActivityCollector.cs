using System.Collections.Concurrent;
using System.Diagnostics;
using CleanMessageBus.Abstractions;

namespace CleanMessageBus.RabbitMQ.Tests.TestSupport;

internal sealed class ActivityCollector : IDisposable
{
    private const string TestSourceName = "CleanMessageBus.RabbitMQ.Tests";

    public static readonly ActivitySource TestSource = new(TestSourceName);

    private readonly ConcurrentQueue<Activity> _stopped = new();
    private readonly ActivityListener _listener;

    public ActivityCollector()
    {
        _listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name is CleanMessageBusDiagnostics.SourceName or TestSourceName,
            Sample = (ref _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => _stopped.Enqueue(activity),
        };

        ActivitySource.AddActivityListener(_listener);
    }

    public IReadOnlyList<Activity> StoppedInTrace(ActivityTraceId traceId) =>
        _stopped.Where(activity => activity.TraceId == traceId).ToArray();

    public void Dispose() => _listener.Dispose();
}