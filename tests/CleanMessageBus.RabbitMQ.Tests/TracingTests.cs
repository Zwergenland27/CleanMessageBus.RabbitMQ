using System.Diagnostics;
using CleanMessageBus.Hosting;
using CleanMessageBus.RabbitMQ.Tests.TestSupport;

namespace CleanMessageBus.RabbitMQ.Tests;

[Collection(RabbitMqCollection.Name)]
public sealed class TracingTests(RabbitMqBrokerFixture broker) : BrokerTestBase(broker)
{
    [Fact]
    public async Task PublishDomainEventAsync_ShouldContinueTraceInHandler_WhenMessageIsConsumed()
    {
        using var collector = new ActivityCollector();
        var traces = new Recorder<ActivityTraceId?>();
        var application = await StartApplicationAsync(map: h => h.MapDomainEventHandler<OrderPlaced>(
            (OrderPlaced _) => traces.Add(Activity.Current?.TraceId)));

        var traceId = await PublishWithinActivityAsync(() => application.Publisher.PublishDomainEventAsync(new OrderPlaced(Guid.NewGuid())));

        Assert.Equal(new ActivityTraceId?[] { traceId }, await traces.WaitForAsync(1));
        await AssertConsumerSpanAsync(collector, traceId, "OrderPlacedHandler");
    }

    [Fact]
    public async Task PublishIntegrationEventAsync_ShouldContinueTraceInOtherApplication_WhenMessageIsConsumed()
    {
        using var collector = new ActivityCollector();
        var traces = new Recorder<ActivityTraceId?>();
        var publisher = await StartApplicationAsync();
        await StartApplicationAsync(map: h => h.MapIntegrationEventHandler<PaymentReceived>(
            publisher.Application,
            (PaymentReceived _) => traces.Add(Activity.Current?.TraceId)));

        var traceId = await PublishWithinActivityAsync(() => publisher.Publisher.PublishIntegrationEventAsync(new PaymentReceived(Guid.NewGuid())));

        Assert.Equal(new ActivityTraceId?[] { traceId }, await traces.WaitForAsync(1));
        await AssertConsumerSpanAsync(collector, traceId, "PaymentReceivedHandler");
    }

    private static async Task<ActivityTraceId> PublishWithinActivityAsync(Func<ValueTask> publish)
    {
        using var root = ActivityCollector.TestSource.StartActivity("test-root")!;
        await publish();
        return root.TraceId;
    }

    private static async Task AssertConsumerSpanAsync(ActivityCollector collector, ActivityTraceId traceId, string handlerName)
    {
        // The handler runs inside the consumer span, which is only stopped after the handler has returned.
        await Eventually.AssertAsync(
            () => collector.StoppedInTrace(traceId).Any(a => a.Kind == ActivityKind.Consumer),
            "the consumer span should be stopped");

        var spans = collector.StoppedInTrace(traceId);
        var producer = Assert.Single(spans, a => a.Kind == ActivityKind.Producer);
        var consumer = Assert.Single(spans, a => a.Kind == ActivityKind.Consumer);
        Assert.Equal(producer.SpanId, consumer.ParentSpanId);
        Assert.Equal("rabbitmq", consumer.GetTagItem("messaging.system"));
        Assert.Equal(handlerName, consumer.GetTagItem("messaging.consumer.group.name"));
    }
}