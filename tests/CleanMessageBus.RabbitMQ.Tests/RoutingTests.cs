using CleanMessageBus.Abstractions;
using CleanMessageBus.Hosting;
using CleanMessageBus.RabbitMQ.Tests.TestSupport;

namespace CleanMessageBus.RabbitMQ.Tests;

/// <summary>
/// Delivery and routing of domain and integration events. Both kinds are tested the same way:
/// metadata, routing by event name, isolation between applications and fan-out.
/// </summary>
[Collection(RabbitMqCollection.Name)]
public sealed class RoutingTests(RabbitMqBrokerFixture broker) : BrokerTestBase(broker)
{
    [Fact]
    public async Task PublishDomainEventAsync_ShouldDeliverEventAndMetadata_WhenHandlerIsMapped()
    {
        var received = new Recorder<Received<OrderPlaced>>();
        var application = await StartApplicationAsync(map: h => h.MapDomainEventHandler<OrderPlaced>(
            (OrderPlaced e, EventContext context) => received.Add(new(e, context))));
        var @event = new OrderPlaced(Guid.NewGuid());
        var options = NewPublishOptions();

        await application.Publisher.PublishDomainEventAsync(@event, options);

        var delivery = Assert.Single(await received.WaitForAsync(1));
        Assert.Equal(@event, delivery.Event);
        AssertMetadata(delivery.Context, options, "OrderPlaced", EventKind.Domain, application.Application, "OrderPlacedHandler");
    }

    [Fact]
    public async Task PublishIntegrationEventAsync_ShouldDeliverEventAndMetadata_WhenOtherApplicationSubscribed()
    {
        var publisher = await StartApplicationAsync();
        var received = new Recorder<Received<PaymentReceived>>();
        await StartApplicationAsync(map: h => h.MapIntegrationEventHandler<PaymentReceived>(
            publisher.Application,
            (PaymentReceived e, EventContext context) => received.Add(new(e, context))));
        var @event = new PaymentReceived(Guid.NewGuid());
        var options = NewPublishOptions();

        await publisher.Publisher.PublishIntegrationEventAsync(@event, options);

        var delivery = Assert.Single(await received.WaitForAsync(1));
        Assert.Equal(@event, delivery.Event);
        AssertMetadata(delivery.Context, options, "PaymentReceived", EventKind.Integration, publisher.Application, "PaymentReceivedHandler");
    }

    [Fact]
    public async Task PublishDomainEventAsync_ShouldRouteByEventName_WhenEventsShareTheExchange()
    {
        var placed = new Recorder<OrderPlaced>();
        var cancelled = new Recorder<OrderCancelled>();
        var application = await StartApplicationAsync(map: h =>
        {
            h.MapDomainEventHandler<OrderPlaced>((OrderPlaced e) => placed.Add(e));
            h.MapDomainEventHandler<OrderCancelled>((OrderCancelled e) => cancelled.Add(e));
        });
        var placed1 = new OrderPlaced(Guid.NewGuid());
        var cancelled1 = new OrderCancelled(Guid.NewGuid(), "first");
        var placed2 = new OrderPlaced(Guid.NewGuid());
        var cancelled2 = new OrderCancelled(Guid.NewGuid(), "second");

        await application.Publisher.PublishDomainEventAsync(placed1);
        await application.Publisher.PublishDomainEventAsync(cancelled1);
        await application.Publisher.PublishDomainEventAsync(placed2);
        await application.Publisher.PublishDomainEventAsync(cancelled2);

        Assert.Equal(new[] { placed1, placed2 }, await placed.WaitForAsync(2));
        Assert.Equal(new[] { cancelled1, cancelled2 }, await cancelled.WaitForAsync(2));
    }

    [Fact]
    public async Task PublishIntegrationEventAsync_ShouldRouteByEventName_WhenEventsShareTheExchange()
    {
        var publisher = await StartApplicationAsync();
        var received = new Recorder<PaymentReceived>();
        var refunded = new Recorder<PaymentRefunded>();
        await StartApplicationAsync(map: h =>
        {
            h.MapIntegrationEventHandler<PaymentReceived>(publisher.Application, (PaymentReceived e) => received.Add(e));
            h.MapIntegrationEventHandler<PaymentRefunded>(publisher.Application, (PaymentRefunded e) => refunded.Add(e));
        });
        var received1 = new PaymentReceived(Guid.NewGuid());
        var refunded1 = new PaymentRefunded(Guid.NewGuid(), 10m);
        var received2 = new PaymentReceived(Guid.NewGuid());
        var refunded2 = new PaymentRefunded(Guid.NewGuid(), 20m);

        await publisher.Publisher.PublishIntegrationEventAsync(received1);
        await publisher.Publisher.PublishIntegrationEventAsync(refunded1);
        await publisher.Publisher.PublishIntegrationEventAsync(received2);
        await publisher.Publisher.PublishIntegrationEventAsync(refunded2);

        Assert.Equal(new[] { received1, received2 }, await received.WaitForAsync(2));
        Assert.Equal(new[] { refunded1, refunded2 }, await refunded.WaitForAsync(2));
    }

    [Fact]
    public async Task PublishDomainEventAsync_ShouldOnlyReachPublishingApplication_WhenOtherApplicationHandlesSameEventName()
    {
        var receivedByFirst = new Recorder<OrderPlaced>();
        var receivedBySecond = new Recorder<OrderPlaced>();
        var first = await StartApplicationAsync(map: h => h.MapDomainEventHandler<OrderPlaced>((OrderPlaced e) => receivedByFirst.Add(e)));
        var second = await StartApplicationAsync(map: h => h.MapDomainEventHandler<OrderPlaced>((OrderPlaced e) => receivedBySecond.Add(e)));
        var fromFirst = new OrderPlaced(Guid.NewGuid());
        var fromSecond = new OrderPlaced(Guid.NewGuid());
        var markerForFirst = new OrderPlaced(Guid.NewGuid());

        await first.Publisher.PublishDomainEventAsync(fromFirst);
        await second.Publisher.PublishDomainEventAsync(fromSecond);
        await first.Publisher.PublishDomainEventAsync(markerForFirst);

        Assert.Equal(new[] { fromFirst, markerForFirst }, await receivedByFirst.WaitForAsync(2));
        Assert.Equal(new[] { fromSecond }, await receivedBySecond.WaitForAsync(1));
    }

    [Fact]
    public async Task PublishIntegrationEventAsync_ShouldOnlyReachSubscribersOfSourceApplication_WhenOtherApplicationPublishesSameEventName()
    {
        var subscribedSource = await StartApplicationAsync();
        var otherSource = await StartApplicationAsync();
        var received = new Recorder<PaymentReceived>();
        await StartApplicationAsync(map: h => h.MapIntegrationEventHandler<PaymentReceived>(
            subscribedSource.Application,
            (PaymentReceived e) => received.Add(e)));
        var fromOtherSource = new PaymentReceived(Guid.NewGuid());
        var fromSubscribedSource = new PaymentReceived(Guid.NewGuid());

        await otherSource.Publisher.PublishIntegrationEventAsync(fromOtherSource);
        await subscribedSource.Publisher.PublishIntegrationEventAsync(fromSubscribedSource);

        Assert.Equal(new[] { fromSubscribedSource }, await received.WaitForAsync(1));
    }

    [Fact]
    public async Task PublishDomainEventAsync_ShouldReachEveryHandler_WhenSeveralHandlersAreMapped()
    {
        var first = new Recorder<OrderPlaced>();
        var second = new Recorder<OrderPlaced>();
        var application = await StartApplicationAsync(map: h =>
        {
            h.MapDomainEventHandler<OrderPlaced>((OrderPlaced e) => first.Add(e), o => o.Name = "FirstHandler");
            h.MapDomainEventHandler<OrderPlaced>((OrderPlaced e) => second.Add(e), o => o.Name = "SecondHandler");
        });
        var @event = new OrderPlaced(Guid.NewGuid());

        await application.Publisher.PublishDomainEventAsync(@event);

        Assert.Equal(new[] { @event }, await first.WaitForAsync(1));
        Assert.Equal(new[] { @event }, await second.WaitForAsync(1));
    }

    [Fact]
    public async Task PublishIntegrationEventAsync_ShouldReachEverySubscribedApplication_WhenSeveralApplicationsSubscribed()
    {
        var publisher = await StartApplicationAsync();
        var first = new Recorder<PaymentReceived>();
        var second = new Recorder<PaymentReceived>();
        await StartApplicationAsync(map: h => h.MapIntegrationEventHandler<PaymentReceived>(
            publisher.Application, (PaymentReceived e) => first.Add(e)));
        await StartApplicationAsync(map: h => h.MapIntegrationEventHandler<PaymentReceived>(
            publisher.Application, (PaymentReceived e) => second.Add(e)));
        var @event = new PaymentReceived(Guid.NewGuid());

        await publisher.Publisher.PublishIntegrationEventAsync(@event);

        Assert.Equal(new[] { @event }, await first.WaitForAsync(1));
        Assert.Equal(new[] { @event }, await second.WaitForAsync(1));
    }

    private static void AssertMetadata(
        EventContext context,
        PublishOptions options,
        string eventName,
        EventKind kind,
        string sourceApplication,
        string handlerName)
    {
        Assert.Equal(options.MessageId, context.MessageId);
        Assert.Equal(options.Timestamp, context.Envelope.Timestamp);
        Assert.Equal(eventName, context.Envelope.EventName);
        Assert.Equal(kind, context.Envelope.Kind);
        Assert.Equal(sourceApplication, context.Envelope.SourceApplication);
        Assert.Equal("application/json", context.Envelope.ContentType);
        Assert.Equal(handlerName, context.Handler.Name);
        Assert.Equal(1, context.Delivery.Attempt);
    }
}