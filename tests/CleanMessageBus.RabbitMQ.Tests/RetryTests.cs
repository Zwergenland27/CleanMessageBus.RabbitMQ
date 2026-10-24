using System.Diagnostics;
using CleanMessageBus.Abstractions;
using CleanMessageBus.Hosting;
using CleanMessageBus.RabbitMQ.Tests.TestSupport;

namespace CleanMessageBus.RabbitMQ.Tests;

[Collection(RabbitMqCollection.Name)]
public class RetryTests(RabbitMqBrokerFixture broker): BrokerTestBase(broker)
{
    private static readonly TimeSpan MinimumDelay = TimeSpan.FromMilliseconds(900);

    [Fact]
    public async Task ReceiveAsync_ShouldRedeliverSameMessageWithNextAttempt_WhenRetryDelayIsZero()
    {
        var deliveries = new Recorder<Received<OrderPlaced>>();
        var application = await StartApplicationAsync(map: h => h.MapDomainEventHandler<OrderPlaced>(
            (OrderPlaced e, EventContext context) =>
            {
                deliveries.Add(new(e, context));
                if (context.Delivery.Attempt < 3)
                {
                    throw new InvalidOperationException("transient");
                }
            },
            o => o.RetryPolicy = RetryPolicy.Fixed(2, TimeSpan.Zero)));
        var @event = new OrderPlaced(Guid.NewGuid());
        var options = NewPublishOptions();

        await application.Publisher.PublishDomainEventAsync(@event, options);

        var received = await deliveries.WaitForAsync(3);
        Assert.Equal(new[] { 1, 2, 3 }, received.Select(d => d.Context.Delivery.Attempt).ToArray());
        Assert.All(received, d => Assert.Equal(@event, d.Event));
        Assert.All(received, d => Assert.Equal(options.MessageId, d.Context.MessageId));
        Assert.Equal(0u, await Client.CountReadyMessagesAsync(ErrorQueue(application.Application, "OrderPlacedHandler")));
    }

        [Fact]
    public async Task ReceiveAsync_ShouldRedeliverThroughDelayQueue_WhenRetryDelayIsPositive()
    {
        var deliveries = new Recorder<Received<OrderPlaced>>();
        var application = await StartApplicationAsync(map: h => h.MapDomainEventHandler<OrderPlaced>(
            (OrderPlaced e, EventContext context) =>
            {
                deliveries.Add(new(e, context));
                if (context.Delivery.Attempt == 1)
                {
                    throw new InvalidOperationException("transient");
                }
            },
            o => o.RetryPolicy = RetryPolicy.Fixed(1, TimeSpan.FromSeconds(1))));

        await application.Publisher.PublishDomainEventAsync(new OrderPlaced(Guid.NewGuid()));

        var received = await deliveries.WaitForAsync(2);
        Assert.Equal(new[] { 1, 2 }, received.Select(d => d.Context.Delivery.Attempt).ToArray());
        Assert.True(Stopwatch.GetElapsedTime(received[0].ReceivedAt, received[1].ReceivedAt) >= MinimumDelay);
        Assert.NotNull(await Client.InspectQueueAsync(RabbitMqNames.DelayQueue(application.Application, TimeSpan.FromSeconds(1))));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1_000)]
    public async Task ReceiveAsync_ShouldNotRedeliverToOtherHandlers_WhenOneHandlerRetries(int retryDelayMilliseconds)
    {
        var failing = new Recorder<int>();
        var other = new Recorder<OrderPlaced>();
        var application = await StartApplicationAsync(map: h =>
        {
            h.MapDomainEventHandler<OrderPlaced>(
                (OrderPlaced _, EventContext context) =>
                {
                    failing.Add(context.Delivery.Attempt);
                    if (context.Delivery.Attempt == 1)
                    {
                        throw new InvalidOperationException("transient");
                    }
                },
                o =>
                {
                    o.Name = "FailingHandler";
                    o.RetryPolicy = RetryPolicy.Fixed(1, TimeSpan.FromMilliseconds(retryDelayMilliseconds));
                });
            h.MapDomainEventHandler<OrderPlaced>((OrderPlaced e) => other.Add(e), o => o.Name = "OtherHandler");
        });
        var @event = new OrderPlaced(Guid.NewGuid());
        var marker = new OrderPlaced(Guid.NewGuid());

        await application.Publisher.PublishDomainEventAsync(@event);
        await failing.WaitForAsync(2);
        await application.Publisher.PublishDomainEventAsync(marker);

        // The retry was routed before the second attempt; had it reached the other handler, it would precede the marker.
        Assert.Equal(new[] { @event, marker }, await other.WaitForAsync(2));
    }

    [Fact]
    public async Task ReceiveAsync_ShouldRedeliverWithSameAttemptAfterDelay_WhenHandlerThrowsRetryAfterException()
    {
        var deliveries = new Recorder<Received<OrderPlaced>>();
        var application = await StartApplicationAsync(map: h => h.MapDomainEventHandler<OrderPlaced>(
            (OrderPlaced e, EventContext context) =>
            {
                deliveries.Add(new(e, context));
                if (deliveries.Items.Count == 1)
                {
                    throw new RetryAfterException(TimeSpan.FromSeconds(1));
                }
            }));

        await application.Publisher.PublishDomainEventAsync(new OrderPlaced(Guid.NewGuid()));

        var received = await deliveries.WaitForAsync(2);
        Assert.Equal(new[] { 1, 1 }, received.Select(d => d.Context.Delivery.Attempt).ToArray());
        Assert.True(Stopwatch.GetElapsedTime(received[0].ReceivedAt, received[1].ReceivedAt) >= MinimumDelay);
    }
}