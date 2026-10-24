using CleanMessageBus.Hosting;
using CleanMessageBus.RabbitMQ.Tests.TestSupport;

namespace CleanMessageBus.RabbitMQ.Tests;

/// <summary>
/// Prefetch, sequential processing, several instances and shutdown.
/// </summary>
[Collection(RabbitMqCollection.Name)]
public sealed class ConsumptionTests(RabbitMqBrokerFixture broker): BrokerTestBase(broker)
{
    [Fact]
    public async Task ReceiveAsync_ShouldKeepRemainingMessagesInBroker_WhenPrefetchCountIsOne()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new Recorder<OrderPlaced>();
        var completed = new Recorder<OrderPlaced>();
        var application = await StartApplicationAsync(map: h => h.MapDomainEventHandler<OrderPlaced>(async (OrderPlaced e) =>
        {
            started.Add(e);
            await release.Task;
            completed.Add(e);
        }));
        var events = Enumerable.Range(0, 3).Select(_ => new OrderPlaced(Guid.NewGuid())).ToArray();

        foreach (var @event in events)
        {
            await application.Publisher.PublishDomainEventAsync(@event);
        }

        await started.WaitForAsync(1);
        await Client.WaitForReadyMessagesAsync(HandlerQueue(application.Application, "OrderPlacedHandler"), 2);
        Assert.Single(started.Items);

        release.SetResult();
        Assert.Equal(events, await completed.WaitForAsync(3));
    }

    [Fact]
    public async Task ReceiveAsync_ShouldProcessOneAfterAnother_WhenSeveralMessagesArePrefetched()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var log = new Recorder<string>();
        var application = await StartApplicationAsync(map: h => h.MapDomainEventHandler<OrderPlaced>(
            async (OrderPlaced e) =>
            {
                log.Add($"start {e.OrderId}");
                await release.Task;
                log.Add($"end {e.OrderId}");
            },
            o => o.PrefetchCount = 3));
        var events = Enumerable.Range(0, 3).Select(_ => new OrderPlaced(Guid.NewGuid())).ToArray();

        foreach (var @event in events)
        {
            await application.Publisher.PublishDomainEventAsync(@event);
        }

        await Client.WaitForReadyMessagesAsync(HandlerQueue(application.Application, "OrderPlacedHandler"), 0);
        Assert.Equal(new[] { $"start {events[0].OrderId}" }, log.Items);

        release.SetResult();
        var expected = events.SelectMany(e => new[] { $"start {e.OrderId}", $"end {e.OrderId}" }).ToArray();
        Assert.Equal(expected, await log.WaitForAsync(6));
    }

    [Fact]
    public async Task ReceiveAsync_ShouldDeliverToIdleInstance_WhenBusyInstanceHasReachedPrefetchCount()
    {
        var application = NewApplication();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var busy = new Recorder<OrderPlaced>();
        var idle = new Recorder<OrderPlaced>();
        var busyInstance = await StartApplicationAsync(application, h => h.MapDomainEventHandler<OrderPlaced>(async (OrderPlaced e) =>
        {
            busy.Add(e);
            await release.Task;
        }));
        var first = new OrderPlaced(Guid.NewGuid());
        var second = new OrderPlaced(Guid.NewGuid());

        await busyInstance.Publisher.PublishDomainEventAsync(first);
        await busy.WaitForAsync(1);
        await StartApplicationAsync(application, h => h.MapDomainEventHandler<OrderPlaced>((OrderPlaced e) => idle.Add(e)));
        await busyInstance.Publisher.PublishDomainEventAsync(second);

        Assert.Equal(new[] { second }, await idle.WaitForAsync(1));
        release.SetResult();
        Assert.Equal(new[] { first }, busy.Items);
    }

    [Fact]
    public async Task ReceiveAsync_ShouldDeliverOnlyToActiveInstance_WhenSingleActiveConsumerIsConfigured()
    {
        var application = NewApplication();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var active = new Recorder<OrderPlaced>();
        var standby = new Recorder<OrderPlaced>();
        var activeInstance = await StartApplicationAsync(application, h => h.MapDomainEventHandler<OrderPlaced>(
            async (OrderPlaced e) =>
            {
                active.Add(e);
                await release.Task;
            },
            o => o.UseSingleActiveConsumer()));
        var first = new OrderPlaced(Guid.NewGuid());
        var second = new OrderPlaced(Guid.NewGuid());

        await activeInstance.Publisher.PublishDomainEventAsync(first);
        await active.WaitForAsync(1);
        await StartApplicationAsync(application, h => h.MapDomainEventHandler<OrderPlaced>(
            (OrderPlaced e) => standby.Add(e),
            o => o.UseSingleActiveConsumer()));
        await activeInstance.Publisher.PublishDomainEventAsync(second);

        await Client.WaitForReadyMessagesAsync(HandlerQueue(application, "OrderPlacedHandler"), 1);
        release.SetResult();
        Assert.Equal(new[] { first, second }, await active.WaitForAsync(2));
        Assert.Empty(standby.Items);
    }

    [Fact]
    public async Task StopAsync_ShouldFinishCurrentMessageAndReturnPrefetchedMessages_WhenHostStops()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new Recorder<OrderPlaced>();
        var completed = new Recorder<OrderPlaced>();
        var application = await StartApplicationAsync(map: h => h.MapDomainEventHandler<OrderPlaced>(
            async (OrderPlaced e) =>
            {
                started.Add(e);
                await release.Task;
                completed.Add(e);
            },
            o => o.PrefetchCount = 10));
        var queue = HandlerQueue(application.Application, "OrderPlacedHandler");
        var events = Enumerable.Range(0, 3).Select(_ => new OrderPlaced(Guid.NewGuid())).ToArray();

        foreach (var @event in events)
        {
            await application.Publisher.PublishDomainEventAsync(@event);
        }

        await started.WaitForAsync(1);
        var stopping = application.StopAsync();
        await Eventually.AssertAsync(() => !application.Transport.IsStarted, "the transport should be stopping");
        release.SetResult();
        await stopping;

        Assert.Equal(new[] { events[0] }, completed.Items);
        await Client.WaitForReadyMessagesAsync(queue, 2);
    }
}