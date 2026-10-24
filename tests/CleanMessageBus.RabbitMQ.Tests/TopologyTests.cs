using CleanMessageBus.Hosting;
using CleanMessageBus.RabbitMQ.Tests.TestSupport;

namespace CleanMessageBus.RabbitMQ.Tests;

[Collection(RabbitMqCollection.Name)]
public sealed class TopologyTests(RabbitMqBrokerFixture broker) : BrokerTestBase(broker)
{
    [Fact]
    public async Task StartAsync_ShouldDeclareApplicationExchanges_WhenNoHandlerIsMapped()
    {
        var application = await StartApplicationAsync();

        Assert.True(await Client.ExchangeExistsAsync(RabbitMqNames.DomainExchange(application.Application)));
        Assert.True(await Client.ExchangeExistsAsync(RabbitMqNames.IntegrationExchange(application.Application)));
    }

    [Fact]
    public async Task StartAsync_ShouldDeclareHandlerAndErrorQueue_WhenHandlerIsMapped()
    {
        var application = await StartApplicationAsync(map: h => h.MapDomainEventHandler<OrderPlaced>((OrderPlaced _) => { }));

        var handlerQueue = await Client.InspectQueueAsync(HandlerQueue(application.Application, "OrderPlacedHandler"));
        var errorQueue = await Client.InspectQueueAsync(ErrorQueue(application.Application, "OrderPlacedHandler"));

        Assert.NotNull(handlerQueue);
        Assert.Equal(1u, handlerQueue.ConsumerCount);
        Assert.NotNull(errorQueue);
        Assert.Equal(0u, errorQueue.ConsumerCount);
    }

    [Fact]
    public async Task StartAsync_ShouldDeclareSourceExchange_WhenSourceApplicationHasNotStartedYet()
    {
        var source = NewApplication();
        var received = new Recorder<PaymentReceived>();
        await StartApplicationAsync(map: h => h.MapIntegrationEventHandler<PaymentReceived>(
            source,
            (PaymentReceived e) => received.Add(e)));

        Assert.True(await Client.ExchangeExistsAsync(RabbitMqNames.IntegrationExchange(source)));

        var publisher = await StartApplicationAsync(source);
        var @event = new PaymentReceived(Guid.NewGuid());
        await publisher.Publisher.PublishIntegrationEventAsync(@event);

        Assert.Equal(new[] { @event }, await received.WaitForAsync(1));
    }

    [Fact]
    public async Task PublishIntegrationEventAsync_ShouldDeclareApplicationExchanges_WhenTransportHasNotStarted()
    {
        var application = CreateApplication();

        await application.Publisher.PublishIntegrationEventAsync(new PaymentReceived(Guid.NewGuid()));

        Assert.False(application.Transport.IsStarted);
        Assert.True(await Client.ExchangeExistsAsync(RabbitMqNames.DomainExchange(application.Application)));
        Assert.True(await Client.ExchangeExistsAsync(RabbitMqNames.IntegrationExchange(application.Application)));
    }

    [Fact]
    public async Task PublishDomainEventAsync_ShouldSucceed_WhenNoHandlerQueueIsBound()
    {
        var application = await StartApplicationAsync();

        await application.Publisher.PublishDomainEventAsync(new OrderPlaced(Guid.NewGuid()));
    }
}