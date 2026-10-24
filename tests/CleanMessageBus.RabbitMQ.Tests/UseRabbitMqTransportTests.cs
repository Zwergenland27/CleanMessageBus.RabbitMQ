using CleanMessageBus.Abstractions.Transport;
using CleanMessageBus.Hosting;
using CleanMessageBus.RabbitMQ.Internals;
using CleanMessageBus.RabbitMQ.Tests.TestSupport;
using Microsoft.Extensions.DependencyInjection;

namespace CleanMessageBus.RabbitMQ.Tests;

public sealed class UseRabbitMqTests
{
    [Fact]
    public void UseRabbitMq_ShouldRegisterTransport_WhenCalled()
    {
        using var host = RabbitMqTestHost.Build("amqp://guest:guest@localhost:5672/", "app");

        Assert.IsType<RabbitMqTransport>(host.Services.GetRequiredService<IBrokerTransport>());
        Assert.Same(host.Services.GetRequiredService<RabbitMqTransport>(), host.Services.GetRequiredService<IBrokerTransport>());
    }

    [Fact]
    public void UseRabbitMq_ShouldThrow_WhenConnectionStringIsInvalid()
    {
        var services = new ServiceCollection();

        Assert.Throws<InvalidOperationException>(() =>
            services.AddCleanMessageBus(bus => bus.UseRabbitMq(o => o.ConnectionString = "not a uri")));
    }

    [Fact]
    public void UseSingleActiveConsumer_ShouldMarkHandler_WhenConfigured()
    {
        using var host = RabbitMqTestHost.Build("amqp://guest:guest@localhost:5672/", "app");

        host.MapDomainEventHandler<OrderPlaced>((OrderPlaced _) => { }, o => o.UseSingleActiveConsumer());

        var handler = Assert.Single(host.Services.GetRequiredService<EventHandlerRegistry>().Handlers);
        Assert.True(handler.Properties[RabbitMqTopology.SingleActiveConsumerProperty] is true);
    }

    [Fact]
    public async Task StartAsync_ShouldNotBlockHost_WhenBrokerIsUnreachable()
    {
        using var host = RabbitMqTestHost.Build("amqp://guest:guest@localhost:1/", "app");
        host.MapDomainEventHandler<OrderPlaced>((OrderPlaced _) => { });

        await host.StartAsync();
        try
        {
            Assert.False(host.Services.GetRequiredService<RabbitMqTransport>().IsStarted);
        }
        finally
        {
            await host.StopAsync();
        }
    }
}