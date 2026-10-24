namespace CleanMessageBus.RabbitMQ.Tests;

public sealed class RabbitMqNamesTests
{
    [Fact]
    public void DomainExchange_ShouldUseApplicationName_WhenCalled()
    {
        Assert.Equal("shipping.domain", RabbitMqNames.DomainExchange("shipping"));
    }

    [Fact]
    public void IntegrationExchange_ShouldUseApplicationName_WhenCalled()
    {
        Assert.Equal("shipping.integration", RabbitMqNames.IntegrationExchange("shipping"));
    }

    [Fact]
    public void HandlerQueue_ShouldPrefixHandlerWithConsumingApplication_WhenCalled()
    {
        Assert.Equal("shipping.OrderMarketingHandler", RabbitMqNames.HandlerQueue("shipping", "OrderMarketingHandler"));
    }

    [Fact]
    public void ErrorQueue_ShouldAppendErrorSuffix_WhenCalled()
    {
        Assert.Equal("shipping.OrderMarketingHandler.error", RabbitMqNames.ErrorQueue("shipping.OrderMarketingHandler"));
    }

    [Fact]
    public void DelayQueue_ShouldContainDelayInMilliseconds_WhenCalled()
    {
        Assert.Equal("shipping.delay", RabbitMqNames.DelayExchange("shipping"));
        Assert.Equal("shipping.delay.30000ms", RabbitMqNames.DelayQueue("shipping", TimeSpan.FromSeconds(30)));
    }
}