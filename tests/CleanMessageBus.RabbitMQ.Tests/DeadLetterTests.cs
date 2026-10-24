using System.Text.Json;
using CleanMessageBus.Abstractions;
using CleanMessageBus.Hosting;
using CleanMessageBus.RabbitMQ.Internals;
using CleanMessageBus.RabbitMQ.Tests.TestSupport;
using RabbitMQ.Client;

namespace CleanMessageBus.RabbitMQ.Tests;

[Collection(RabbitMqCollection.Name)]
public sealed class DeadLetterTests(RabbitMqBrokerFixture broker) : BrokerTestBase(broker)
{
    [Fact]
    public async Task ReceiveAsync_ShouldMoveMessageWithErrorDetailsToErrorQueue_WhenRetriesAreExhausted()
    {
        var attempts = new Recorder<int>();
        var application = await StartApplicationAsync(map: h => h.MapDomainEventHandler<OrderPlaced>(
            (OrderPlaced _, EventContext context) =>
            {
                attempts.Add(context.Delivery.Attempt);
                throw new InvalidOperationException("permanent");
            },
            o => o.RetryPolicy = RetryPolicy.Fixed(1, TimeSpan.Zero)));
        var @event = new OrderPlaced(Guid.NewGuid());
        var options = NewPublishOptions();

        await application.Publisher.PublishDomainEventAsync(@event, options);

        var message = await Client.TakeMessageAsync(ErrorQueue(application.Application, "OrderPlacedHandler"));
        var headers = message.BasicProperties.Headers;
        Assert.Equal(new[] { 1, 2 }, attempts.Items);
        Assert.Equal(options.MessageId.ToString(), message.BasicProperties.MessageId);
        Assert.Equal("OrderPlaced", message.BasicProperties.Type);
        Assert.Equal(application.Application, message.BasicProperties.AppId);
        Assert.Equal("2", Header(headers, RabbitMqHeaders.Attempt));
        Assert.Equal("OrderPlacedHandler", Header(headers, RabbitMqHeaders.FailedHandler));
        Assert.Equal("The handler failed after 2 attempt(s).", Header(headers, RabbitMqHeaders.ErrorReason));
        Assert.Equal(typeof(InvalidOperationException).FullName, Header(headers, RabbitMqHeaders.ExceptionType));
        Assert.Equal("permanent", Header(headers, RabbitMqHeaders.ExceptionMessage));
        Assert.Equal(@event, JsonSerializer.Deserialize<OrderPlaced>(message.Body.Span, new JsonSerializerOptions(JsonSerializerDefaults.Web)));
    }

    [Fact]
    public async Task ReceiveAsync_ShouldMoveMessageToErrorQueueWithoutCallingHandler_WhenPayloadIsInvalid()
    {
        var calls = new Recorder<OrderPlaced>();
        var application = await StartApplicationAsync(map: h => h.MapDomainEventHandler<OrderPlaced>(
            (OrderPlaced e) => calls.Add(e),
            o => o.RetryPolicy = RetryPolicy.Fixed(3, TimeSpan.Zero)));

        await Client.PublishAsync(
            RabbitMqNames.DomainExchange(application.Application),
            "OrderPlaced",
            new BasicProperties { Type = "OrderPlaced", AppId = application.Application },
            "this is not json"u8.ToArray());

        var message = await Client.TakeMessageAsync(ErrorQueue(application.Application, "OrderPlacedHandler"));
        Assert.Equal("1", Header(message.BasicProperties.Headers, RabbitMqHeaders.Attempt));
        Assert.Equal(typeof(MessageDeserializationException).FullName, Header(message.BasicProperties.Headers, RabbitMqHeaders.ExceptionType));
        Assert.Equal("this is not json", Body(message.Body));
        Assert.Empty(calls.Items);
    }

    [Fact]
    public async Task HandlerQueue_ShouldDeadLetterToErrorQueue_WhenMessageIsRejectedWithoutRequeue()
    {
        var application = await StartApplicationAsync(map: h => h.MapDomainEventHandler<OrderPlaced>((OrderPlaced _) => { }));
        var queue = HandlerQueue(application.Application, "OrderPlacedHandler");
        await application.StopAsync();
        var options = NewPublishOptions();

        await application.Publisher.PublishDomainEventAsync(new OrderPlaced(Guid.NewGuid()), options);
        await Client.RejectNextMessageAsync(queue);

        var message = await Client.TakeMessageAsync(ErrorQueue(application.Application, "OrderPlacedHandler"));
        Assert.Equal(options.MessageId.ToString(), message.BasicProperties.MessageId);
        Assert.True(message.BasicProperties.Headers!.ContainsKey("x-death"));
        Assert.Null(Header(message.BasicProperties.Headers, RabbitMqHeaders.ExceptionType));
    }
}