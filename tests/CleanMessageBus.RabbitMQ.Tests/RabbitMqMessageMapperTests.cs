using System.Text;
using CleanMessageBus.Abstractions;
using CleanMessageBus.RabbitMQ.Internals;
using RabbitMQ.Client;

namespace CleanMessageBus.RabbitMQ.Tests;

public sealed class RabbitMqMessageMapperTests
{
    private static readonly EventHandlerDescriptor Handler = new(
        "OrderPlacedHandler",
        typeof(object),
        "OrderPlaced",
        EventKind.Domain,
        "shop",
        prefetchCount: 1,
        RetryPolicy.None);

    [Fact]
    public void ToProperties_ShouldMapEnvelopeMetadata_WhenCalled()
    {
        var envelope = CreateEnvelope();

        var properties = RabbitMqMessageMapper.ToProperties(envelope);

        Assert.Equal(envelope.MessageId.ToString("D"), properties.MessageId);
        Assert.Equal("OrderPlaced", properties.Type);
        Assert.Equal("shop", properties.AppId);
        Assert.Equal("application/json", properties.ContentType);
        Assert.True(properties.Persistent);
        Assert.Equal(envelope.Timestamp.ToUnixTimeSeconds(), properties.Timestamp.UnixTime);
        Assert.Equal("00-trace", properties.Headers!["traceparent"]);
        Assert.Equal("domain", properties.Headers[RabbitMqHeaders.Kind]);
    }

    [Fact]
    public void FromDelivery_ShouldRestoreEnvelope_WhenHeadersArriveAsBytes()
    {
        var envelope = CreateEnvelope();
        var properties = SimulateBroker(RabbitMqMessageMapper.ToProperties(envelope));

        var (restored, attempt) = RabbitMqMessageMapper.FromDelivery(properties, envelope.Body, Handler);

        Assert.Equal(envelope.MessageId, restored.MessageId);
        Assert.Equal(envelope.EventName, restored.EventName);
        Assert.Equal(envelope.Kind, restored.Kind);
        Assert.Equal(envelope.SourceApplication, restored.SourceApplication);
        Assert.Equal(envelope.ContentType, restored.ContentType);
        Assert.Equal(envelope.Timestamp, restored.Timestamp);
        Assert.Equal(envelope.Body.ToArray(), restored.Body.ToArray());
        Assert.Equal("00-trace", restored.Headers["traceparent"]);
        Assert.Equal(1, attempt);
    }

    [Fact]
    public void FromDelivery_ShouldHideTransportHeaders_WhenPresent()
    {
        var properties = SimulateBroker(RabbitMqMessageMapper.ToProperties(CreateEnvelope()));
        properties.Headers![RabbitMqHeaders.Attempt] = 3;
        properties.Headers["x-death"] = new List<object>();

        var (restored, attempt) = RabbitMqMessageMapper.FromDelivery(properties, Array.Empty<byte>(), Handler);

        Assert.Equal(3, attempt);
        Assert.Equal(new[] { "traceparent" }, restored.Headers.Keys.ToArray());
    }

    [Fact]
    public void FromDelivery_ShouldFallBackToHandler_WhenPropertiesAreMissing()
    {
        var (restored, attempt) = RabbitMqMessageMapper.FromDelivery(new BasicProperties(), Encoding.UTF8.GetBytes("{}"), Handler);

        Assert.NotEqual(Guid.Empty, restored.MessageId);
        Assert.Equal("OrderPlaced", restored.EventName);
        Assert.Equal(EventKind.Domain, restored.Kind);
        Assert.Equal("shop", restored.SourceApplication);
        Assert.Equal("application/json", restored.ContentType);
        Assert.Empty(restored.Headers);
        Assert.Equal(1, attempt);
    }

    [Fact]
    public void CopyForRepublish_ShouldDropBrokerHeaders_WithoutChangingSource()
    {
        var source = SimulateBroker(RabbitMqMessageMapper.ToProperties(CreateEnvelope()));
        source.Headers!["x-death"] = new List<object>();

        var copy = RabbitMqMessageMapper.CopyForRepublish(source);
        copy.Headers![RabbitMqHeaders.Attempt] = 2;

        Assert.Equal(source.MessageId, copy.MessageId);
        Assert.True(copy.Headers.ContainsKey("traceparent"));
        Assert.False(copy.Headers.ContainsKey("x-death"));
        Assert.True(source.Headers.ContainsKey("x-death"));
        Assert.False(source.Headers.ContainsKey(RabbitMqHeaders.Attempt));
    }

    [Fact]
    public void AddErrorHeaders_ShouldDescribeFailure_WhenExceptionIsPresent()
    {
        var headers = new Dictionary<string, object?>();
        var result = ProcessingResult.DeadLetter(new InvalidOperationException("boom"), "The handler failed.");

        RabbitMqMessageMapper.AddErrorHeaders(headers, "OrderPlacedHandler", 4, result, DateTimeOffset.UnixEpoch);

        Assert.Equal(4, headers[RabbitMqHeaders.Attempt]);
        Assert.Equal("OrderPlacedHandler", headers[RabbitMqHeaders.FailedHandler]);
        Assert.Equal("The handler failed.", headers[RabbitMqHeaders.ErrorReason]);
        Assert.Equal(typeof(InvalidOperationException).FullName, headers[RabbitMqHeaders.ExceptionType]);
        Assert.Equal("boom", headers[RabbitMqHeaders.ExceptionMessage]);
        Assert.Equal("1970-01-01T00:00:00.0000000+00:00", headers[RabbitMqHeaders.FailedAt]);
    }

    private static MessageEnvelope CreateEnvelope() => new()
    {
        MessageId = Guid.NewGuid(),
        EventName = "OrderPlaced",
        Kind = EventKind.Domain,
        SourceApplication = "shop",
        Body = Encoding.UTF8.GetBytes("{\"orderId\":\"1\"}"),
        ContentType = "application/json",
        Timestamp = DateTimeOffset.FromUnixTimeMilliseconds(1_760_000_000_123),
        Headers = new Dictionary<string, string> { ["traceparent"] = "00-trace" },
    };

    /// <summary>The broker returns string headers as UTF-8 byte arrays.</summary>
    private static BasicProperties SimulateBroker(BasicProperties properties)
    {
        var headers = properties.Headers!.ToDictionary(
            h => h.Key,
            h => h.Value is string text ? (object?)Encoding.UTF8.GetBytes(text) : h.Value);

        return new BasicProperties(properties) { Headers = headers };
    }
}