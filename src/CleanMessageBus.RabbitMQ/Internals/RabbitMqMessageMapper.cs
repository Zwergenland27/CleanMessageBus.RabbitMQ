using System.Globalization;
using System.Text;
using CleanMessageBus.Abstractions;
using RabbitMQ.Client;

namespace CleanMessageBus.RabbitMQ.Internals;

/// <summary>
/// Maps envelopes to AMQP properties and back.
/// </summary>
internal static class RabbitMqMessageMapper
{
    private const string DefaultContentType = "application/json";

    public static BasicProperties ToProperties(MessageEnvelope envelope)
    {
        var headers = new Dictionary<string, object?>(envelope.Headers.Count + 2, StringComparer.Ordinal);
        foreach (var (name, value) in envelope.Headers)
        {
            headers[name] = value;
        }

        headers[RabbitMqHeaders.Kind] = KindToString(envelope.Kind);
        headers[RabbitMqHeaders.Timestamp] = envelope.Timestamp.ToUnixTimeMilliseconds();

        return new BasicProperties
        {
            MessageId = envelope.MessageId.ToString("D"),
            Type = envelope.EventName,
            AppId = envelope.SourceApplication,
            ContentType = envelope.ContentType,
            Timestamp = new AmqpTimestamp(envelope.Timestamp.ToUnixTimeSeconds()),
            Persistent = true,
            Headers = headers,
        };
    }

    /// <summary>
    /// Creates the envelope of a delivery. Missing properties (e.g. messages from foreign publishers) are filled
    /// from the handler. The body is copied, because the client reuses its buffer after the callback.
    /// </summary>
    public static (MessageEnvelope Envelope, int Attempt) FromDelivery(
        IReadOnlyBasicProperties properties,
        ReadOnlyMemory<byte> body,
        EventHandlerDescriptor handler)
    {
        var amqpHeaders = properties.Headers;
        var headers = new Dictionary<string, string>(StringComparer.Ordinal);
        if (amqpHeaders is not null)
        {
            foreach (var (name, value) in amqpHeaders)
            {
                if (!RabbitMqHeaders.IsInternal(name) && value is not null)
                {
                    headers[name] = ToStringValue(value);
                }
            }
        }

        var envelope = new MessageEnvelope
        {
            MessageId = Guid.TryParse(properties.MessageId, out var messageId) ? messageId : Guid.NewGuid(),
            EventName = string.IsNullOrEmpty(properties.Type) ? handler.EventName : properties.Type,
            Kind = ReadKind(amqpHeaders) ?? handler.Kind,
            SourceApplication = string.IsNullOrEmpty(properties.AppId) ? handler.SourceApplication : properties.AppId,
            Body = body.ToArray(),
            ContentType = string.IsNullOrEmpty(properties.ContentType) ? DefaultContentType : properties.ContentType,
            Timestamp = ReadTimestamp(properties),
            Headers = headers.AsReadOnly(),
        };

        var attempt = ReadInt(amqpHeaders, RabbitMqHeaders.Attempt) is { } storedAttempt and >= 1 ? storedAttempt : 1;
        return (envelope, attempt);
    }

    /// <summary>
    /// Copies the properties of a delivery for republishing (retry or dead-letter).
    /// </summary>
    public static BasicProperties CopyForRepublish(IReadOnlyBasicProperties source)
    {
        var headers = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (source.Headers is not null)
        {
            foreach (var (name, value) in source.Headers)
            {
                // Broker-generated headers (x-death, ...) would otherwise grow with every retry.
                if (!name.StartsWith("x-", StringComparison.Ordinal))
                {
                    headers[name] = value;
                }
            }
        }

        return new BasicProperties(source)
        {
            Headers = headers,
            Persistent = true,
        };
    }

    public static void AddErrorHeaders(
        IDictionary<string, object?> headers,
        string handlerName,
        int attempt,
        ProcessingResult result,
        DateTimeOffset failedAt)
    {
        headers[RabbitMqHeaders.Attempt] = attempt;
        headers[RabbitMqHeaders.FailedHandler] = handlerName;
        headers[RabbitMqHeaders.FailedAt] = failedAt.ToString("O", CultureInfo.InvariantCulture);
        headers[RabbitMqHeaders.ErrorReason] = result.Reason ?? "Unknown";

        if (result.Exception is { } exception)
        {
            headers[RabbitMqHeaders.ExceptionType] = exception.GetType().FullName ?? exception.GetType().Name;
            headers[RabbitMqHeaders.ExceptionMessage] = exception.Message;
            headers[RabbitMqHeaders.ExceptionStackTrace] = exception.ToString();
        }
    }

    public static string ToStringValue(object value) => value switch
    {
        byte[] bytes => Encoding.UTF8.GetString(bytes),
        string text => text,
        IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString() ?? string.Empty,
    };

    private static EventKind? ReadKind(IDictionary<string, object?>? headers) =>
        headers is not null && headers.TryGetValue(RabbitMqHeaders.Kind, out var value) && value is not null
            ? ToStringValue(value) switch
            {
                "domain" => EventKind.Domain,
                "integration" => EventKind.Integration,
                _ => null,
            }
            : null;

    private static DateTimeOffset ReadTimestamp(IReadOnlyBasicProperties properties)
    {
        if (properties.Headers is not null
            && properties.Headers.TryGetValue(RabbitMqHeaders.Timestamp, out var value)
            && value is not null
            && long.TryParse(ToStringValue(value), NumberStyles.Integer, CultureInfo.InvariantCulture, out var milliseconds))
        {
            return DateTimeOffset.FromUnixTimeMilliseconds(milliseconds);
        }

        return properties.IsTimestampPresent() && properties.Timestamp.UnixTime > 0
            ? DateTimeOffset.FromUnixTimeSeconds(properties.Timestamp.UnixTime)
            : DateTimeOffset.UtcNow;
    }

    private static int? ReadInt(IDictionary<string, object?>? headers, string name) =>
        headers is not null
        && headers.TryGetValue(name, out var value)
        && value is not null
        && int.TryParse(ToStringValue(value), NumberStyles.Integer, CultureInfo.InvariantCulture, out var result)
            ? result
            : null;

    private static string KindToString(EventKind kind) => kind == EventKind.Domain ? "domain" : "integration";
}