using RabbitMQ.Client;

namespace CleanMessageBus.RabbitMQ.Internals;

/// <summary>
/// Transport-internal AMQP headers. They are not exposed in <see cref="Headers"/>.
/// </summary>
internal static class RabbitMqHeaders
{
    public const string Prefix = "cmb-";

    public const string Kind = "cmb-kind";
    public const string Timestamp = "cmb-timestamp";
    public const string Attempt = "cmb-attempt";
    public const string Delay = "cmb-delay";

    public const string FailedHandler = "cmb-failed-handler";
    public const string FailedAt = "cmb-failed-at";
    public const string ErrorReason = "cmb-error-reason";
    public const string ExceptionType = "cmb-exception-type";
    public const string ExceptionMessage = "cmb-exception-message";
    public const string ExceptionStackTrace = "cmb-exception-stacktrace";

    public static bool IsInternal(string name) =>
        name.StartsWith(Prefix, StringComparison.Ordinal) || name.StartsWith("x-", StringComparison.Ordinal);
}