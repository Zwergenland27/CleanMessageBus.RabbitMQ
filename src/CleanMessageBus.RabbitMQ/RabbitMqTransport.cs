using System.Collections.Concurrent;
using CleanMessageBus.Abstractions;
using CleanMessageBus.Abstractions.Transport;
using CleanMessageBus.RabbitMQ.Internals;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using RabbitMQ.Client;

namespace CleanMessageBus.RabbitMQ;

/// <summary>
/// RabbitMQ transport. Uses one connection for consuming (one channel per handler) and one for publishing
/// (with publisher confirms). Connection and topology recovery is handled by RabbitMQ.Client.
/// Every application has two topic exchanges, <c>{application}.domain</c> and <c>{application}.integration</c>,
/// with the event name as routing key; they are declared at start and when the publish channel is created.
/// </summary>
public sealed class RabbitMqTransport : IBrokerTransport, IAsyncDisposable
{
    private readonly RabbitMqOptions _options;
    private readonly ILogger<RabbitMqTransport> _logger;
    private readonly ConnectionFactory _connectionFactory;
    private readonly SemaphoreSlim _publishLock = new(1, 1);
    private readonly SemaphoreSlim _lifecycleLock = new(1, 1);
    private readonly ConcurrentDictionary<TimeSpan, byte> _declaredDelayLevels = new();

    private IConnection? _publishConnection;
    private IChannel? _publishChannel;
    private IConnection? _consumeConnection;
    private List<HandlerConsumer> _consumers = [];
    private volatile bool _isStarted;
    private int _disposed;

    /// <summary>
    /// Creates the transport.
    /// </summary>
    public RabbitMqTransport(RabbitMqOptions options, ILogger<RabbitMqTransport>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        _options = options;
        _logger = logger ?? NullLogger<RabbitMqTransport>.Instance;
        _connectionFactory = options.CreateConnectionFactory();
    }

    /// <inheritdoc />
    public string Name => "rabbitmq";

    /// <summary>
    /// Whether the topology has been declared and all handlers are consuming.
    /// </summary>
    public bool IsStarted => _isStarted;

    /// <inheritdoc />
    public async Task StartAsync(TransportStartContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);

        await _lifecycleLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_isStarted)
            {
                throw new InvalidOperationException("The RabbitMQ transport has already been started.");
            }

            var connection = await _connectionFactory
                .CreateConnectionAsync($"{context.ApplicationName}-consumer", cancellationToken)
                .ConfigureAwait(false);
            var started = new List<HandlerConsumer>(context.Handlers.Count);

            try
            {
                var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
                await using (channel.ConfigureAwait(false))
                {
                    await RabbitMqTopology
                        .DeclareApplicationExchangesAsync(channel, context.ApplicationName, cancellationToken)
                        .ConfigureAwait(false);

                    foreach (var handler in context.Handlers)
                    {
                        await RabbitMqTopology
                            .DeclareHandlerAsync(channel, context.ApplicationName, handler, _options.QueueType, cancellationToken)
                            .ConfigureAwait(false);
                    }

                    await channel.CloseAsync(cancellationToken).ConfigureAwait(false);
                }

                foreach (var handler in context.Handlers)
                {
                    var consumer = new HandlerConsumer(this, context.ApplicationName, handler, context.Receiver, _logger);
                    started.Add(consumer);
                    await consumer.StartAsync(connection, cancellationToken).ConfigureAwait(false);
                }
            }
            catch
            {
                foreach (var consumer in started)
                {
                    await consumer.DisposeAsync().ConfigureAwait(false);
                }

                await connection.DisposeAsync().ConfigureAwait(false);
                throw;
            }

            _consumeConnection = connection;
            _consumers = started;
            _isStarted = true;
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        await _lifecycleLock.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            if (!_isStarted)
            {
                return;
            }

            // Stop all consumers first so no new messages are processed, then wait for in-flight messages.
            // Every consumer is marked as stopping before IsStarted turns false.
            var stopping = _consumers.Select(c => c.StopAsync(cancellationToken)).ToArray();
            _isStarted = false;
            await Task.WhenAll(stopping).ConfigureAwait(false);
            foreach (var consumer in _consumers)
            {
                await consumer.DisposeAsync().ConfigureAwait(false);
            }

            _consumers = [];

            if (_consumeConnection is not null)
            {
                await CloseQuietlyAsync(_consumeConnection).ConfigureAwait(false);
                _consumeConnection = null;
            }
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask PublishAsync(MessageEnvelope envelope, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        var channel = await GetPublishChannelAsync(envelope.SourceApplication, cancellationToken).ConfigureAwait(false);

        // Not mandatory: an event without subscribers is not an error.
        await channel
            .BasicPublishAsync(
                RabbitMqTopology.ExchangeOf(envelope.Kind, envelope.SourceApplication),
                envelope.EventName,
                mandatory: false,
                RabbitMqMessageMapper.ToProperties(envelope),
                envelope.Body,
                cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        // The container may dispose the instance twice (registered as itself and as IBrokerTransport).
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        await StopAsync(CancellationToken.None).ConfigureAwait(false);

        if (_publishChannel is not null)
        {
            await CloseQuietlyAsync(_publishChannel).ConfigureAwait(false);
            _publishChannel = null;
        }

        if (_publishConnection is not null)
        {
            await CloseQuietlyAsync(_publishConnection).ConfigureAwait(false);
            _publishConnection = null;
        }

        _publishLock.Dispose();
        _lifecycleLock.Dispose();
    }

    /// <summary>Sends a failed message back to its handler queue, optionally through a delay queue.</summary>
    internal async Task PublishRetryAsync(
        string application,
        string handlerQueue,
        TimeSpan delay,
        BasicProperties properties,
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken)
    {
        var channel = await GetPublishChannelAsync(application, cancellationToken).ConfigureAwait(false);

        if (delay <= TimeSpan.Zero)
        {
            await channel
                .BasicPublishAsync(string.Empty, handlerQueue, mandatory: true, properties, body, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        var level = DelayLevels.RoundUp(delay);
        if (!_declaredDelayLevels.ContainsKey(level))
        {
            await RabbitMqTopology.DeclareDelayLevelAsync(channel, application, level, cancellationToken).ConfigureAwait(false);
            _declaredDelayLevels.TryAdd(level, 0);
        }

        properties.Headers ??= new Dictionary<string, object?>(StringComparer.Ordinal);
        properties.Headers[RabbitMqHeaders.Delay] = RabbitMqTopology.DelayHeaderValue(level);

        // The routing key is kept when the message expires, so it is dead-lettered straight into the handler queue.
        await channel
            .BasicPublishAsync(RabbitMqNames.DelayExchange(application), handlerQueue, mandatory: true, properties, body, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>Moves a message into the error queue of its handler.</summary>
    internal async Task PublishErrorAsync(
        string application,
        string errorQueue,
        BasicProperties properties,
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken)
    {
        var channel = await GetPublishChannelAsync(application, cancellationToken).ConfigureAwait(false);
        await channel
            .BasicPublishAsync(string.Empty, errorQueue, mandatory: true, properties, body, cancellationToken)
            .ConfigureAwait(false);
    }

    private async ValueTask<IChannel> GetPublishChannelAsync(string application, CancellationToken cancellationToken)
    {
        var channel = _publishChannel;
        if (channel is { IsOpen: true })
        {
            return channel;
        }

        await _publishLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_publishChannel is { IsOpen: true })
            {
                return _publishChannel;
            }

            // An auto-recovering connection is created once; RabbitMQ.Client restores it after network failures.
            _publishConnection ??= await _connectionFactory
                .CreateConnectionAsync($"{application}-publisher", cancellationToken)
                .ConfigureAwait(false);

            // A channel closed by a channel-level error (e.g. a failed declaration) is not recovered automatically.
            var created = await _publishConnection
                .CreateChannelAsync(
                    new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true),
                    cancellationToken)
                .ConfigureAwait(false);

            // Publishing may start before the transport has started (and the application's exchanges exist).
            try
            {
                await RabbitMqTopology
                    .DeclareApplicationExchangesAsync(created, application, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch
            {
                await CloseQuietlyAsync(created).ConfigureAwait(false);
                throw;
            }

            if (_publishChannel is not null)
            {
                _logger.LogWarning("The RabbitMQ publish channel was closed and has been recreated.");
                await CloseQuietlyAsync(_publishChannel).ConfigureAwait(false);

                // The closing error may have been caused by a deleted delay queue, so declare them again.
                _declaredDelayLevels.Clear();
            }

            _publishChannel = created;
            return created;
        }
        finally
        {
            _publishLock.Release();
        }
    }

    private async Task CloseQuietlyAsync(IChannel channel)
    {
        try
        {
            if (channel.IsOpen)
            {
                await channel.CloseAsync().ConfigureAwait(false);
            }
        }
        catch (Exception exception)
        {
            _logger.LogDebug(exception, "Closing a RabbitMQ channel failed.");
        }

        await channel.DisposeAsync().ConfigureAwait(false);
    }

    private async Task CloseQuietlyAsync(IConnection connection)
    {
        try
        {
            if (connection.IsOpen)
            {
                await connection.CloseAsync().ConfigureAwait(false);
            }
        }
        catch (Exception exception)
        {
            _logger.LogDebug(exception, "Closing a RabbitMQ connection failed.");
        }

        await connection.DisposeAsync().ConfigureAwait(false);
    }
}