using CleanMessageBus.Abstractions;
using CleanMessageBus.Abstractions.Transport;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace CleanMessageBus.RabbitMQ.Internals;

/// <summary>
/// Consumes the queue of one handler on its own channel. Messages are dispatched one after another
/// (consumer dispatch concurrency 1); <see cref="EventHandlerDescriptor.PrefetchCount"/> limits the unacknowledged messages.
/// </summary>
internal sealed class HandlerConsumer : IAsyncDisposable
{
    private static readonly TimeSpan CancelledHandlerGracePeriod = TimeSpan.FromSeconds(5);

    private readonly RabbitMqTransport _transport;
    private readonly string _application;
    private readonly EventHandlerDescriptor _handler;
    private readonly IMessageReceiver _receiver;
    private readonly ILogger _logger;
    private readonly string _queue;
    private readonly string _errorQueue;
    private readonly SemaphoreSlim _processing = new(1, 1);
    private readonly CancellationTokenSource _stopping = new();

    private IChannel? _channel;
    private string? _consumerTag;
    private volatile bool _isStopping;

    public HandlerConsumer(
        RabbitMqTransport transport,
        string application,
        EventHandlerDescriptor handler,
        IMessageReceiver receiver,
        ILogger logger)
    {
        _transport = transport;
        _application = application;
        _handler = handler;
        _receiver = receiver;
        _logger = logger;
        _queue = RabbitMqNames.HandlerQueue(application, handler.Name);
        _errorQueue = RabbitMqNames.ErrorQueue(_queue);
    }

    public async Task StartAsync(IConnection connection, CancellationToken cancellationToken)
    {
        _channel = await connection
            .CreateChannelAsync(
                new CreateChannelOptions(
                    publisherConfirmationsEnabled: false,
                    publisherConfirmationTrackingEnabled: false,
                    consumerDispatchConcurrency: 1),
                cancellationToken)
            .ConfigureAwait(false);

        await _channel.BasicQosAsync(0, (ushort)_handler.PrefetchCount, global: false, cancellationToken).ConfigureAwait(false);

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.ReceivedAsync += OnReceivedAsync;
        _consumerTag = await _channel.BasicConsumeAsync(_queue, autoAck: false, consumer, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Cancels the subscription and waits for the message in progress.
    /// </summary>
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _isStopping = true;

        if (_channel is { IsOpen: true } && _consumerTag is not null)
        {
            try
            {
                await _channel.BasicCancelAsync(_consumerTag, cancellationToken: CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                _logger.LogDebug(exception, "Cancelling the consumer of queue {Queue} failed.", _queue);
            }
        }

        try
        {
            await _processing.WaitAsync(cancellationToken).ConfigureAwait(false);
            _processing.Release();
        }
        catch (OperationCanceledException)
        {
            // Shutdown timeout reached: ask the handler to stop and give it a moment to return the message.
            await _stopping.CancelAsync().ConfigureAwait(false);
            if (await _processing.WaitAsync(CancelledHandlerGracePeriod, cancellationToken).ConfigureAwait(false))
            {
                _processing.Release();
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_channel is not null)
        {
            try
            {
                if (_channel.IsOpen)
                {
                    // Unacknowledged (prefetched) messages are returned to the queue when the channel closes.
                    await _channel.CloseAsync().ConfigureAwait(false);
                }
            }
            catch (Exception exception)
            {
                _logger.LogDebug(exception, "Closing the channel of queue {Queue} failed.", _queue);
            }

            await _channel.DisposeAsync().ConfigureAwait(false);
            _channel = null;
        }

        _stopping.Dispose();
    }

    private async Task OnReceivedAsync(object sender, BasicDeliverEventArgs args)
    {
        var deliveryChannel = ((AsyncEventingBasicConsumer)sender).Channel;

        if (_isStopping)
        {
            await TryNackAsync(deliveryChannel, args.DeliveryTag, requeue: true).ConfigureAwait(false);
            return;
        }

        await _processing.WaitAsync().ConfigureAwait(false);
        try
        {
            await HandleAsync(deliveryChannel, args).ConfigureAwait(false);
        }
        finally
        {
            _processing.Release();
        }
    }

    private async Task HandleAsync(IChannel deliveryChannel, BasicDeliverEventArgs args)
    {
        MessageEnvelope envelope;
        int attempt;
        ProcessingResult result;

        try
        {
            (envelope, attempt) = RabbitMqMessageMapper.FromDelivery(args.BasicProperties, args.Body, _handler);
            result = await _receiver
                .ReceiveAsync(envelope, _handler, new DeliveryInfo(attempt), _stopping.Token)
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            // The receiver reports handler failures as result, so this is unexpected. Let the broker dead-letter it.
            _logger.LogError(exception, "Processing a message of queue {Queue} failed unexpectedly.", _queue);
            await TryNackAsync(deliveryChannel, args.DeliveryTag, requeue: false).ConfigureAwait(false);
            return;
        }

        switch (result.Outcome)
        {
            case ProcessingOutcome.Succeeded:
                await TryAckAsync(deliveryChannel, args.DeliveryTag).ConfigureAwait(false);
                break;

            case ProcessingOutcome.Retry when _stopping.IsCancellationRequested && !result.CountsAsFailedAttempt:
                // Interrupted by shutdown: return the message unchanged.
                await TryNackAsync(deliveryChannel, args.DeliveryTag, requeue: true).ConfigureAwait(false);
                break;

            case ProcessingOutcome.Retry:
                await RetryAsync(deliveryChannel, args, attempt, result).ConfigureAwait(false);
                break;

            default:
                await DeadLetterAsync(deliveryChannel, args, attempt, result).ConfigureAwait(false);
                break;
        }
    }

    private async Task RetryAsync(IChannel deliveryChannel, BasicDeliverEventArgs args, int attempt, ProcessingResult result)
    {
        var properties = RabbitMqMessageMapper.CopyForRepublish(args.BasicProperties);
        properties.Headers![RabbitMqHeaders.Attempt] = result.CountsAsFailedAttempt ? attempt + 1 : attempt;

        try
        {
            await _transport
                .PublishRetryAsync(_application, _queue, result.RetryDelay, properties, args.Body, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            _logger.LogWarning(exception, "Scheduling a retry for queue {Queue} failed. The message is returned to the queue.", _queue);
            await TryNackAsync(deliveryChannel, args.DeliveryTag, requeue: true).ConfigureAwait(false);
            return;
        }

        await TryAckAsync(deliveryChannel, args.DeliveryTag).ConfigureAwait(false);
    }

    private async Task DeadLetterAsync(IChannel deliveryChannel, BasicDeliverEventArgs args, int attempt, ProcessingResult result)
    {
        var properties = RabbitMqMessageMapper.CopyForRepublish(args.BasicProperties);
        RabbitMqMessageMapper.AddErrorHeaders(properties.Headers!, _handler.Name, attempt, result, DateTimeOffset.UtcNow);

        try
        {
            await _transport
                .PublishErrorAsync(_application, _errorQueue, properties, args.Body, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            // Fallback: the queue's dead-letter configuration moves the message into the error queue (without error details).
            _logger.LogWarning(exception, "Moving a message into {ErrorQueue} failed. Rejecting it instead.", _errorQueue);
            await TryNackAsync(deliveryChannel, args.DeliveryTag, requeue: false).ConfigureAwait(false);
            return;
        }

        await TryAckAsync(deliveryChannel, args.DeliveryTag).ConfigureAwait(false);
    }

    private async Task TryAckAsync(IChannel deliveryChannel, ulong deliveryTag)
    {
        try
        {
            await deliveryChannel.BasicAckAsync(deliveryTag, multiple: false).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            // The broker will redeliver the message (at-least-once).
            _logger.LogWarning(exception, "Acknowledging a message of queue {Queue} failed.", _queue);
        }
    }

    private async Task TryNackAsync(IChannel deliveryChannel, ulong deliveryTag, bool requeue)
    {
        try
        {
            await deliveryChannel.BasicNackAsync(deliveryTag, multiple: false, requeue).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            _logger.LogWarning(exception, "Rejecting a message of queue {Queue} failed.", _queue);
        }
    }
}