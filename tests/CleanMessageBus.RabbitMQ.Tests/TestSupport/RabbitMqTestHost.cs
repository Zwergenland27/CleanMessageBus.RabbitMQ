using CleanMessageBus.Abstractions;
using CleanMessageBus.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace CleanMessageBus.RabbitMQ.Tests.TestSupport;

/// <summary>
/// A host with the message bus on RabbitMQ, started and consuming.
/// </summary>
internal sealed class RabbitMqTestHost : IAsyncDisposable
{
    private bool _started;
    private bool _stopped;

    private RabbitMqTestHost(IHost host, string application)
    {
        Host = host;
        Application = application;
    }

    public IHost Host { get; }

    public string Application { get; }

    public RabbitMqTransport Transport => Host.Services.GetRequiredService<RabbitMqTransport>();

    public IEventPublisher Publisher => Host.Services.GetRequiredService<IEventPublisher>();

    public IReadOnlyList<EventHandlerDescriptor> Handlers =>
        Host.Services.GetRequiredService<EventHandlerRegistry>().Handlers;

    public static string NewApplicationName() => $"cmb-test-{Guid.NewGuid():N}"[..20];

    public static IHost Build(string connectionString, string application, Action<MessageBusBuilder>? configureBus = null)
    {
        var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = TimeSpan.FromSeconds(10));
        builder.Services.AddCleanMessageBus(bus =>
        {
            bus.ApplicationName = application;
            bus.DefaultRetryPolicy = RetryPolicy.None;
            bus.UseRabbitMq(o => o.ConnectionString = connectionString);
            configureBus?.Invoke(bus);
        });

        return builder.Build();
    }

    /// <summary>
    /// Builds the application and maps its handlers without starting it.
    /// </summary>
    public static RabbitMqTestHost Create(string connectionString, string application, Action<IHost>? map = null)
    {
        var host = Build(connectionString, application);
        map?.Invoke(host);
        return new RabbitMqTestHost(host, application);
    }

    /// <summary>
    /// Starts the application and waits until all handlers are consuming.
    /// </summary>
    public async Task StartAsync()
    {
        _started = true;
        await Host.StartAsync();
        await Eventually.AssertAsync(() => Transport.IsStarted, "the RabbitMQ transport should start");
    }

    public async Task StopAsync()
    {
        if (_started && !_stopped)
        {
            _stopped = true;
            await Host.StopAsync();
        }
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        Host.Dispose();
    }
}