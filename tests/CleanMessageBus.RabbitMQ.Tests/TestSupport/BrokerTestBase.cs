using System.Text;
using CleanMessageBus.Abstractions;
using CleanMessageBus.RabbitMQ.Internals;
using Microsoft.Extensions.Hosting;

namespace CleanMessageBus.RabbitMQ.Tests.TestSupport;

/// <summary>
/// Base class of the integration tests. Every test uses its own application names and removes their
/// queues and exchanges afterwards.
/// </summary>
/// <remarks>
/// Tests proving that a message does <em>not</em> arrive use a later message on the same path as marker instead of
/// waiting for a fixed time: publishing is confirmed by the broker and queues are FIFO, so a wrongly routed earlier
/// message would always arrive before the marker.
/// </remarks>
public abstract class BrokerTestBase : IAsyncLifetime
{
    private readonly List<RabbitMqTestHost> _hosts = [];
    private readonly List<string> _applications = [];

    protected BrokerTestBase(RabbitMqBrokerFixture broker) => Broker = broker;

    protected RabbitMqBrokerFixture Broker { get; }

    internal BrokerClient Client { get; private set; } = null!;

    public async Task InitializeAsync() => Client = await BrokerClient.ConnectAsync(Broker.ConnectionString);

    public async Task DisposeAsync()
    {
        foreach (var host in _hosts)
        {
            await host.StopAsync();
        }

        foreach (var host in _hosts)
        {
            await Client.DeleteTopologyAsync(host.Application, host.Handlers.Select(h => h.Name));
        }

        foreach (var application in _applications)
        {
            await Client.DeleteTopologyAsync(application, []);
        }

        foreach (var host in _hosts)
        {
            await host.DisposeAsync();
        }

        await Client.DisposeAsync();
    }

    /// <summary>
    /// A new application name whose exchanges are removed after the test.
    /// </summary>
    protected string NewApplication()
    {
        var application = RabbitMqTestHost.NewApplicationName();
        _applications.Add(application);
        return application;
    }

    internal RabbitMqTestHost CreateApplication(string? application = null, Action<IHost>? map = null)
    {
        var host = RabbitMqTestHost.Create(Broker.ConnectionString, application ?? NewApplication(), map);
        _hosts.Add(host);
        return host;
    }

    internal async Task<RabbitMqTestHost> StartApplicationAsync(string? application = null, Action<IHost>? map = null)
    {
        var host = CreateApplication(application, map);
        await host.StartAsync();
        return host;
    }

    protected static string HandlerQueue(string application, string handlerName) =>
        RabbitMqNames.HandlerQueue(application, handlerName);

    protected static string ErrorQueue(string application, string handlerName) =>
        RabbitMqNames.ErrorQueue(RabbitMqNames.HandlerQueue(application, handlerName));

    protected static string? Header(IDictionary<string, object?>? headers, string name) =>
        headers is not null && headers.TryGetValue(name, out var value) && value is not null
            ? RabbitMqMessageMapper.ToStringValue(value)
            : null;

    protected static string Body(ReadOnlyMemory<byte> body) => Encoding.UTF8.GetString(body.Span);

    protected static PublishOptions NewPublishOptions() => new()
    {
        MessageId = Guid.NewGuid(),
        Timestamp = DateTimeOffset.FromUnixTimeMilliseconds(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()),
    };
}