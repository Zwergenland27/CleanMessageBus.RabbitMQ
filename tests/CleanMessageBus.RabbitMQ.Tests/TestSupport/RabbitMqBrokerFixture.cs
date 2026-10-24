using Testcontainers.RabbitMq;

namespace CleanMessageBus.RabbitMQ.Tests.TestSupport;

/// <summary>
/// Provides a RabbitMQ broker for the integration tests: the broker from the environment variable
/// <see cref="ConnectionStringVariable"/> if set, otherwise a container started via Testcontainers.
/// </summary>
public sealed class RabbitMqBrokerFixture : IAsyncLifetime
{
    public const string ConnectionStringVariable = "CLEANMESSAGEBUS_RABBITMQ";

    private RabbitMqContainer? container;

    public string ConnectionString { get; private set; } = string.Empty;

    public async Task InitializeAsync()
    {
        var external = Environment.GetEnvironmentVariable(ConnectionStringVariable);
        if (!string.IsNullOrWhiteSpace(external))
        {
            ConnectionString = external;
            return;
        }

        container = new RabbitMqBuilder().WithImage("rabbitmq:4.1").Build();
        await container.StartAsync();
        ConnectionString = container.GetConnectionString();
    }

    public async Task DisposeAsync()
    {
        if (container is not null)
        {
            await container.DisposeAsync();
        }
    }
}

[CollectionDefinition(Name)]
public sealed class RabbitMqCollection : ICollectionFixture<RabbitMqBrokerFixture>
{
    public const string Name = "RabbitMQ";
}