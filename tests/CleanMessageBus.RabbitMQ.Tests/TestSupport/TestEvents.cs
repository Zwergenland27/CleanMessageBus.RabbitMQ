using CleanMessageBus.Abstractions;

namespace CleanMessageBus.RabbitMQ.Tests.TestSupport;

public sealed record OrderPlaced(Guid OrderId) : IDomainEvent;

public sealed record OrderCancelled(Guid OrderId, string Reason) : IDomainEvent;

public sealed record PaymentReceived(Guid PaymentId) : IIntegrationEvent;

public sealed record PaymentRefunded(Guid PaymentId, decimal Amount) : IIntegrationEvent;