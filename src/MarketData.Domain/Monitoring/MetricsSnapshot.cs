namespace MarketData.Domain.Monitoring;

public sealed record MetricsSnapshot(
    DateTimeOffset CapturedAtUtc,
    long ReceivedTicks,
    long DeduplicatedTicks,
    long PersistedTicks,
    long ErrorCount,
    long QueueDepth,
    int ActiveConnections);
