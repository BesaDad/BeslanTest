namespace MarketData.Application.Configuration;

public sealed class MarketDataOptions
{
    public const string SectionName = "MarketData";

    public int ChannelCapacity { get; set; } = 5_000;

    public TimeSpan DeduplicationWindow { get; set; } = TimeSpan.FromSeconds(5);

    public TimeSpan MetricsLogInterval { get; set; } = TimeSpan.FromSeconds(5);

    public PersistenceOptions Persistence { get; set; } = new();

    public ReconnectOptions Reconnect { get; set; } = new();

    public List<ExchangeSourceOptions> Sources { get; set; } = [];
}

public sealed class PersistenceOptions
{
    public int BatchSize { get; set; } = 100;

    public TimeSpan FlushInterval { get; set; } = TimeSpan.FromMilliseconds(200);
}

public sealed class ReconnectOptions
{
    public int InitialDelaySeconds { get; set; } = 1;

    public int MaxDelaySeconds { get; set; } = 30;

    public int JitterMilliseconds { get; set; } = 250;
}

public sealed class ExchangeSourceOptions
{
    public string Source { get; set; } = string.Empty;

    public string Uri { get; set; } = string.Empty;
}
