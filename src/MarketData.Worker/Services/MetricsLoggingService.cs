using MarketData.Application.Abstractions;
using MarketData.Application.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace MarketData.Worker.Services;

public sealed class MetricsLoggingService : BackgroundService
{
    private readonly IMetricsSnapshotProvider _metricsSnapshotProvider;
    private readonly MarketDataOptions _options;
    private readonly ILogger<MetricsLoggingService> _logger;

    public MetricsLoggingService(
        IMetricsSnapshotProvider metricsSnapshotProvider,
        MarketDataOptions options,
        ILogger<MetricsLoggingService> logger)
    {
        _metricsSnapshotProvider = metricsSnapshotProvider;
        _options = options;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(_options.MetricsLogInterval);
        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            var snapshot = _metricsSnapshotProvider.GetSnapshot();
            _logger.LogInformation(
                "Metrics | received={Received} deduplicated={Deduplicated} persisted={Persisted} errors={Errors} queueDepth={QueueDepth} activeConnections={ActiveConnections}",
                snapshot.ReceivedTicks,
                snapshot.DeduplicatedTicks,
                snapshot.PersistedTicks,
                snapshot.ErrorCount,
                snapshot.QueueDepth,
                snapshot.ActiveConnections);
        }
    }
}
