using MarketData.Domain.Monitoring;

namespace MarketData.Application.Abstractions;

public interface IMetricsSnapshotProvider
{
    MetricsSnapshot GetSnapshot();
}
