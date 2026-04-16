using System.Collections.Concurrent;
using System.Threading;
using MarketData.Application.Abstractions;
using MarketData.Domain.Monitoring;

namespace MarketData.Application.Services;

public sealed class IngestionMetrics : IMetricsSnapshotProvider
{
    private readonly ConcurrentDictionary<string, byte> _connectedSources = new(StringComparer.OrdinalIgnoreCase);
    private long _receivedTicks;
    private long _deduplicatedTicks;
    private long _persistedTicks;
    private long _errorCount;
    private long _queueDepth;

    public void IncrementReceived() => Interlocked.Increment(ref _receivedTicks);

    public void IncrementDeduplicated() => Interlocked.Increment(ref _deduplicatedTicks);

    public void IncrementPersisted(int count)
    {
        if (count > 0)
        {
            Interlocked.Add(ref _persistedTicks, count);
        }
    }

    public void IncrementErrors() => Interlocked.Increment(ref _errorCount);

    public void IncrementQueueDepth() => Interlocked.Increment(ref _queueDepth);

    public void DecrementQueueDepth()
    {
        while (true)
        {
            var currentDepth = Interlocked.Read(ref _queueDepth);
            if (currentDepth == 0)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref _queueDepth, currentDepth - 1, currentDepth) == currentDepth)
            {
                return;
            }
        }
    }

    public void MarkConnected(string source)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(source);
        _connectedSources[source] = 1;
    }

    public void MarkDisconnected(string source)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(source);
        _connectedSources.TryRemove(source, out _);
    }

    public MetricsSnapshot GetSnapshot() => new(
        DateTimeOffset.UtcNow,
        Interlocked.Read(ref _receivedTicks),
        Interlocked.Read(ref _deduplicatedTicks),
        Interlocked.Read(ref _persistedTicks),
        Interlocked.Read(ref _errorCount),
        Interlocked.Read(ref _queueDepth),
        _connectedSources.Count);
}
