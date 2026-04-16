using System.Collections.Concurrent;
using MarketData.Application.Abstractions;
using MarketData.Domain.Models;

namespace MarketData.Application.Services;

public sealed class InMemoryTickDeduplicator : ITickDeduplicator
{
    private const int CleanupInterval = 128;

    private readonly ConcurrentDictionary<string, DateTimeOffset> _entries = new(StringComparer.Ordinal);
    private readonly TimeSpan _deduplicationWindow;
    private readonly IClock _clock;
    private int _cleanupCounter;

    public InMemoryTickDeduplicator(TimeSpan deduplicationWindow, IClock clock)
    {
        if (deduplicationWindow <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(deduplicationWindow));
        }

        _deduplicationWindow = deduplicationWindow;
        _clock = clock;
    }

    public bool ShouldProcess(NormalizedTick tick)
    {
        ArgumentNullException.ThrowIfNull(tick);

        var now = _clock.UtcNow;
        var cacheKey = $"{tick.Source}:{tick.DedupeKey}";
        var shouldProcess = false;

        _entries.AddOrUpdate(
            cacheKey,
            _ =>
            {
                shouldProcess = true;
                return now;
            },
            (_, existing) =>
            {
                if (now - existing <= _deduplicationWindow)
                {
                    shouldProcess = false;
                    return existing;
                }

                shouldProcess = true;
                return now;
            });

        MaybeCleanup(now);
        return shouldProcess;
    }

    private void MaybeCleanup(DateTimeOffset now)
    {
        if (Interlocked.Increment(ref _cleanupCounter) % CleanupInterval != 0)
        {
            return;
        }

        var threshold = now - _deduplicationWindow;
        foreach (var entry in _entries)
        {
            if (entry.Value < threshold)
            {
                _entries.TryRemove(entry.Key, out _);
            }
        }
    }
}
