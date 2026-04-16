namespace MarketData.Application.Services;

public sealed class TickBatchingPolicy
{
    public TickBatchingPolicy(int batchSize, TimeSpan flushInterval)
    {
        if (batchSize <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(batchSize));
        }

        if (flushInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(flushInterval));
        }

        BatchSize = batchSize;
        FlushInterval = flushInterval;
    }

    public int BatchSize { get; }

    public TimeSpan FlushInterval { get; }

    public bool ShouldFlush(int itemCount, DateTimeOffset? firstBufferedAtUtc, DateTimeOffset nowUtc)
    {
        if (itemCount <= 0)
        {
            return false;
        }

        if (itemCount >= BatchSize)
        {
            return true;
        }

        if (!firstBufferedAtUtc.HasValue)
        {
            return false;
        }

        return nowUtc - firstBufferedAtUtc.Value >= FlushInterval;
    }

    public TimeSpan GetRemainingDelay(DateTimeOffset firstBufferedAtUtc, DateTimeOffset nowUtc)
    {
        var elapsed = nowUtc - firstBufferedAtUtc;
        return elapsed >= FlushInterval ? TimeSpan.Zero : FlushInterval - elapsed;
    }
}
