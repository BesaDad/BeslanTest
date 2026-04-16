using MarketData.Application.Services;

namespace MarketData.Tests.Services;

public sealed class TickBatchingPolicyTests
{
    [Fact]
    public void ShouldFlushWhenBatchSizeReached()
    {
        var policy = new TickBatchingPolicy(100, TimeSpan.FromMilliseconds(200));
        var startedAt = DateTimeOffset.Parse("2026-04-08T18:50:00Z");

        var shouldFlush = policy.ShouldFlush(100, startedAt, startedAt.AddMilliseconds(5));

        Assert.True(shouldFlush);
    }

    [Fact]
    public void ShouldFlushWhenFlushIntervalElapsed()
    {
        var policy = new TickBatchingPolicy(100, TimeSpan.FromMilliseconds(200));
        var startedAt = DateTimeOffset.Parse("2026-04-08T18:55:00Z");

        var shouldFlush = policy.ShouldFlush(12, startedAt, startedAt.AddMilliseconds(250));

        Assert.True(shouldFlush);
    }
}
