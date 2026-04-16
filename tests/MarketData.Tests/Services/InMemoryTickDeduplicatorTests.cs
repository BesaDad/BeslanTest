using MarketData.Application.Services;
using MarketData.Domain.Models;
using MarketData.Tests.TestSupport;

namespace MarketData.Tests.Services;

public sealed class InMemoryTickDeduplicatorTests
{
    [Fact]
    public void ShouldRejectExactDuplicateInsideSlidingWindow()
    {
        var clock = new TestClock(DateTimeOffset.Parse("2026-04-08T18:30:00Z"));
        var deduplicator = new InMemoryTickDeduplicator(TimeSpan.FromSeconds(5), clock);
        var tick = NormalizedTick.Create("ex-a", "BTCUSDT", 100m, 2m, clock.UtcNow, clock.UtcNow, "{\"ticker\":\"BTCUSDT\"}");

        var first = deduplicator.ShouldProcess(tick);
        clock.Advance(TimeSpan.FromSeconds(2));
        var second = deduplicator.ShouldProcess(tick);

        Assert.True(first);
        Assert.False(second);
    }

    [Fact]
    public void ShouldAcceptSameTickAfterWindowExpires()
    {
        var clock = new TestClock(DateTimeOffset.Parse("2026-04-08T18:40:00Z"));
        var deduplicator = new InMemoryTickDeduplicator(TimeSpan.FromSeconds(5), clock);
        var tick = NormalizedTick.Create("ex-b", "ETH-USD", 200m, 1m, clock.UtcNow, clock.UtcNow, "{\"symbol\":\"ETH-USD\"}");

        Assert.True(deduplicator.ShouldProcess(tick));

        clock.Advance(TimeSpan.FromSeconds(6));
        Assert.True(deduplicator.ShouldProcess(tick));
    }
}
