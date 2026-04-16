using MarketData.Application.Configuration;
using MarketData.Application.Services;

namespace MarketData.Tests.Services;

public sealed class ExponentialBackoffReconnectDelayStrategyTests
{
    [Fact]
    public void ShouldStayWithinConfiguredBounds()
    {
        var strategy = new ExponentialBackoffReconnectDelayStrategy(new ReconnectOptions
        {
            InitialDelaySeconds = 1,
            MaxDelaySeconds = 30,
            JitterMilliseconds = 250
        });

        var firstAttempt = strategy.GetDelay(1);
        var laterAttempt = strategy.GetDelay(12);

        Assert.InRange(firstAttempt, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1.25));
        Assert.InRange(laterAttempt, TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(30.25));
    }
}
