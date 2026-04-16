using MarketData.Application.Abstractions;

namespace MarketData.Tests.TestSupport;

internal sealed class FixedReconnectDelayStrategy : IReconnectDelayStrategy
{
    private readonly TimeSpan _delay;

    public FixedReconnectDelayStrategy(TimeSpan delay)
    {
        _delay = delay;
    }

    public TimeSpan GetDelay(int attempt) => _delay;
}
