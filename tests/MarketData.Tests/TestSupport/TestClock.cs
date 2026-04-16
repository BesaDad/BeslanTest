using MarketData.Application.Abstractions;

namespace MarketData.Tests.TestSupport;

internal sealed class TestClock : IClock
{
    public TestClock(DateTimeOffset initialUtcNow)
    {
        UtcNow = initialUtcNow;
    }

    public DateTimeOffset UtcNow { get; private set; }

    public void Advance(TimeSpan by) => UtcNow = UtcNow.Add(by);

    public void Set(DateTimeOffset value) => UtcNow = value;
}
