namespace MarketData.Application.Abstractions;

public interface IClock
{
    DateTimeOffset UtcNow { get; }
}
