namespace MarketData.Application.Abstractions;

public interface IReconnectDelayStrategy
{
    TimeSpan GetDelay(int attempt);
}
