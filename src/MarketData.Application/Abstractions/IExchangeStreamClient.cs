namespace MarketData.Application.Abstractions;

public interface IExchangeStreamClient
{
    string Source { get; }

    Task RunAsync(Func<string, CancellationToken, ValueTask> onMessage, CancellationToken cancellationToken);
}
