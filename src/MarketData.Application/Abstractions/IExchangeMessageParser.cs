using MarketData.Domain.Models;

namespace MarketData.Application.Abstractions;

public interface IExchangeMessageParser
{
    string Source { get; }

    NormalizedTick Parse(string rawPayload, DateTimeOffset receivedAtUtc);
}
