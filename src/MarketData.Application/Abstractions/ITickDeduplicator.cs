using MarketData.Domain.Models;

namespace MarketData.Application.Abstractions;

public interface ITickDeduplicator
{
    bool ShouldProcess(NormalizedTick tick);
}
