using MarketData.Domain.Models;

namespace MarketData.Application.Abstractions;

public interface ITickRepository
{
    Task<int> PersistBatchAsync(IReadOnlyCollection<NormalizedTick> ticks, CancellationToken cancellationToken);
}
