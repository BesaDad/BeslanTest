using MarketData.Application.Abstractions;
using MarketData.Application.Services;
using MarketData.Domain.Models;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace MarketData.Worker.Services;

public sealed class TickPersistenceService : BackgroundService
{
    private static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(2);

    private readonly TickBuffer _tickBuffer;
    private readonly ITickRepository _repository;
    private readonly TickBatchingPolicy _batchingPolicy;
    private readonly IClock _clock;
    private readonly IngestionMetrics _metrics;
    private readonly ILogger<TickPersistenceService> _logger;

    public TickPersistenceService(
        TickBuffer tickBuffer,
        ITickRepository repository,
        TickBatchingPolicy batchingPolicy,
        IClock clock,
        IngestionMetrics metrics,
        ILogger<TickPersistenceService> logger)
    {
        _tickBuffer = tickBuffer;
        _repository = repository;
        _batchingPolicy = batchingPolicy;
        _clock = clock;
        _metrics = metrics;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var batch = new List<NormalizedTick>(_batchingPolicy.BatchSize);
        DateTimeOffset? batchStartedAtUtc = null;

        while (await _tickBuffer.WaitToReadAsync())
        {
            ReadAvailableTicks(batch, ref batchStartedAtUtc);
            if (ShouldFlush(batch.Count, batchStartedAtUtc))
            {
                await FlushBatchAsync(batch, stoppingToken);
                batchStartedAtUtc = null;
                continue;
            }

            if (batch.Count == 0)
            {
                continue;
            }

            await WaitForMoreTicksOrFlushAsync(batchStartedAtUtc!.Value, stoppingToken);
            ReadAvailableTicks(batch, ref batchStartedAtUtc);
            if (ShouldFlush(batch.Count, batchStartedAtUtc))
            {
                await FlushBatchAsync(batch, stoppingToken);
                batchStartedAtUtc = null;
            }
        }

        if (batch.Count > 0)
        {
            await FlushBatchAsync(batch, stoppingToken);
        }
    }

    private bool ShouldFlush(int itemCount, DateTimeOffset? batchStartedAtUtc)
        => _batchingPolicy.ShouldFlush(itemCount, batchStartedAtUtc, _clock.UtcNow);

    private void ReadAvailableTicks(List<NormalizedTick> batch, ref DateTimeOffset? batchStartedAtUtc)
    {
        while (batch.Count < _batchingPolicy.BatchSize && _tickBuffer.TryRead(out var tick))
        {
            batch.Add(tick!);
            batchStartedAtUtc ??= _clock.UtcNow;
        }
    }

    private async Task WaitForMoreTicksOrFlushAsync(DateTimeOffset batchStartedAtUtc, CancellationToken cancellationToken)
    {
        var dataAvailableTask = _tickBuffer.WaitToReadAsync().AsTask();
        var flushDelay = _batchingPolicy.GetRemainingDelay(batchStartedAtUtc, _clock.UtcNow);
        var delayTask = Task.Delay(flushDelay, cancellationToken);

        await Task.WhenAny(dataAvailableTask, delayTask);
    }

    private async Task FlushBatchAsync(List<NormalizedTick> batch, CancellationToken cancellationToken)
    {
        while (batch.Count > 0)
        {
            try
            {
                var inserted = await _repository.PersistBatchAsync(batch, cancellationToken);
                _metrics.IncrementPersisted(inserted);
                _logger.LogInformation("Persisted batch of {BatchCount} ticks ({Inserted} inserted, duplicates ignored by DB: {Ignored}).", batch.Count, inserted, batch.Count - inserted);
                batch.Clear();
                return;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _metrics.IncrementErrors();
                _logger.LogError(ex, "Failed to persist batch of {BatchCount} ticks. Retrying in {RetryDelay}.", batch.Count, RetryDelay);
                await Task.Delay(RetryDelay, cancellationToken);
            }
        }
    }
}
