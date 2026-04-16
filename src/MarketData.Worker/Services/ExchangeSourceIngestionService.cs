using MarketData.Application.Abstractions;
using MarketData.Application.Services;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace MarketData.Worker.Services;

public sealed class ExchangeSourceIngestionService : BackgroundService
{
    private readonly IExchangeStreamClient _streamClient;
    private readonly IExchangeMessageParser _parser;
    private readonly ITickDeduplicator _deduplicator;
    private readonly TickBuffer _tickBuffer;
    private readonly IngestionMetrics _metrics;
    private readonly IClock _clock;
    private readonly ILogger<ExchangeSourceIngestionService> _logger;

    public ExchangeSourceIngestionService(
        IExchangeStreamClient streamClient,
        IExchangeMessageParser parser,
        ITickDeduplicator deduplicator,
        TickBuffer tickBuffer,
        IngestionMetrics metrics,
        IClock clock,
        ILogger<ExchangeSourceIngestionService> logger)
    {
        _streamClient = streamClient;
        _parser = parser;
        _deduplicator = deduplicator;
        _tickBuffer = tickBuffer;
        _metrics = metrics;
        _clock = clock;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Starting ingestion pipeline for {Source}.", _streamClient.Source);

        try
        {
            await _streamClient.RunAsync(ProcessPayloadAsync, stoppingToken);
        }
        finally
        {
            _tickBuffer.ProducerCompleted();
            _logger.LogInformation("Stopped ingestion pipeline for {Source}.", _streamClient.Source);
        }
    }

    private async ValueTask ProcessPayloadAsync(string rawPayload, CancellationToken cancellationToken)
    {
        _metrics.IncrementReceived();

        try
        {
            var normalizedTick = _parser.Parse(rawPayload, _clock.UtcNow);
            if (!_deduplicator.ShouldProcess(normalizedTick))
            {
                _metrics.IncrementDeduplicated();
                return;
            }

            await _tickBuffer.EnqueueAsync(normalizedTick, cancellationToken);
        }
        catch (Exception ex)
        {
            _metrics.IncrementErrors();
            _logger.LogError(ex, "Failed to process message from {Source}. Payload: {Payload}", _streamClient.Source, rawPayload);
        }
    }
}
