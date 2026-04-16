using MarketData.Application.Abstractions;
using MarketData.Domain.Models;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace MarketData.Infrastructure.Persistence;

public sealed class PostgresTickRepository : ITickRepository
{
    private const string InsertSql =
        """
        INSERT INTO ticks_raw (
            source,
            symbol,
            price,
            volume,
            event_timestamp,
            received_at,
            dedupe_key,
            raw_payload)
        VALUES (
            @source,
            @symbol,
            @price,
            @volume,
            @event_timestamp,
            @received_at,
            @dedupe_key,
            @raw_payload)
        ON CONFLICT (source, dedupe_key) DO NOTHING;
        """;

    private readonly NpgsqlDataSource _dataSource;
    private readonly ILogger<PostgresTickRepository> _logger;

    public PostgresTickRepository(NpgsqlDataSource dataSource, ILogger<PostgresTickRepository> logger)
    {
        _dataSource = dataSource;
        _logger = logger;
    }

    public async Task<int> PersistBatchAsync(IReadOnlyCollection<NormalizedTick> ticks, CancellationToken cancellationToken)
    {
        if (ticks.Count == 0)
        {
            return 0;
        }

        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var batch = new NpgsqlBatch(connection);

        foreach (var tick in ticks)
        {
            batch.BatchCommands.Add(CreateInsertCommand(tick));
        }

        var insertedRows = await batch.ExecuteNonQueryAsync(cancellationToken);
        _logger.LogDebug("Persisted {InsertedRows} rows out of {BatchSize} ticks.", insertedRows, ticks.Count);
        return insertedRows;
    }

    private static NpgsqlBatchCommand CreateInsertCommand(NormalizedTick tick)
    {
        var command = new NpgsqlBatchCommand(InsertSql);
        command.Parameters.AddWithValue("source", tick.Source);
        command.Parameters.AddWithValue("symbol", tick.Symbol);
        command.Parameters.AddWithValue("price", tick.Price);
        command.Parameters.AddWithValue("volume", tick.Volume);
        command.Parameters.AddWithValue("event_timestamp", tick.EventTimestampUtc);
        command.Parameters.AddWithValue("received_at", tick.ReceivedAtUtc);
        command.Parameters.AddWithValue("dedupe_key", tick.DedupeKey);
        command.Parameters.Add(new NpgsqlParameter("raw_payload", NpgsqlDbType.Jsonb) { Value = tick.RawPayload });
        return command;
    }
}
