using MarketData.Application.Abstractions;
using Npgsql;

namespace MarketData.Infrastructure.Persistence;

public sealed class PostgresDatabaseInitializer : IDatabaseInitializer
{
    private const string InitializationSql = """
        CREATE TABLE IF NOT EXISTS ticks_raw (
            id BIGSERIAL PRIMARY KEY,
            source TEXT NOT NULL,
            symbol TEXT NOT NULL,
            price NUMERIC(18,8) NOT NULL,
            volume NUMERIC(18,8) NOT NULL,
            event_timestamp TIMESTAMPTZ NOT NULL,
            received_at TIMESTAMPTZ NOT NULL,
            dedupe_key TEXT NOT NULL,
            raw_payload JSONB NOT NULL
        );

        CREATE UNIQUE INDEX IF NOT EXISTS ux_ticks_raw_source_dedupe_key
            ON ticks_raw (source, dedupe_key);

        CREATE INDEX IF NOT EXISTS ix_ticks_raw_symbol_event_timestamp_desc
            ON ticks_raw (symbol, event_timestamp DESC);
        """;

    private readonly NpgsqlDataSource _dataSource;

    public PostgresDatabaseInitializer(NpgsqlDataSource dataSource)
    {
        _dataSource = dataSource;
    }

    public async Task InitializeAsync(CancellationToken cancellationToken)
    {
        await using var command = _dataSource.CreateCommand(InitializationSql);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
