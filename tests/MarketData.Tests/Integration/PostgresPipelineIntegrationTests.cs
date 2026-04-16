using System.Globalization;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using MarketData.Application.Abstractions;
using MarketData.Application.Configuration;
using MarketData.Application.Services;
using MarketData.Infrastructure.Parsing;
using MarketData.Infrastructure.Persistence;
using MarketData.Infrastructure.Streaming;
using MarketData.Worker.Services;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Xunit.Abstractions;
using Xunit.Sdk;

namespace MarketData.Tests.Integration;

public sealed class PostgresPipelineIntegrationTests
{
    private readonly ITestOutputHelper _output;

    public PostgresPipelineIntegrationTests(ITestOutputHelper output)
    {
        _output = output;
    }

    [Fact]
    public async Task Pipeline_ShouldPersistUniqueTicksAcrossThreeSources()
    {
        var connectionString = GetIntegrationConnectionStringOrSkip("integration scenario");
        if (connectionString is null)
        {
            return;
        }

        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        var initializer = new PostgresDatabaseInitializer(dataSource);
        await initializer.InitializeAsync(CancellationToken.None);
        await ResetDatabaseAsync(dataSource);

        var baseTime = DateTimeOffset.Parse("2026-04-08T19:00:00Z", CultureInfo.InvariantCulture);
        var exchangeAPayloads = new[]
        {
            CreateExchangeAPayload("BTCUSDT", 64000.10m, 0.5m, baseTime),
            CreateExchangeAPayload("BTCUSDT", 64000.10m, 0.5m, baseTime),
            CreateExchangeAPayload("ETHUSDT", 3100.20m, 1.2m, baseTime.AddSeconds(1)),
            CreateExchangeAPayload("SOLUSDT", 145.12m, 2.4m, baseTime.AddSeconds(2)),
            CreateExchangeAPayload("BTCUSDT", 64010.10m, 0.7m, baseTime.AddSeconds(3))
        };

        var exchangeBPayloads = new[]
        {
            CreateExchangeBPayload("BTC-USD", 64001.00m, 0.3m, baseTime),
            CreateExchangeBPayload("ETH-USD", 3101.00m, 1.1m, baseTime.AddSeconds(1)),
            CreateExchangeBPayload("SOL-USD", 146.00m, 3.1m, baseTime.AddSeconds(2)),
            CreateExchangeBPayload("BTC-USD", 64002.00m, 0.4m, baseTime.AddSeconds(3)),
            CreateExchangeBPayload("ETH-USD", 3102.00m, 1.5m, baseTime.AddSeconds(4))
        };

        var exchangeCPayloads = new[]
        {
            CreateExchangeCPayload("XBTUSD", 63999.99m, 0.2m, baseTime),
            CreateExchangeCPayload("ETHUSD", 3099.99m, 0.9m, baseTime.AddSeconds(1)),
            CreateExchangeCPayload("SOLUSD", 144.99m, 2.2m, baseTime.AddSeconds(2)),
            CreateExchangeCPayload("XBTUSD", 64003.50m, 0.6m, baseTime.AddSeconds(3)),
            CreateExchangeCPayload("ETHUSD", 3103.25m, 1.8m, baseTime.AddSeconds(4))
        };

        await using var server = await TestSupport.TestWebSocketServer.StartAsync(
            StreamingEndpoint("/ws/ex-a", exchangeAPayloads),
            StreamingEndpoint("/ws/ex-b", exchangeBPayloads),
            StreamingEndpoint("/ws/ex-c", exchangeCPayloads));

        var metrics = new IngestionMetrics();
        var clock = new SystemClock();
        var buffer = new TickBuffer(512, 3, metrics);
        var repository = new PostgresTickRepository(dataSource, NullLogger<PostgresTickRepository>.Instance);
        var persistenceService = new TickPersistenceService(
            buffer,
            repository,
            new TickBatchingPolicy(10, TimeSpan.FromMilliseconds(100)),
            clock,
            metrics,
            NullLogger<TickPersistenceService>.Instance);

        var sourceServices = new[]
        {
            CreateSourceService("ex-a", server.GetUri("/ws/ex-a").ToString(), new ExchangeAMessageParser(), buffer, metrics, clock),
            CreateSourceService("ex-b", server.GetUri("/ws/ex-b").ToString(), new ExchangeBMessageParser(), buffer, metrics, clock),
            CreateSourceService("ex-c", server.GetUri("/ws/ex-c").ToString(), new ExchangeCMessageParser(), buffer, metrics, clock)
        };

        await persistenceService.StartAsync(CancellationToken.None);
        foreach (var service in sourceServices)
        {
            await service.StartAsync(CancellationToken.None);
        }

        try
        {
            await WaitForAsync(async () => await CountRowsAsync(dataSource) >= 14, TimeSpan.FromSeconds(10));
            Assert.Equal(14, await CountRowsAsync(dataSource));
        }
        finally
        {
            foreach (var service in sourceServices)
            {
                await service.StopAsync(CancellationToken.None);
            }

            await persistenceService.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Pipeline_ShouldReconnectAndContinueAfterSocketDisconnect()
    {
        var connectionString = GetIntegrationConnectionStringOrSkip("reconnect scenario");
        if (connectionString is null)
        {
            return;
        }

        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        var initializer = new PostgresDatabaseInitializer(dataSource);
        await initializer.InitializeAsync(CancellationToken.None);
        await ResetDatabaseAsync(dataSource);

        var baseTime = DateTimeOffset.Parse("2026-04-08T19:30:00Z", CultureInfo.InvariantCulture);
        var connectionCount = 0;
        var emittedMessages = 0;

        await using var server = await TestSupport.TestWebSocketServer.StartAsync(
            new TestSupport.TestWebSocketEndpoint("/ws/ex-b", async (_, socket, cancellationToken) =>
            {
                Interlocked.Increment(ref connectionCount);

                for (var i = 0; i < 2; i++)
                {
                    var sequence = Interlocked.Increment(ref emittedMessages);
                    var payload = CreateExchangeBPayload(
                        "BTC-USD",
                        64000m + sequence,
                        0.5m + sequence,
                        baseTime.AddSeconds(sequence));

                    await socket.SendAsync(Encoding.UTF8.GetBytes(payload), WebSocketMessageType.Text, true, cancellationToken);
                    await Task.Delay(50, cancellationToken);
                }

                await socket.CloseAsync(WebSocketCloseStatus.EndpointUnavailable, "Force reconnect", cancellationToken);
            }));

        var metrics = new IngestionMetrics();
        var clock = new SystemClock();
        var buffer = new TickBuffer(128, 1, metrics);
        var repository = new PostgresTickRepository(dataSource, NullLogger<PostgresTickRepository>.Instance);
        var persistenceService = new TickPersistenceService(
            buffer,
            repository,
            new TickBatchingPolicy(4, TimeSpan.FromMilliseconds(100)),
            clock,
            metrics,
            NullLogger<TickPersistenceService>.Instance);

        var sourceService = CreateSourceService(
            "ex-b",
            server.GetUri("/ws/ex-b").ToString(),
            new ExchangeBMessageParser(),
            buffer,
            metrics,
            clock,
            reconnectDelayStrategy: new TestSupport.FixedReconnectDelayStrategy(TimeSpan.FromMilliseconds(25)));

        await persistenceService.StartAsync(CancellationToken.None);
        await sourceService.StartAsync(CancellationToken.None);

        try
        {
            await WaitForAsync(async () => await CountRowsAsync(dataSource) >= 4, TimeSpan.FromSeconds(10));
            Assert.Equal(4, await CountRowsAsync(dataSource));
            Assert.True(connectionCount >= 2, $"Expected at least two websocket connections, but got {connectionCount}.");
        }
        finally
        {
            await sourceService.StopAsync(CancellationToken.None);
            await persistenceService.StopAsync(CancellationToken.None);
        }
    }

    private static ExchangeSourceIngestionService CreateSourceService(
        string source,
        string uri,
        IExchangeMessageParser parser,
        TickBuffer buffer,
        IngestionMetrics metrics,
        IClock clock,
        IReconnectDelayStrategy? reconnectDelayStrategy = null)
    {
        var client = new WebSocketExchangeStreamClient(
            new ExchangeSourceOptions { Source = source, Uri = uri },
            reconnectDelayStrategy ?? new TestSupport.FixedReconnectDelayStrategy(TimeSpan.FromMilliseconds(50)),
            metrics,
            NullLogger<WebSocketExchangeStreamClient>.Instance);

        return new ExchangeSourceIngestionService(
            client,
            parser,
            new InMemoryTickDeduplicator(TimeSpan.FromSeconds(5), clock),
            buffer,
            metrics,
            clock,
            NullLogger<ExchangeSourceIngestionService>.Instance);
    }

    private string? GetIntegrationConnectionStringOrSkip(string scenarioName)
    {
        var connectionString = Environment.GetEnvironmentVariable("POSTGRES_TEST_CONNECTION_STRING");
        if (!string.IsNullOrWhiteSpace(connectionString))
        {
            return connectionString;
        }

        _output.WriteLine($"POSTGRES_TEST_CONNECTION_STRING is not set. Skipping {scenarioName}.");
        return null;
    }

    private static async Task ResetDatabaseAsync(NpgsqlDataSource dataSource)
    {
        await using var command = dataSource.CreateCommand(
            """
            DROP TABLE IF EXISTS ticks_raw;
            """);
        await command.ExecuteNonQueryAsync();

        var initializer = new PostgresDatabaseInitializer(dataSource);
        await initializer.InitializeAsync(CancellationToken.None);
    }

    private static async Task<int> CountRowsAsync(NpgsqlDataSource dataSource)
    {
        await using var command = dataSource.CreateCommand("SELECT COUNT(*) FROM ticks_raw;");
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    private static async Task WaitForAsync(Func<Task<bool>> condition, TimeSpan timeout)
    {
        var startedAt = DateTime.UtcNow;
        while (DateTime.UtcNow - startedAt < timeout)
        {
            if (await condition())
            {
                return;
            }

            await Task.Delay(100);
        }

        throw new XunitException($"Timed out after {timeout} waiting for condition.");
    }

    private static TestSupport.TestWebSocketEndpoint StreamingEndpoint(string path, IReadOnlyList<string> payloads)
        => new(path, async (_, socket, cancellationToken) =>
        {
            foreach (var payload in payloads)
            {
                await socket.SendAsync(Encoding.UTF8.GetBytes(payload), WebSocketMessageType.Text, true, cancellationToken);
                await Task.Delay(30, cancellationToken);
            }

            await Task.Delay(Timeout.Infinite, cancellationToken);
        });

    private static string CreateExchangeAPayload(string symbol, decimal price, decimal volume, DateTimeOffset timestamp)
        => JsonSerializer.Serialize(new { ticker = symbol, price, volume, timestamp });

    private static string CreateExchangeBPayload(string symbol, decimal price, decimal volume, DateTimeOffset timestamp)
        => JsonSerializer.Serialize(new { symbol, last = price, qty = volume, ts = timestamp.ToUnixTimeMilliseconds() });

    private static string CreateExchangeCPayload(string symbol, decimal price, decimal volume, DateTimeOffset timestamp)
        => JsonSerializer.Serialize(new
        {
            instrument = symbol,
            data = new
            {
                p = price.ToString("0.########", CultureInfo.InvariantCulture),
                v = volume.ToString("0.########", CultureInfo.InvariantCulture)
            },
            metadata = new
            {
                eventTs = timestamp
            }
        });
}
