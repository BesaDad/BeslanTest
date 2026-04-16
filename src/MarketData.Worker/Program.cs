using MarketData.Application.Abstractions;
using MarketData.Application.Configuration;
using MarketData.Application.Services;
using MarketData.Infrastructure.Parsing;
using MarketData.Infrastructure.Persistence;
using MarketData.Infrastructure.Streaming;
using MarketData.Worker.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

var builder = Host.CreateApplicationBuilder(args);
ConfigureLogging(builder.Logging);

var marketDataOptions = LoadMarketDataOptions(builder.Configuration);
var connectionString = GetRequiredConnectionString(builder.Configuration);

RegisterCoreServices(builder.Services, marketDataOptions, connectionString);
RegisterExchangeParsers(builder.Services);
RegisterHostedServices(builder.Services, marketDataOptions);

using var host = builder.Build();
await host.Services.GetRequiredService<IDatabaseInitializer>().InitializeAsync(CancellationToken.None);
await host.RunAsync();

static void ConfigureLogging(ILoggingBuilder logging)
{
    logging.ClearProviders();
    logging.AddSimpleConsole(options =>
    {
        options.TimestampFormat = "HH:mm:ss ";
        options.SingleLine = true;
        options.IncludeScopes = false;
    });
}

static MarketDataOptions LoadMarketDataOptions(IConfiguration configuration)
{
    var options = configuration.GetSection(MarketDataOptions.SectionName).Get<MarketDataOptions>() ?? new MarketDataOptions();
    ValidateOptions(options);
    return options;
}

static string GetRequiredConnectionString(IConfiguration configuration)
{
    var connectionString = configuration.GetConnectionString("Postgres");
    return string.IsNullOrWhiteSpace(connectionString)
        ? throw new InvalidOperationException("ConnectionStrings:Postgres must be configured.")
        : connectionString;
}

static void RegisterCoreServices(IServiceCollection services, MarketDataOptions options, string connectionString)
{
    services.AddSingleton(options);
    services.AddSingleton<IClock, SystemClock>();
    services.AddSingleton<IngestionMetrics>();
    services.AddSingleton<IMetricsSnapshotProvider>(sp => sp.GetRequiredService<IngestionMetrics>());
    services.AddSingleton<ITickDeduplicator>(sp =>
        new InMemoryTickDeduplicator(options.DeduplicationWindow, sp.GetRequiredService<IClock>()));
    services.AddSingleton(new TickBatchingPolicy(
        options.Persistence.BatchSize,
        options.Persistence.FlushInterval));
    services.AddSingleton<IReconnectDelayStrategy>(_ =>
        new ExponentialBackoffReconnectDelayStrategy(options.Reconnect));
    services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));
    services.AddSingleton<TickBuffer>(sp =>
        new TickBuffer(options.ChannelCapacity, options.Sources.Count, sp.GetRequiredService<IngestionMetrics>()));
    services.AddSingleton<ITickRepository, PostgresTickRepository>();
    services.AddSingleton<IDatabaseInitializer, PostgresDatabaseInitializer>();
}

static void RegisterExchangeParsers(IServiceCollection services)
{
    services.AddKeyedSingleton<IExchangeMessageParser, ExchangeAMessageParser>("ex-a");
    services.AddKeyedSingleton<IExchangeMessageParser, ExchangeBMessageParser>("ex-b");
    services.AddKeyedSingleton<IExchangeMessageParser, ExchangeCMessageParser>("ex-c");
}

static void RegisterHostedServices(IServiceCollection services, MarketDataOptions options)
{
    services.AddHostedService<TickPersistenceService>();
    services.AddHostedService<MetricsLoggingService>();

    foreach (var source in options.Sources)
    {
        RegisterSourcePipeline(services, source);
    }
}

static void RegisterSourcePipeline(IServiceCollection services, ExchangeSourceOptions source)
{
    services.AddKeyedSingleton<IExchangeStreamClient>(source.Source, (sp, _) =>
        new WebSocketExchangeStreamClient(
            source,
            sp.GetRequiredService<IReconnectDelayStrategy>(),
            sp.GetRequiredService<IngestionMetrics>(),
            sp.GetRequiredService<ILogger<WebSocketExchangeStreamClient>>()));

    services.AddSingleton<IHostedService>(sp =>
        new ExchangeSourceIngestionService(
            sp.GetRequiredKeyedService<IExchangeStreamClient>(source.Source),
            sp.GetRequiredKeyedService<IExchangeMessageParser>(source.Source),
            sp.GetRequiredService<ITickDeduplicator>(),
            sp.GetRequiredService<TickBuffer>(),
            sp.GetRequiredService<IngestionMetrics>(),
            sp.GetRequiredService<IClock>(),
            sp.GetRequiredService<ILogger<ExchangeSourceIngestionService>>()));
}

static void ValidateOptions(MarketDataOptions options)
{
    HashSet<string> supportedSources = ["ex-a", "ex-b", "ex-c"];

    if (options.Sources.Count == 0)
    {
        throw new InvalidOperationException("At least one websocket source must be configured.");
    }

    foreach (var source in options.Sources)
    {
        if (string.IsNullOrWhiteSpace(source.Source))
        {
            throw new InvalidOperationException("Each source must define Source.");
        }

        if (string.IsNullOrWhiteSpace(source.Uri))
        {
            throw new InvalidOperationException($"Source '{source.Source}' must define Uri.");
        }

        if (!supportedSources.Contains(source.Source))
        {
            throw new InvalidOperationException($"Source '{source.Source}' is not supported. Supported sources: {string.Join(", ", supportedSources)}.");
        }
    }
}
