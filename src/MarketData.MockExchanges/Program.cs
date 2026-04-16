using System.Globalization;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.Logging;

var builder = WebApplication.CreateBuilder(args);
builder.Logging.ClearProviders();
builder.Logging.AddSimpleConsole(options =>
{
    options.TimestampFormat = "HH:mm:ss ";
    options.SingleLine = true;
});

var app = builder.Build();
app.UseWebSockets();

var definitions = new[]
{
    new MockExchangeDefinition(
        Source: "ex-a",
        Route: "/ws/ex-a",
        RatePerSecond: 30,
        DisconnectEvery: 0,
        DuplicateEvery: 17,
        Symbols: ["BTCUSDT", "ETHUSDT", "SOLUSDT"],
        Serializer: tick => JsonSerializer.Serialize(new
        {
            ticker = tick.Symbol,
            price = tick.Price,
            volume = tick.Volume,
            timestamp = tick.EventTimestampUtc
        })),
    new MockExchangeDefinition(
        Source: "ex-b",
        Route: "/ws/ex-b",
        RatePerSecond: 30,
        DisconnectEvery: 450,
        DuplicateEvery: 19,
        Symbols: ["BTC-USD", "ETH-USD", "SOL-USD"],
        Serializer: tick => JsonSerializer.Serialize(new
        {
            symbol = tick.Symbol,
            last = tick.Price,
            qty = tick.Volume,
            ts = tick.EventTimestampUtc.ToUnixTimeMilliseconds()
        })),
    new MockExchangeDefinition(
        Source: "ex-c",
        Route: "/ws/ex-c",
        RatePerSecond: 40,
        DisconnectEvery: 600,
        DuplicateEvery: 23,
        Symbols: ["XBTUSD", "ETHUSD", "SOLUSD"],
        Serializer: tick => JsonSerializer.Serialize(new
        {
            instrument = tick.Symbol,
            data = new
            {
                p = tick.Price.ToString("0.########", CultureInfo.InvariantCulture),
                v = tick.Volume.ToString("0.########", CultureInfo.InvariantCulture)
            },
            metadata = new
            {
                eventTs = tick.EventTimestampUtc
            }
        }))
};

foreach (var definition in definitions)
{
    app.Map(definition.Route, async context =>
    {
        if (!context.WebSockets.IsWebSocketRequest)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            await context.Response.WriteAsync("WebSocket request expected.");
            return;
        }

        using var socket = await context.WebSockets.AcceptWebSocketAsync();
        var logger = context.RequestServices.GetRequiredService<ILoggerFactory>().CreateLogger("MockExchange");
        await StreamExchangeAsync(context, socket, definition, logger);
    });
}

app.MapGet("/", () => Results.Ok(new
{
    service = "mock-exchanges",
    endpoints = definitions.Select(definition => new { definition.Source, definition.Route, definition.RatePerSecond })
}));

app.Run();

static async Task StreamExchangeAsync(HttpContext context, WebSocket socket, MockExchangeDefinition definition, ILogger logger)
{
    var closeAfter = context.Request.Query.TryGetValue("closeAfter", out var closeAfterValues) && int.TryParse(closeAfterValues, out var closeAfterOverride)
        ? closeAfterOverride
        : definition.DisconnectEvery;
    var duplicateEvery = context.Request.Query.TryGetValue("duplicateEvery", out var duplicateValues) && int.TryParse(duplicateValues, out var duplicateOverride)
        ? duplicateOverride
        : definition.DuplicateEvery;

    var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(1000d / definition.RatePerSecond));
    var generator = new MockTickGenerator(definition.Symbols);
    var messageNumber = 0;
    string? lastPayload = null;

    logger.LogInformation("Client connected to {Source} mock feed.", definition.Source);

    try
    {
        while (await timer.WaitForNextTickAsync(context.RequestAborted) && socket.State == WebSocketState.Open)
        {
            messageNumber++;

            if (closeAfter > 0 && messageNumber == closeAfter)
            {
                logger.LogWarning("Closing {Source} feed after {MessageNumber} messages to exercise reconnect logic.", definition.Source, messageNumber);
                await socket.CloseAsync(WebSocketCloseStatus.EndpointUnavailable, "Simulated disconnect", context.RequestAborted);
                return;
            }

            var payload = duplicateEvery > 0 && messageNumber % duplicateEvery == 0 && lastPayload is not null
                ? lastPayload
                : definition.Serializer(generator.NextTick());

            lastPayload = payload;
            await socket.SendAsync(Encoding.UTF8.GetBytes(payload), WebSocketMessageType.Text, true, context.RequestAborted);
        }
    }
    catch (OperationCanceledException)
    {
        logger.LogInformation("Client disconnected from {Source} mock feed.", definition.Source);
    }
    finally
    {
        timer.Dispose();
    }
}

internal sealed record MockExchangeDefinition(
    string Source,
    string Route,
    int RatePerSecond,
    int DisconnectEvery,
    int DuplicateEvery,
    string[] Symbols,
    Func<MockTick, string> Serializer);

internal sealed record MockTick(string Symbol, decimal Price, decimal Volume, DateTimeOffset EventTimestampUtc);

internal sealed class MockTickGenerator
{
    private readonly string[] _symbols;
    private readonly Dictionary<string, decimal> _prices;

    public MockTickGenerator(string[] symbols)
    {
        _symbols = symbols;
        _prices = symbols.ToDictionary(symbol => symbol, symbol => symbol switch
        {
            var s when s.Contains("BTC", StringComparison.OrdinalIgnoreCase) || s.Contains("XBT", StringComparison.OrdinalIgnoreCase) => 64_000m,
            var s when s.Contains("ETH", StringComparison.OrdinalIgnoreCase) => 3_100m,
            _ => 145m
        });
    }

    public MockTick NextTick()
    {
        var symbol = _symbols[Random.Shared.Next(_symbols.Length)];
        var delta = Math.Round((decimal)(Random.Shared.NextDouble() - 0.5d) * 12m, 4, MidpointRounding.AwayFromZero);
        _prices[symbol] = Math.Max(1m, _prices[symbol] + delta);
        var volume = Math.Round((decimal)(Random.Shared.NextDouble() * 5d) + 0.1m, 4, MidpointRounding.AwayFromZero);
        return new MockTick(symbol, _prices[symbol], volume, DateTimeOffset.UtcNow);
    }
}
