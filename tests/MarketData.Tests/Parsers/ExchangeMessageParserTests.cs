using System.Globalization;
using System.Text.Json;
using MarketData.Infrastructure.Parsing;

namespace MarketData.Tests.Parsers;

public sealed class ExchangeMessageParserTests
{
    [Fact]
    public void ExchangeAParser_NormalizesPayload()
    {
        var parser = new ExchangeAMessageParser();
        var timestamp = DateTimeOffset.Parse("2026-04-08T18:00:00Z", CultureInfo.InvariantCulture);
        var payload = JsonSerializer.Serialize(new
        {
            ticker = "BTCUSDT",
            price = 64123.45m,
            volume = 0.91m,
            timestamp
        });

        var tick = parser.Parse(payload, timestamp.AddMilliseconds(5));

        Assert.Equal("ex-a", tick.Source);
        Assert.Equal("BTCUSDT", tick.Symbol);
        Assert.Equal(64123.45m, tick.Price);
        Assert.Equal(0.91m, tick.Volume);
        Assert.Equal(timestamp, tick.EventTimestampUtc);
        Assert.False(string.IsNullOrWhiteSpace(tick.DedupeKey));
    }

    [Fact]
    public void ExchangeBParser_NormalizesUnixMilliseconds()
    {
        var parser = new ExchangeBMessageParser();
        var timestamp = DateTimeOffset.Parse("2026-04-08T18:10:00Z", CultureInfo.InvariantCulture);
        var payload = JsonSerializer.Serialize(new
        {
            symbol = "ETH-USD",
            last = 3123.12m,
            qty = 4.2m,
            ts = timestamp.ToUnixTimeMilliseconds()
        });

        var tick = parser.Parse(payload, timestamp.AddMilliseconds(10));

        Assert.Equal("ex-b", tick.Source);
        Assert.Equal("ETH-USD", tick.Symbol);
        Assert.Equal(3123.12m, tick.Price);
        Assert.Equal(4.2m, tick.Volume);
        Assert.Equal(timestamp, tick.EventTimestampUtc);
    }

    [Fact]
    public void ExchangeCParser_NormalizesNestedStringPayload()
    {
        var parser = new ExchangeCMessageParser();
        var timestamp = DateTimeOffset.Parse("2026-04-08T18:20:00Z", CultureInfo.InvariantCulture);
        var payload = JsonSerializer.Serialize(new
        {
            instrument = "SOLUSD",
            data = new
            {
                p = 145.22m.ToString("0.########", CultureInfo.InvariantCulture),
                v = 12.55m.ToString("0.########", CultureInfo.InvariantCulture)
            },
            metadata = new
            {
                eventTs = timestamp
            }
        });

        var tick = parser.Parse(payload, timestamp.AddMilliseconds(10));

        Assert.Equal("ex-c", tick.Source);
        Assert.Equal("SOLUSD", tick.Symbol);
        Assert.Equal(145.22m, tick.Price);
        Assert.Equal(12.55m, tick.Volume);
        Assert.Equal(timestamp, tick.EventTimestampUtc);
    }
}
