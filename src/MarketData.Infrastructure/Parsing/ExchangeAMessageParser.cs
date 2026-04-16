using System.Text.Json;
using MarketData.Application.Abstractions;
using MarketData.Domain.Models;

namespace MarketData.Infrastructure.Parsing;

public sealed class ExchangeAMessageParser : IExchangeMessageParser
{
    public string Source => "ex-a";

    public NormalizedTick Parse(string rawPayload, DateTimeOffset receivedAtUtc)
    {
        using var document = JsonDocument.Parse(rawPayload);
        var root = document.RootElement;

        var symbol = GetRequiredString(root, "ticker", "Exchange A payload does not contain ticker.");
        var price = root.GetProperty("price").GetDecimal();
        var volume = root.GetProperty("volume").GetDecimal();
        var timestamp = root.GetProperty("timestamp").GetDateTimeOffset();

        return NormalizedTick.Create(Source, symbol, price, volume, timestamp, receivedAtUtc, rawPayload);
    }

    private static string GetRequiredString(JsonElement element, string propertyName, string errorMessage)
        => element.GetProperty(propertyName).GetString() ?? throw new FormatException(errorMessage);
}
