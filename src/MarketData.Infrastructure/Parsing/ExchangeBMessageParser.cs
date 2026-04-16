using System.Text.Json;
using MarketData.Application.Abstractions;
using MarketData.Domain.Models;

namespace MarketData.Infrastructure.Parsing;

public sealed class ExchangeBMessageParser : IExchangeMessageParser
{
    public string Source => "ex-b";

    public NormalizedTick Parse(string rawPayload, DateTimeOffset receivedAtUtc)
    {
        using var document = JsonDocument.Parse(rawPayload);
        var root = document.RootElement;

        var symbol = GetRequiredString(root, "symbol", "Exchange B payload does not contain symbol.");
        var price = root.GetProperty("last").GetDecimal();
        var volume = root.GetProperty("qty").GetDecimal();
        var unixMilliseconds = root.GetProperty("ts").GetInt64();
        var timestamp = DateTimeOffset.FromUnixTimeMilliseconds(unixMilliseconds);

        return NormalizedTick.Create(Source, symbol, price, volume, timestamp, receivedAtUtc, rawPayload);
    }

    private static string GetRequiredString(JsonElement element, string propertyName, string errorMessage)
        => element.GetProperty(propertyName).GetString() ?? throw new FormatException(errorMessage);
}
