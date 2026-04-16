using System.Globalization;
using System.Text.Json;
using MarketData.Application.Abstractions;
using MarketData.Domain.Models;

namespace MarketData.Infrastructure.Parsing;

public sealed class ExchangeCMessageParser : IExchangeMessageParser
{
    public string Source => "ex-c";

    public NormalizedTick Parse(string rawPayload, DateTimeOffset receivedAtUtc)
    {
        using var document = JsonDocument.Parse(rawPayload);
        var root = document.RootElement;
        var data = root.GetProperty("data");
        var metadata = root.GetProperty("metadata");

        var symbol = GetRequiredString(root, "instrument", "Exchange C payload does not contain instrument.");
        var price = ParseInvariantDecimal(data, "p", "Exchange C payload does not contain p.");
        var volume = ParseInvariantDecimal(data, "v", "Exchange C payload does not contain v.");
        var timestamp = metadata.GetProperty("eventTs").GetDateTimeOffset();

        return NormalizedTick.Create(Source, symbol, price, volume, timestamp, receivedAtUtc, rawPayload);
    }

    private static string GetRequiredString(JsonElement element, string propertyName, string errorMessage)
        => element.GetProperty(propertyName).GetString() ?? throw new FormatException(errorMessage);

    private static decimal ParseInvariantDecimal(JsonElement element, string propertyName, string errorMessage)
        => decimal.Parse(GetRequiredString(element, propertyName, errorMessage), CultureInfo.InvariantCulture);
}
