using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace MarketData.Domain.Models;

public sealed record NormalizedTick(
    string Source,
    string Symbol,
    decimal Price,
    decimal Volume,
    DateTimeOffset EventTimestampUtc,
    DateTimeOffset ReceivedAtUtc,
    string RawPayload,
    string DedupeKey)
{
    public static NormalizedTick Create(
        string source,
        string symbol,
        decimal price,
        decimal volume,
        DateTimeOffset eventTimestampUtc,
        DateTimeOffset receivedAtUtc,
        string rawPayload)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(source);
        ArgumentException.ThrowIfNullOrWhiteSpace(symbol);
        ArgumentException.ThrowIfNullOrWhiteSpace(rawPayload);

        var normalizedSource = source.Trim().ToLowerInvariant();
        var normalizedSymbol = symbol.Trim().ToUpperInvariant();
        var normalizedEventTimestamp = eventTimestampUtc.ToUniversalTime();
        var normalizedReceivedAt = receivedAtUtc.ToUniversalTime();
        var dedupeKey = ComputeDedupeKey(normalizedSource, normalizedSymbol, price, volume, normalizedEventTimestamp);

        return new NormalizedTick(
            normalizedSource,
            normalizedSymbol,
            price,
            volume,
            normalizedEventTimestamp,
            normalizedReceivedAt,
            rawPayload,
            dedupeKey);
    }

    private static string ComputeDedupeKey(
        string source,
        string symbol,
        decimal price,
        decimal volume,
        DateTimeOffset eventTimestampUtc)
    {
        var canonical = string.Create(
            CultureInfo.InvariantCulture,
            $"{source}|{symbol}|{price:0.########}|{volume:0.########}|{eventTimestampUtc.UtcDateTime:O}");

        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(canonical));
        return Convert.ToHexString(hash).ToLowerInvariant();
    }
}
