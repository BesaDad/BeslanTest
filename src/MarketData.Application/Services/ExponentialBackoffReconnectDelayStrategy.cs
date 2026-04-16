using MarketData.Application.Abstractions;
using MarketData.Application.Configuration;

namespace MarketData.Application.Services;

public sealed class ExponentialBackoffReconnectDelayStrategy : IReconnectDelayStrategy
{
    private readonly TimeSpan _initialDelay;
    private readonly TimeSpan _maxDelay;
    private readonly int _jitterMilliseconds;

    public ExponentialBackoffReconnectDelayStrategy(ReconnectOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        _initialDelay = TimeSpan.FromSeconds(Math.Max(1, options.InitialDelaySeconds));
        _maxDelay = TimeSpan.FromSeconds(Math.Max(options.InitialDelaySeconds, options.MaxDelaySeconds));
        _jitterMilliseconds = Math.Max(0, options.JitterMilliseconds);
    }

    public TimeSpan GetDelay(int attempt)
    {
        var retryExponent = Math.Clamp(attempt - 1, 0, 10);
        var uncappedDelay = TimeSpan.FromMilliseconds(_initialDelay.TotalMilliseconds * Math.Pow(2, retryExponent));
        var delay = uncappedDelay <= _maxDelay ? uncappedDelay : _maxDelay;
        if (_jitterMilliseconds == 0)
        {
            return delay;
        }

        var jitter = TimeSpan.FromMilliseconds(Random.Shared.Next(0, _jitterMilliseconds + 1));
        return delay.Add(jitter);
    }
}
