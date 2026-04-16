using System.Threading.Channels;
using MarketData.Domain.Models;

namespace MarketData.Application.Services;

public sealed class TickBuffer
{
    private readonly Channel<NormalizedTick> _channel;
    private readonly IngestionMetrics _metrics;
    private int _remainingProducers;

    public TickBuffer(int capacity, int producerCount, IngestionMetrics metrics)
    {
        if (capacity <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(capacity));
        }

        if (producerCount <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(producerCount));
        }

        _remainingProducers = producerCount;
        _metrics = metrics;
        _channel = Channel.CreateBounded<NormalizedTick>(new BoundedChannelOptions(capacity)
        {
            SingleReader = true,
            SingleWriter = false,
            FullMode = BoundedChannelFullMode.Wait
        });
    }

    public async ValueTask EnqueueAsync(NormalizedTick tick, CancellationToken cancellationToken)
    {
        await _channel.Writer.WriteAsync(tick, cancellationToken);
        _metrics.IncrementQueueDepth();
    }

    public bool TryRead(out NormalizedTick? tick)
    {
        if (_channel.Reader.TryRead(out var bufferedTick))
        {
            _metrics.DecrementQueueDepth();
            tick = bufferedTick;
            return true;
        }

        tick = null;
        return false;
    }

    public ValueTask<bool> WaitToReadAsync(CancellationToken cancellationToken = default)
        => _channel.Reader.WaitToReadAsync(cancellationToken);

    public void ProducerCompleted()
    {
        if (Interlocked.Decrement(ref _remainingProducers) == 0)
        {
            _channel.Writer.TryComplete();
        }
    }
}
