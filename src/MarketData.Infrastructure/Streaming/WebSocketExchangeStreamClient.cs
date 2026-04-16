using System.Buffers;
using System.Net.WebSockets;
using System.Text;
using MarketData.Application.Abstractions;
using MarketData.Application.Configuration;
using MarketData.Application.Services;
using Microsoft.Extensions.Logging;

namespace MarketData.Infrastructure.Streaming;

public sealed class WebSocketExchangeStreamClient : IExchangeStreamClient
{
    private readonly Uri _uri;
    private readonly IReconnectDelayStrategy _reconnectDelayStrategy;
    private readonly IngestionMetrics _metrics;
    private readonly ILogger<WebSocketExchangeStreamClient> _logger;

    public WebSocketExchangeStreamClient(
        ExchangeSourceOptions sourceOptions,
        IReconnectDelayStrategy reconnectDelayStrategy,
        IngestionMetrics metrics,
        ILogger<WebSocketExchangeStreamClient> logger)
    {
        ArgumentNullException.ThrowIfNull(sourceOptions);

        Source = sourceOptions.Source;
        _uri = new Uri(sourceOptions.Uri, UriKind.Absolute);
        _reconnectDelayStrategy = reconnectDelayStrategy;
        _metrics = metrics;
        _logger = logger;
    }

    public string Source { get; }

    public async Task RunAsync(Func<string, CancellationToken, ValueTask> onMessage, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(onMessage);

        var attempt = 0;

        while (!cancellationToken.IsCancellationRequested)
        {
            using var socket = new ClientWebSocket();

            try
            {
                _logger.LogInformation("Connecting to {Source} at {Uri}.", Source, _uri);
                await socket.ConnectAsync(_uri, cancellationToken);
                _metrics.MarkConnected(Source);
                _logger.LogInformation("Connected to {Source}.", Source);

                attempt = 0;
                await ReadLoopAsync(socket, onMessage, cancellationToken);
                if (!cancellationToken.IsCancellationRequested)
                {
                    _logger.LogWarning("Connection to {Source} closed with status {Status} ({Description}).", Source, socket.CloseStatus, socket.CloseStatusDescription);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                _logger.LogInformation("Stopping websocket client for {Source}.", Source);
                break;
            }
            catch (Exception ex)
            {
                _metrics.IncrementErrors();
                _logger.LogError(ex, "Websocket client for {Source} failed.", Source);
            }
            finally
            {
                _metrics.MarkDisconnected(Source);
                await CloseIfNeededAsync(socket);
            }

            if (cancellationToken.IsCancellationRequested)
            {
                break;
            }

            attempt++;
            var delay = _reconnectDelayStrategy.GetDelay(attempt);
            _logger.LogInformation("Reconnecting to {Source} in {Delay}.", Source, delay);
            try
            {
                await Task.Delay(delay, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
        }
    }

    private static async Task CloseIfNeededAsync(ClientWebSocket socket)
    {
        if (socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
        {
            try
            {
                await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "Shutdown", CancellationToken.None);
            }
            catch
            {
            }
        }
    }

    private async Task ReadLoopAsync(
        ClientWebSocket socket,
        Func<string, CancellationToken, ValueTask> onMessage,
        CancellationToken cancellationToken)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(8 * 1024);
        var payloadBuffer = new ArrayBufferWriter<byte>();

        try
        {
            while (!cancellationToken.IsCancellationRequested && socket.State == WebSocketState.Open)
            {
                var result = await socket.ReceiveAsync(buffer.AsMemory(), cancellationToken);

                if (result.MessageType == WebSocketMessageType.Close)
                {
                    return;
                }

                if (result.MessageType != WebSocketMessageType.Text)
                {
                    continue;
                }

                payloadBuffer.Write(buffer.AsSpan(0, result.Count));
                if (!result.EndOfMessage)
                {
                    continue;
                }

                var payload = Encoding.UTF8.GetString(payloadBuffer.WrittenSpan);
                payloadBuffer.Clear();
                await onMessage(payload, cancellationToken);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }
}
