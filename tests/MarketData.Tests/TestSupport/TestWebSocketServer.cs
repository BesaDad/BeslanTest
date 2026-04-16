using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace MarketData.Tests.TestSupport;

internal sealed class TestWebSocketServer : IAsyncDisposable
{
    private readonly WebApplication _app;

    private TestWebSocketServer(WebApplication app, Uri baseAddress)
    {
        _app = app;
        BaseAddress = baseAddress;
    }

    public Uri BaseAddress { get; }

    public Uri GetUri(string path) => new(BaseAddress, path.TrimStart('/'));

    public static async Task<TestWebSocketServer> StartAsync(params TestWebSocketEndpoint[] endpoints)
    {
        var port = GetFreePort();
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions
        {
            ApplicationName = typeof(TestWebSocketServer).Assembly.FullName,
            EnvironmentName = Environments.Development,
            ContentRootPath = Directory.GetCurrentDirectory()
        });

        builder.WebHost.UseUrls($"http://127.0.0.1:{port}");
        builder.Logging.ClearProviders();

        var app = builder.Build();
        app.UseWebSockets();

        foreach (var endpoint in endpoints)
        {
            app.Map(endpoint.Path, async context =>
            {
                if (!context.WebSockets.IsWebSocketRequest)
                {
                    context.Response.StatusCode = StatusCodes.Status400BadRequest;
                    return;
                }

                using var socket = await context.WebSockets.AcceptWebSocketAsync();
                await endpoint.Handler(context, socket, context.RequestAborted);
            });
        }

        await app.StartAsync();
        return new TestWebSocketServer(app, new Uri($"http://127.0.0.1:{port}/"));
    }

    public async ValueTask DisposeAsync()
    {
        await _app.StopAsync();
        await _app.DisposeAsync();
    }

    private static int GetFreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

internal sealed record TestWebSocketEndpoint(
    string Path,
    Func<HttpContext, WebSocket, CancellationToken, Task> Handler);
