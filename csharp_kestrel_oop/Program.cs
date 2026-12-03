using System.Net;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using CsharpKestrelOop;

AppContext.SetSwitch("Microsoft.AspNetCore.Server.Kestrel.Experimental.WebTransportAndH3Datagrams", true);

int http1Port = args.Length > 0 && int.TryParse(args[0], out int p1) ? p1 : 9081;
int h2cPort = args.Length > 1 && int.TryParse(args[1], out int p2) ? p2 : 9181;
int tlsQuicPort = args.Length > 2 && int.TryParse(args[2], out int p3) ? p3 : 9441;

using var cert = SelfSignedCertificateFactory.Create("localhost");

var builder = WebApplication.CreateBuilder(args);
builder.Logging.ClearProviders();

builder.Services.AddSingleton<ISpmcBuffer>(_ => new ManagedSpmcRingBuffer(capacity: 65536, slotPayloadSize: 64));
builder.Services.AddSingleton<IServerMetrics, ServerMetrics>();
builder.Services.AddSingleton<HttpEndpointHandler>();
builder.Services.AddSingleton<WebSocketEndpointHandler>();
builder.Services.AddSingleton<WebTransportEndpointHandler>();
builder.Services.AddSingleton<GrpcEndpointHandler>();
builder.Services.AddHostedService<MetricsReporterService>();

builder.WebHost.ConfigureKestrel(options =>
{
    options.Limits.MaxConcurrentConnections = null;
    options.Limits.MaxConcurrentUpgradedConnections = null;
    options.Limits.Http2.MaxStreamsPerConnection = 1000;

    // Cleartext HTTP/1.1 + WebSocket (ws://)
    options.Listen(IPAddress.Any, http1Port, listen =>
    {
        listen.Protocols = HttpProtocols.Http1;
    });

    // Cleartext HTTP/2 (h2c)
    options.Listen(IPAddress.Any, h2cPort, listen =>
    {
        listen.Protocols = HttpProtocols.Http2;
    });

    // TLS + QUIC: HTTP/1.1 (HTTPS) + HTTP/2 (h2) + WebSocket (wss://) + HTTP/3 + WebTransport
    options.Listen(IPAddress.Any, tlsQuicPort, listen =>
    {
        listen.Protocols = HttpProtocols.Http1AndHttp2AndHttp3;
        listen.UseHttps(cert);
    });
});

var app = builder.Build();
app.Services.GetRequiredService<ISpmcBuffer>().Start();
app.UseWebSockets(new WebSocketOptions
{
    KeepAliveInterval = TimeSpan.FromSeconds(30)
});

var httpHandler = app.Services.GetRequiredService<HttpEndpointHandler>();
var wsHandler = app.Services.GetRequiredService<WebSocketEndpointHandler>();
var wtHandler = app.Services.GetRequiredService<WebTransportEndpointHandler>();
var grpcHandler = app.Services.GetRequiredService<GrpcEndpointHandler>();

app.MapGet("/", httpHandler.HandleSingleFrameAsync);
app.MapGet("/spmc", httpHandler.HandleSingleFrameAsync);
app.MapGet("/spmc/stream", httpHandler.HandleBurstStreamAsync);
app.MapGet("/metrics", httpHandler.HandleMetricsAsync);
app.Map("/ws", wsHandler.HandleAsync);
app.Map("/wt", wtHandler.HandleAsync);
app.MapPost("/spmc.SpmcService/{method}", grpcHandler.HandleAsync);

Console.WriteLine($"C# Kestrel Vanilla OOP listening: HTTP/1.1+WS :{http1Port} | h2c :{h2cPort} | HTTPS(H1/H2/H3/WSS/WebTransport) :{tlsQuicPort}");
await app.RunAsync();
