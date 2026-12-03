using System.Runtime.Versioning;
using Microsoft.AspNetCore.Server.HttpSys;
using CsharpHttpSysOop;

if (!OperatingSystem.IsWindows())
{
    Console.WriteLine("[C# HTTP.sys OOP] Skipped on non-Windows OS: Microsoft.AspNetCore.Server.HttpSys requires Windows.");
    return 0;
}
else
{
    return await HttpSysOopHost.RunAsync(args);
}

[SupportedOSPlatform("windows")]
static class HttpSysOopHost
{
    public static async Task<int> RunAsync(string[] args)
    {
        int http1Port = args.Length > 0 && int.TryParse(args[0], out int p1) ? p1 : 9088;
        int tlsPort = args.Length > 1 && int.TryParse(args[1], out int p2) ? p2 : 9448;
        bool httpOnlyArg = args.Any(a => string.Equals(a, "--http-only", StringComparison.OrdinalIgnoreCase));

        var modes = httpOnlyArg || tlsPort <= 0
            ? new[]
            {
                new[] { $"http://127.0.0.1:{http1Port}/" },
                new[] { $"http://localhost:{http1Port}/" }
            }
            : new[]
            {
                new[] { $"http://127.0.0.1:{http1Port}/", $"https://127.0.0.1:{tlsPort}/" },
                new[] { $"http://127.0.0.1:{http1Port}/" },
                new[] { $"http://localhost:{http1Port}/" }
            };

        WebApplication? app = null;
        string[] activePrefixes = Array.Empty<string>();
        Exception? lastErr = null;

        foreach (var prefixes in modes)
        {
            var candidate = BuildApp(args, prefixes);
            candidate.Services.GetRequiredService<ISpmcBuffer>().Start();
            try
            {
                await candidate.StartAsync();
                app = candidate;
                activePrefixes = prefixes;
                break;
            }
            catch (Exception ex) when (ex is HttpSysException || ex is UnauthorizedAccessException)
            {
                lastErr = ex;
                Console.WriteLine($"[C# HTTP.sys OOP] Prefix bind retry ({string.Join(", ", prefixes)}): {ex.Message}");
                await candidate.DisposeAsync();
            }
            catch
            {
                await candidate.DisposeAsync();
                throw;
            }
        }

        if (app is null)
        {
            Console.Error.WriteLine($"[C# HTTP.sys OOP] Failed to bind any HTTP.sys prefix: {lastErr?.Message}");
            return 1;
        }

        try
        {
            Console.WriteLine(
                $"C# HTTP.sys Vanilla OOP listening: {string.Join(" | ", activePrefixes)} " +
                $"(UnsafePreferInlineScheduling=true, EnableKernelResponseBuffering=true, MaxAccepts={Math.Max(128, Environment.ProcessorCount * 16)})");
            await app.WaitForShutdownAsync();
            return 0;
        }
        finally
        {
            await app.DisposeAsync();
        }
    }

    private static WebApplication BuildApp(string[] args, string[] prefixes)
    {
        var builder = WebApplication.CreateBuilder(args);
        builder.Logging.ClearProviders();

        builder.Services.AddSingleton<ISpmcBuffer>(_ => new ManagedSpmcRingBuffer(capacity: 65536, slotPayloadSize: 64));
        builder.Services.AddSingleton<IServerMetrics, ServerMetrics>();
        builder.Services.AddSingleton<HttpEndpointHandler>();
        builder.Services.AddSingleton<WebSocketEndpointHandler>();
        builder.Services.AddSingleton<GrpcEndpointHandler>();
        builder.Services.AddHostedService<MetricsReporterService>();

        builder.WebHost.UseHttpSys(options =>
        {
            options.Authentication.Schemes = AuthenticationSchemes.None;
            options.AllowSynchronousIO = false;
            options.EnableKernelResponseBuffering = true;
            options.UnsafePreferInlineScheduling = true;
            options.MaxAccepts = Math.Max(128, Environment.ProcessorCount * 16);
            options.RequestQueueLimit = 10000;
            options.MaxConnections = null;
            options.MaxRequestBodySize = null;
            options.ThrowWriteExceptions = false;
            options.Http503Verbosity = Http503VerbosityLevel.Limited;

            foreach (var p in prefixes)
            {
                options.UrlPrefixes.Add(p);
            }
        });

        var app = builder.Build();
        app.UseWebSockets(new WebSocketOptions { KeepAliveInterval = TimeSpan.FromSeconds(30) });

        var httpHandler = app.Services.GetRequiredService<HttpEndpointHandler>();
        var wsHandler = app.Services.GetRequiredService<WebSocketEndpointHandler>();
        var grpcHandler = app.Services.GetRequiredService<GrpcEndpointHandler>();

        app.MapGet("/", httpHandler.HandleSingleFrameAsync);
        app.MapGet("/spmc", httpHandler.HandleSingleFrameAsync);
        app.MapGet("/spmc/stream", httpHandler.HandleBurstStreamAsync);
        app.MapGet("/metrics", httpHandler.HandleMetricsAsync);
        app.Map("/ws", wsHandler.HandleAsync);
        app.MapPost("/spmc.SpmcService/{method}", grpcHandler.HandleAsync);

        return app;
    }
}
