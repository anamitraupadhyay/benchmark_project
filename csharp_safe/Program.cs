using System.Net;
using System.Net.Sockets;
using System.Text;

long requestsProcessed = 0;
long errorsEncountered = 0;
long globalFileID = 0;

byte[] responsePayload = Encoding.UTF8.GetBytes("OK");
byte[] fileData = Encoding.UTF8.GetBytes("nasa_level_engineering_test_payload");
string tempDir = Path.GetTempPath();

TcpListener listener = new TcpListener(IPAddress.Any, 8083);
listener.Start(100000);
Console.WriteLine("🚀 C# .NET 10 (Idiomatic) I/O Server listening on :8083");

_ = Task.Run(async () => {
    long lastReqs = 0;
    while (true) {
        await Task.Delay(1000);
        long curr = Interlocked.Read(ref requestsProcessed);
        long errs = Interlocked.Read(ref errorsEncountered);
        Console.WriteLine($"[C# IDIOMATIC METRICS] Throughput: {curr - lastReqs} req/sec | Total Errors: {errs}");
        lastReqs = curr;
    }
});

while (true) {
    var client = await listener.AcceptTcpClientAsync();
    client.NoDelay = true; 
    _ = HandleConnection(client);
}

async Task HandleConnection(TcpClient client) {
    using (client)
    using (var stream = client.GetStream()) {
        byte[] buf = new byte[32];
        try {
            while (true) {
                int bytesRead = await stream.ReadAsync(buf, 0, buf.Length);
                if (bytesRead <= 0) break;

                long fileID = Interlocked.Increment(ref globalFileID);
                string filePath = Path.Combine(tempDir, $"csharp_io_safe_{fileID}.tmp");

                await File.WriteAllBytesAsync(filePath, fileData);
                File.Delete(filePath);

                await stream.WriteAsync(responsePayload, 0, responsePayload.Length);
                Interlocked.Increment(ref requestsProcessed);
            }
        } catch {
            Interlocked.Increment(ref errorsEncountered);
        }
    }
}