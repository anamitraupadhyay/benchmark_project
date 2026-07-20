using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.Win32.SafeHandles;

long requestsProcessed = 0;
long errorsEncountered = 0;
long globalFileID = 0;

byte[] responsePayload = Encoding.UTF8.GetBytes("OK");
byte[] fileData = Encoding.UTF8.GetBytes("nasa_level_engineering_test_payload");
string tempDir = Path.GetTempPath();

// Pre-warm the ThreadPool to prevent starvation during massive I/O
ThreadPool.SetMinThreads(1000, 1000);

using Socket listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
listener.Bind(new IPEndPoint(IPAddress.Any, 8084));
listener.Listen(100000);
Console.WriteLine("🚀 C# .NET 10 (Frankenstein v2: io_uring) listening on :8084");

_ = Task.Run(async () => {
    long lastReqs = 0;
    while (true) {
        await Task.Delay(1000);
        long curr = Interlocked.Read(ref requestsProcessed);
        long errs = Interlocked.Read(ref errorsEncountered);
        Console.WriteLine($"[C# FRANKENSTEIN METRICS] Throughput: {curr - lastReqs} req/sec | Total Errors: {errs}");
        lastReqs = curr;
    }
});

while (true) {
    var client = await listener.AcceptAsync();
    client.NoDelay = true; 
    
    // Fire-and-forget directly onto the ThreadPool bypassing Task allocation
    ThreadPool.UnsafeQueueUserWorkItem(c => _ = HandleConnection((Socket)c!), client, preferLocal: true);
}

async ValueTask HandleConnection(Socket client) {
    using (client) {
        byte[] buf = new byte[32];
        Memory<byte> memBuf = buf.AsMemory();
        
        try {
            while (true) {
                int bytesRead = await client.ReceiveAsync(memBuf, SocketFlags.None);
                if (bytesRead <= 0) break;

                long fileID = Interlocked.Increment(ref globalFileID);
                string filePath = string.Concat(tempDir, "csharp_io_frank_", fileID.ToString(), ".tmp");

                // Raw Linux io_uring bypass: SafeFileHandle + RandomAccess
                using (SafeFileHandle handle = File.OpenHandle(filePath, FileMode.Create, FileAccess.Write, FileShare.None, FileOptions.Asynchronous)) {
                    await RandomAccess.WriteAsync(handle, fileData, 0);
                }
                
                // Explicit explicit syscall to safely unlink without emulated traps
                File.Delete(filePath);

                await client.SendAsync(responsePayload, SocketFlags.None);
                Interlocked.Increment(ref requestsProcessed);
            }
        } catch {
            Interlocked.Increment(ref errorsEncountered);
        }
    }
}