using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace CsharpKestrelOop;

public readonly record struct SpmcStats(long PublishedSequence, long ProducedTotal, long ConsumedTotal, long LappedTotal);

public interface ISpmcBuffer : IDisposable
{
    int SlotPayloadSize { get; }
    int Capacity { get; }
    long PublishedSequence { get; }
    void Start();
    void Stop();
    int ReadLatest(byte[] destination, int offset = 0, CancellationToken ct = default);
    int ReadNextBatch(ref long nextSequence, byte[] destination, int maxFrames, out long lappedFrames);
    SpmcStats GetStats();
}

public sealed class SpmcSlot
{
    public long Stamp;
    public readonly byte[] Payload;

    public SpmcSlot(int payloadSize)
    {
        Payload = new byte[payloadSize];
    }
}

/// <summary>
/// Pure OOP managed SPMC ring buffer with seqlock verification.
/// A single dedicated producer continuously publishes 64-byte frames;
/// multiple network consumers read concurrently without blocking the producer.
/// </summary>
public sealed class ManagedSpmcRingBuffer : ISpmcBuffer
{
    private readonly SpmcSlot[] _slots;
    private readonly int _mask;
    private readonly CancellationTokenSource _cts = new();
    private Thread? _producerThread;
    private int _started;
    private int _disposed;

    private long _publishedSequence;
    private long _producedTotal;
    private long _consumedTotal;
    private long _lappedTotal;

    public int SlotPayloadSize { get; }
    public int Capacity { get; }

    public long PublishedSequence => Volatile.Read(ref _publishedSequence);

    public ManagedSpmcRingBuffer(int capacity = 65536, int slotPayloadSize = 64)
    {
        if (capacity <= 0 || (capacity & (capacity - 1)) != 0)
            throw new ArgumentException("Capacity must be a power of 2.", nameof(capacity));
        if (slotPayloadSize < 16)
            throw new ArgumentException("Slot payload must be >= 16 bytes.", nameof(slotPayloadSize));

        Capacity = capacity;
        SlotPayloadSize = slotPayloadSize;
        _mask = capacity - 1;
        _slots = new SpmcSlot[capacity];

        byte[] template = "SPMC_OOP_FRAME_PAYLOAD_0000000000000000000000000"u8.ToArray();
        for (int i = 0; i < capacity; i++)
        {
            var slot = new SpmcSlot(slotPayloadSize);
            Array.Copy(template, 0, slot.Payload, 16, Math.Min(template.Length, slotPayloadSize - 16));
            _slots[i] = slot;
        }
    }

    public void Start()
    {
        if (Interlocked.Exchange(ref _started, 1) != 0) return;
        _producerThread = new Thread(ProducerLoop)
        {
            Name = "SpmcSingleProducer-OOP",
            IsBackground = true,
            Priority = ThreadPriority.AboveNormal
        };
        _producerThread.Start();
    }

    public void Stop()
    {
        _cts.Cancel();
        _producerThread?.Join();
    }

    private void ProducerLoop()
    {
        long seq = 0;
        var token = _cts.Token;
        while (!token.IsCancellationRequested)
        {
            seq++;
            SpmcSlot slot = _slots[(int)(seq & _mask)];

            // Odd stamp + full barrier prevents payload writes reordering before odd stamp on weak architectures
            Volatile.Write(ref slot.Stamp, (seq << 1) + 1);
            Thread.MemoryBarrier();
            BinaryPrimitives.WriteInt64LittleEndian(slot.Payload.AsSpan(0, 8), seq);
            BinaryPrimitives.WriteInt64LittleEndian(slot.Payload.AsSpan(8, 8), Stopwatch.GetTimestamp());
            // Even stamp (seq << 1) commits the slot
            Volatile.Write(ref slot.Stamp, seq << 1);

            Volatile.Write(ref _publishedSequence, seq);
            Interlocked.Increment(ref _producedTotal);

            if ((seq & 0xFFF) == 0)
            {
                Thread.Yield();
            }
        }
    }

    public int ReadLatest(byte[] destination, int offset = 0, CancellationToken ct = default)
    {
        if (offset < 0 || destination.Length - offset < SlotPayloadSize)
            throw new ArgumentOutOfRangeException(nameof(destination));

        while (!ct.IsCancellationRequested)
        {
            long head = Volatile.Read(ref _publishedSequence);
            if (head <= 0)
            {
                Thread.SpinWait(1);
                continue;
            }

            if (TryReadSlot(head, destination, offset))
            {
                Interlocked.Increment(ref _consumedTotal);
                return SlotPayloadSize;
            }
            Thread.SpinWait(1);
        }
        ct.ThrowIfCancellationRequested();
        return 0;
    }

    public int ReadNextBatch(ref long nextSequence, byte[] destination, int maxFrames, out long lappedFrames)
    {
        if (maxFrames < 0 || destination.Length < maxFrames * SlotPayloadSize)
            throw new ArgumentOutOfRangeException(nameof(destination));

        lappedFrames = 0;
        long head = Volatile.Read(ref _publishedSequence);
        if (head <= 0) return 0;

        if (nextSequence <= 0)
        {
            nextSequence = head;
        }
        else if (head - nextSequence >= Capacity)
        {
            long target = head - (Capacity >> 1);
            long skipped = target - nextSequence;
            lappedFrames = skipped;
            Interlocked.Add(ref _lappedTotal, skipped);
            nextSequence = target;
        }

        int framesRead = 0;
        while (framesRead < maxFrames && nextSequence <= head)
        {
            int dstOffset = framesRead * SlotPayloadSize;
            if (TryReadSlot(nextSequence, destination, dstOffset))
            {
                framesRead++;
                nextSequence++;
            }
            else
            {
                head = Volatile.Read(ref _publishedSequence);
                if (head - nextSequence >= Capacity)
                {
                    long target = head - (Capacity >> 1);
                    long skipped = target - nextSequence;
                    lappedFrames += skipped;
                    Interlocked.Add(ref _lappedTotal, skipped);
                    nextSequence = target;
                }
                else
                {
                    Thread.SpinWait(1);
                }
            }
        }

        if (framesRead > 0)
        {
            Interlocked.Add(ref _consumedTotal, framesRead);
        }
        return framesRead;
    }

    private bool TryReadSlot(long seq, byte[] destination, int offset)
    {
        SpmcSlot slot = _slots[(int)(seq & _mask)];
        long s1 = Volatile.Read(ref slot.Stamp);
        if ((s1 & 1) != 0 || (s1 >> 1) != seq) return false;

        Buffer.BlockCopy(slot.Payload, 0, destination, offset, SlotPayloadSize);

        Thread.MemoryBarrier();
        long s2 = Volatile.Read(ref slot.Stamp);
        return s1 == s2;
    }

    public SpmcStats GetStats() => new(
        Volatile.Read(ref _publishedSequence),
        Volatile.Read(ref _producedTotal),
        Volatile.Read(ref _consumedTotal),
        Volatile.Read(ref _lappedTotal));

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        Stop();
        _cts.Dispose();
    }
}

public interface IServerMetrics
{
    void RecordHttpRequest(int bytes);
    void RecordHttpBytes(int bytes);
    void RecordWebSocketMessage(int bytes);
    void RecordWebTransportMessage(int bytes);
    void RecordError();
    MetricsSnapshot Snapshot();
}

public readonly record struct MetricsSnapshot(
    long HttpRequests,
    long WsMessages,
    long WtMessages,
    long BytesSent,
    long Errors);

public sealed class ServerMetrics : IServerMetrics
{
    private long _httpRequests;
    private long _wsMessages;
    private long _wtMessages;
    private long _bytesSent;
    private long _errors;

    public void RecordHttpRequest(int bytes)
    {
        Interlocked.Increment(ref _httpRequests);
        Interlocked.Add(ref _bytesSent, bytes);
    }

    public void RecordHttpBytes(int bytes)
    {
        Interlocked.Add(ref _bytesSent, bytes);
    }

    public void RecordWebSocketMessage(int bytes)
    {
        Interlocked.Increment(ref _wsMessages);
        Interlocked.Add(ref _bytesSent, bytes);
    }

    public void RecordWebTransportMessage(int bytes)
    {
        Interlocked.Increment(ref _wtMessages);
        Interlocked.Add(ref _bytesSent, bytes);
    }

    public void RecordError() => Interlocked.Increment(ref _errors);

    public MetricsSnapshot Snapshot() => new(
        Volatile.Read(ref _httpRequests),
        Volatile.Read(ref _wsMessages),
        Volatile.Read(ref _wtMessages),
        Volatile.Read(ref _bytesSent),
        Volatile.Read(ref _errors));
}

public static class SelfSignedCertificateFactory
{
    public static X509Certificate2 Create(string subjectName = "localhost")
    {
        using var ecdsa = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest(
            $"CN={subjectName}",
            ecdsa,
            HashAlgorithmName.SHA256);

        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, false));
        request.CertificateExtensions.Add(new X509KeyUsageExtension(
            X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment, true));
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(
            [new Oid("1.3.6.1.5.5.7.3.1")], false));

        var san = new SubjectAlternativeNameBuilder();
        san.AddDnsName("localhost");
        san.AddIpAddress(IPAddress.Loopback);
        san.AddIpAddress(IPAddress.IPv6Loopback);
        request.CertificateExtensions.Add(san.Build());

        using var cert = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddYears(2));
        return X509CertificateLoader.LoadPkcs12(cert.Export(X509ContentType.Pfx), null, X509KeyStorageFlags.Exportable);
    }
}
