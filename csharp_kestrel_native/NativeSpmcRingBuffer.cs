using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace CsharpKestrelNative;

/// <summary>
/// Off-heap unmanaged memory slab implementing MemoryManager&lt;byte&gt;
/// backed by NativeMemory.AlignedAlloc with finalizer safety.
/// </summary>
public sealed unsafe class NativeMemorySlab : MemoryManager<byte>
{
    private nint _ptr;
    private readonly int _length;
    private int _pinCount;

    public NativeMemorySlab(int length)
    {
        if (length <= 0) throw new ArgumentOutOfRangeException(nameof(length));
        _length = length;
        _ptr = (nint)NativeMemory.AlignedAlloc((nuint)length, 64);
    }

#pragma warning disable CA2015
    ~NativeMemorySlab() => FreeNative();
#pragma warning restore CA2015

    public byte* Pointer
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            nint p = Volatile.Read(ref _ptr);
            if (p == 0) throw new ObjectDisposedException(nameof(NativeMemorySlab));
            return (byte*)p;
        }
    }

    public int Length => _length;

    public override Span<byte> GetSpan()
    {
        nint p = Volatile.Read(ref _ptr);
        if (p == 0) throw new ObjectDisposedException(nameof(NativeMemorySlab));
        return new Span<byte>((void*)p, _length);
    }

    public override MemoryHandle Pin(int elementIndex = 0)
    {
        if ((uint)elementIndex >= (uint)_length)
            throw new ArgumentOutOfRangeException(nameof(elementIndex));
        nint p = Volatile.Read(ref _ptr);
        if (p == 0) throw new ObjectDisposedException(nameof(NativeMemorySlab));
        Interlocked.Increment(ref _pinCount);
        return new MemoryHandle((byte*)p + elementIndex, default, this);
    }

    public override void Unpin()
    {
        Interlocked.Decrement(ref _pinCount);
    }

    protected override void Dispose(bool disposing)
    {
        FreeNative();
        if (disposing) GC.SuppressFinalize(this);
    }

    public void FreeNative()
    {
        if (Volatile.Read(ref _pinCount) > 0) return;
        nint p = Interlocked.Exchange(ref _ptr, 0);
        if (p != 0)
        {
            NativeMemory.AlignedFree((void*)p);
        }
    }
}

public sealed class NativeSlabPool : IDisposable
{
    private readonly ConcurrentBag<NativeMemorySlab> _pool = new();
    private readonly int _slabSize;
    private int _disposed;

    public NativeSlabPool(int slabSize = 16384, int prewarm = 128)
    {
        _slabSize = slabSize;
        for (int i = 0; i < prewarm; i++)
        {
            _pool.Add(new NativeMemorySlab(slabSize));
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public NativeMemorySlab Rent()
    {
        if (Volatile.Read(ref _disposed) != 0)
            throw new ObjectDisposedException(nameof(NativeSlabPool));
        return _pool.TryTake(out var slab) ? slab : new NativeMemorySlab(_slabSize);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Return(NativeMemorySlab slab)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            ((IDisposable)slab).Dispose();
            return;
        }
        _pool.Add(slab);
        if (Volatile.Read(ref _disposed) != 0 && _pool.TryTake(out var drained))
        {
            ((IDisposable)drained).Dispose();
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        while (_pool.TryTake(out var slab))
        {
            ((IDisposable)slab).Dispose();
        }
    }
}

/// <summary>
/// Cache-line isolated unmanaged SPMC ring buffer backed by NativeMemory.AlignedAlloc.
/// Each slot occupies 128 bytes:
///   [+0..+7]   long seqlock stamp (isolated on its own 64-byte cache line)
///   [+64..+127] 64-byte frame payload ([seq:8][ts:8][data:48])
/// </summary>
public sealed unsafe class NativeSpmcRingBuffer : IDisposable
{
    public const int SlotPayloadSize = 64;
    private const int SlotStride = 128;
    private const int PayloadOffset = 64;

    private byte* _ringBase;
    private long* _countersBase; // 64B cache-line strides: [0]=publishedSeq, [8]=consumed, [16]=lapped
    private readonly int _capacity;
    private readonly int _mask;
    private readonly CancellationTokenSource _cts = new();
    private Thread? _producerThread;
    private int _started;
    private int _disposed;

    public int Capacity => _capacity;

    public NativeSpmcRingBuffer(int capacity = 65536)
    {
        if (capacity <= 0 || (capacity & (capacity - 1)) != 0)
            throw new ArgumentException("Capacity must be power of 2", nameof(capacity));

        _capacity = capacity;
        _mask = capacity - 1;

        nuint ringBytes = (nuint)capacity * SlotStride;
        _ringBase = (byte*)NativeMemory.AlignedAlloc(ringBytes, 64);
        NativeMemory.Clear(_ringBase, ringBytes);

        _countersBase = (long*)NativeMemory.AlignedAlloc(256, 64);
        NativeMemory.Clear(_countersBase, 256);

        ReadOnlySpan<byte> template = "SPMC_NATIVE_OFFHEAP_FRAME_0000000000000000000000"u8;
        fixed (byte* tPtr = template)
        {
            for (int i = 0; i < capacity; i++)
            {
                byte* dst = _ringBase + ((nuint)i * SlotStride) + PayloadOffset + 16;
                Unsafe.CopyBlockUnaligned(dst, tPtr, (uint)Math.Min(template.Length, 48));
            }
        }
    }

    private ref long PublishedSeqRef => ref _countersBase[0];   // byte offset 0
    private ref long ConsumedRef => ref _countersBase[8];       // byte offset 64
    private ref long LappedRef => ref _countersBase[16];        // byte offset 128

    public void Start()
    {
        if (Interlocked.Exchange(ref _started, 1) != 0) return;
        _producerThread = new Thread(ProducerLoop)
        {
            Name = "SpmcSingleProducer-Native",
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
        byte* ring = _ringBase;
        int mask = _mask;

        while (!token.IsCancellationRequested)
        {
            seq++;
            byte* slot = ring + ((nuint)(seq & mask) * SlotStride);
            long* stampPtr = (long*)slot;
            byte* payload = slot + PayloadOffset;

            Volatile.Write(ref *stampPtr, (seq << 1) + 1);
            Thread.MemoryBarrier();
            *(long*)payload = seq;
            *(long*)(payload + 8) = Stopwatch.GetTimestamp();
            Volatile.Write(ref *stampPtr, seq << 1);

            Volatile.Write(ref PublishedSeqRef, seq);

            if ((seq & 0x3FF) == 0)
            {
                Thread.Yield();
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int ReadLatestToSpan(Span<byte> destination, CancellationToken ct = default)
    {
        if (destination.Length < SlotPayloadSize)
            throw new ArgumentOutOfRangeException(nameof(destination));
        fixed (byte* dst = destination)
        {
            return ReadLatestToPtr(dst, ct);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int ReadLatestToPtr(byte* dst, CancellationToken ct = default)
    {
        while (!ct.IsCancellationRequested)
        {
            long head = Volatile.Read(ref PublishedSeqRef);
            if (head <= 0)
            {
                Thread.SpinWait(1);
                continue;
            }
            if (TryReadSlotToPtr(head, dst))
            {
                return SlotPayloadSize;
            }
            Thread.SpinWait(1);
        }
        ct.ThrowIfCancellationRequested();
        return 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void RecordConsumed(long frames) => Interlocked.Add(ref ConsumedRef, frames);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int ReadNextBatchToPtr(ref long nextSeq, byte* dst, int maxFrames)
    {
        long head = Volatile.Read(ref PublishedSeqRef);
        if (head <= 0) return 0;

        if (nextSeq <= 0)
        {
            nextSeq = head;
        }
        else if (head - nextSeq >= _capacity)
        {
            long target = head - (_capacity >> 1);
            long skipped = target - nextSeq;
            Interlocked.Add(ref LappedRef, skipped);
            nextSeq = target;
        }

        int read = 0;
        while (read < maxFrames && nextSeq <= head)
        {
            if (TryReadSlotToPtr(nextSeq, dst + ((nuint)read * SlotPayloadSize)))
            {
                read++;
                nextSeq++;
            }
            else
            {
                head = Volatile.Read(ref PublishedSeqRef);
                if (head - nextSeq >= _capacity)
                {
                    long target = head - (_capacity >> 1);
                    long skipped = target - nextSeq;
                    Interlocked.Add(ref LappedRef, skipped);
                    nextSeq = target;
                }
                else
                {
                    Thread.SpinWait(1);
                }
            }
        }

        return read;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryReadSlotToPtr(long seq, byte* dst)
    {
        byte* slot = _ringBase + ((nuint)(seq & _mask) * SlotStride);
        long* stampPtr = (long*)slot;
        long s1 = Volatile.Read(ref *stampPtr);
        if ((s1 & 1) != 0 || (s1 >> 1) != seq) return false;

        Unsafe.CopyBlockUnaligned(dst, slot + PayloadOffset, SlotPayloadSize);

        Thread.MemoryBarrier();
        long s2 = Volatile.Read(ref *stampPtr);
        return s1 == s2;
    }

    public (long Published, long Produced, long Consumed, long Lapped) GetStats()
    {
        if (Volatile.Read(ref _disposed) != 0) return (0, 0, 0, 0);
        long pub = Volatile.Read(ref PublishedSeqRef);
        return (pub, pub, Volatile.Read(ref ConsumedRef), Volatile.Read(ref LappedRef));
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        Stop();
        _cts.Dispose();
        if (_ringBase != null)
        {
            NativeMemory.AlignedFree(_ringBase);
            _ringBase = null;
        }
        if (_countersBase != null)
        {
            NativeMemory.AlignedFree(_countersBase);
            _countersBase = null;
        }
    }
}

public static class NativeCertFactory
{
    public static X509Certificate2 Create(string subjectName = "localhost")
    {
        using var ecdsa = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest($"CN={subjectName}", ecdsa, HashAlgorithmName.SHA256);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, false));
        request.CertificateExtensions.Add(new X509KeyUsageExtension(
            X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment, true));
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension([new Oid("1.3.6.1.5.5.7.3.1")], false));

        var san = new SubjectAlternativeNameBuilder();
        san.AddDnsName("localhost");
        san.AddIpAddress(IPAddress.Loopback);
        san.AddIpAddress(IPAddress.IPv6Loopback);
        request.CertificateExtensions.Add(san.Build());

        using var cert = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddYears(2));
        return X509CertificateLoader.LoadPkcs12(cert.Export(X509ContentType.Pfx), null, X509KeyStorageFlags.Exportable);
    }
}
