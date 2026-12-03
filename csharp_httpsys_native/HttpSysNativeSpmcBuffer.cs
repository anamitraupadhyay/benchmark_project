using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace CsharpHttpSysNative;

/// <summary>
/// Off-heap unmanaged memory slab implementing MemoryManager&lt;byte&gt;
/// backed by NativeMemory.AlignedAlloc with finalizer safety.
/// </summary>
public sealed unsafe class NativeMemorySlab : MemoryManager<byte>
{
    private nint _ptr;
    private readonly int _length;
    private int _pinCount;
    private int _disposed;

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
        if (Interlocked.Decrement(ref _pinCount) == 0 && Volatile.Read(ref _disposed) != 0)
        {
            if (FreeNative()) GC.SuppressFinalize(this);
        }
    }

    protected override void Dispose(bool disposing)
    {
        Volatile.Write(ref _disposed, 1);
        if (FreeNative() && disposing)
        {
            GC.SuppressFinalize(this);
        }
    }

    public bool FreeNative()
    {
        if (Volatile.Read(ref _pinCount) > 0) return false;
        nint p = Interlocked.Exchange(ref _ptr, 0);
        if (p != 0)
        {
            NativeMemory.AlignedFree((void*)p);
        }
        return true;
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
///   [+0..+7]    long seqlock stamp (isolated on its own 64-byte cache line)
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

        ReadOnlySpan<byte> template = "SPMC_HTTPSYS_NATIVE_FRAME_0000000000000000000000"u8;
        fixed (byte* tPtr = template)
        {
            for (int i = 0; i < capacity; i++)
            {
                byte* dst = _ringBase + ((nuint)i * SlotStride) + PayloadOffset + 16;
                Unsafe.CopyBlockUnaligned(dst, tPtr, (uint)Math.Min(template.Length, 48));
            }
        }
    }

    private ref long PublishedSeqRef => ref _countersBase[0];
    private ref long ConsumedRef => ref _countersBase[8];
    private ref long LappedRef => ref _countersBase[16];

    public void Start()
    {
        if (Interlocked.Exchange(ref _started, 1) != 0) return;
        _producerThread = new Thread(ProducerLoop)
        {
            Name = "SpmcSingleProducer-HttpSysNative",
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
            long nextSeq = seq + 1;
            int idx = (int)(nextSeq & mask);
            byte* slotPtr = ring + ((nuint)idx * SlotStride);
            long* stampPtr = (long*)slotPtr;
            long* payloadPtr = (long*)(slotPtr + PayloadOffset);

            long oddStamp = (nextSeq << 1) - 1;
            Volatile.Write(ref *stampPtr, oddStamp);
            Thread.MemoryBarrier();

            payloadPtr[0] = nextSeq;
            payloadPtr[1] = Stopwatch.GetTimestamp();

            Volatile.Write(ref *stampPtr, nextSeq << 1);
            Volatile.Write(ref PublishedSeqRef, nextSeq);

            seq = nextSeq;
            if ((seq & 0x3FF) == 0) Thread.Yield();
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public long ReadLatestToSpan(Span<byte> destination, CancellationToken ct = default)
    {
        if (destination.Length < SlotPayloadSize)
            throw new ArgumentException("Destination too small", nameof(destination));

        byte* ring = _ringBase;
        int mask = _mask;

        fixed (byte* dstPtr = destination)
        {
            while (!ct.IsCancellationRequested)
            {
                long seq = Volatile.Read(ref PublishedSeqRef);
                if (seq <= 0)
                {
                    Thread.SpinWait(16);
                    continue;
                }

                byte* slotPtr = ring + ((nuint)(seq & mask) * SlotStride);
                long* stampPtr = (long*)slotPtr;
                long s1 = Volatile.Read(ref *stampPtr);
                if ((s1 & 1L) != 0 || (s1 >> 1) != seq) continue;

                Unsafe.CopyBlockUnaligned(dstPtr, slotPtr + PayloadOffset, SlotPayloadSize);

                Thread.MemoryBarrier();
                long s2 = Volatile.Read(ref *stampPtr);
                if (s1 == s2 && (s2 >> 1) == seq)
                {
                    return seq;
                }
            }
        }
        ct.ThrowIfCancellationRequested();
        return 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void ReadLatestToPtr(byte* dstPtr, CancellationToken ct = default)
    {
        byte* ring = _ringBase;
        int mask = _mask;

        while (!ct.IsCancellationRequested)
        {
            long seq = Volatile.Read(ref PublishedSeqRef);
            if (seq <= 0)
            {
                Thread.SpinWait(16);
                continue;
            }

            byte* slotPtr = ring + ((nuint)(seq & mask) * SlotStride);
            long* stampPtr = (long*)slotPtr;
            long s1 = Volatile.Read(ref *stampPtr);
            if ((s1 & 1L) != 0 || (s1 >> 1) != seq) continue;

            Unsafe.CopyBlockUnaligned(dstPtr, slotPtr + PayloadOffset, SlotPayloadSize);

            Thread.MemoryBarrier();
            long s2 = Volatile.Read(ref *stampPtr);
            if (s1 == s2 && (s2 >> 1) == seq)
            {
                return;
            }
        }
        ct.ThrowIfCancellationRequested();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int ReadNextBatchToPtr(ref long cursor, byte* dstPtr, int maxFrames)
    {
        long head = Volatile.Read(ref PublishedSeqRef);
        if (head <= 0) return 0;

        if (cursor <= 0)
        {
            cursor = head;
        }
        else if (head - cursor >= _capacity)
        {
            long target = head - (_capacity >> 1);
            Interlocked.Add(ref LappedRef, target - cursor);
            cursor = target;
        }

        int read = 0;
        byte* ring = _ringBase;
        int mask = _mask;

        while (cursor <= head && read < maxFrames)
        {
            byte* slotPtr = ring + ((nuint)(cursor & mask) * SlotStride);
            long* stampPtr = (long*)slotPtr;
            long s1 = Volatile.Read(ref *stampPtr);
            if ((s1 & 1L) != 0) break;

            long expectedSeq = s1 >> 1;
            if (expectedSeq != cursor)
            {
                head = Volatile.Read(ref PublishedSeqRef);
                if (head - cursor >= _capacity)
                {
                    long target = head - (_capacity >> 1);
                    Interlocked.Add(ref LappedRef, target - cursor);
                    cursor = target;
                    continue;
                }
                if (expectedSeq > cursor && expectedSeq <= head)
                {
                    Interlocked.Add(ref LappedRef, expectedSeq - cursor);
                    cursor = expectedSeq;
                    continue;
                }
                break;
            }

            Unsafe.CopyBlockUnaligned(
                dstPtr + ((nuint)read * SlotPayloadSize),
                slotPtr + PayloadOffset,
                SlotPayloadSize);

            Thread.MemoryBarrier();
            long s2 = Volatile.Read(ref *stampPtr);
            if (s1 == s2)
            {
                read++;
                cursor++;
            }
            else
            {
                head = Volatile.Read(ref PublishedSeqRef);
                if (head - cursor >= _capacity)
                {
                    long target = head - (_capacity >> 1);
                    Interlocked.Add(ref LappedRef, target - cursor);
                    cursor = target;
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
    public void RecordConsumed(long count) => Interlocked.Add(ref ConsumedRef, count);

    public (long Published, long Produced, long Consumed, long Lapped) GetStats()
    {
        if (Volatile.Read(ref _disposed) != 0) return default;
        long p = Volatile.Read(ref PublishedSeqRef);
        return (p, p, Volatile.Read(ref ConsumedRef), Volatile.Read(ref LappedRef));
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
