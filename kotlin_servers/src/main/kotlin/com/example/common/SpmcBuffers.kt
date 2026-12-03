package com.example.common

import io.netty.buffer.ByteBuf
import java.lang.invoke.MethodHandles
import java.lang.invoke.VarHandle
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicLongArray
import java.util.concurrent.atomic.LongAdder

data class SpmcStatsSnapshot(
    val published: Long,
    val produced: Long,
    val consumed: Long,
    val lapped: Long
)

interface SpmcBuffer : AutoCloseable {
    val slotPayloadSize: Int
    val capacity: Int
    fun start()
    fun stop()
    fun readLatestInto(dst: ByteBuf): Int
    fun readLatestBytes(): ByteArray
    fun readNextBatchInto(cursorRef: LongArray, dst: ByteBuf, maxFrames: Int): Int
    fun stats(): SpmcStatsSnapshot
    override fun close() = stop()
}

/**
 * Idiomatic Kotlin OOP SPMC ring buffer (mirrors standard JVM heap ByteArray approach).
 */
class ManagedKotlinSpmcBuffer(
    override val capacity: Int = 65536,
    override val slotPayloadSize: Int = 64
) : SpmcBuffer {
    init {
        require(capacity > 0 && (capacity and (capacity - 1)) == 0) { "Capacity must be power of 2" }
    }

    private val mask = capacity - 1
    private val stamps = AtomicLongArray(capacity)
    private val slots: Array<ByteArray>
    private val publishedSeq = AtomicLong(0L)
    private val producedTotal = LongAdder()
    private val consumedTotal = LongAdder()
    private val lappedTotal = LongAdder()

    @Volatile
    private var running = false
    private var producerThread: Thread? = null

    init {
        val template = "SPMC_KOTLIN_PORT_FRAME_0000000000000000000000000".toByteArray(Charsets.US_ASCII)
        slots = Array(capacity) {
            ByteArray(slotPayloadSize).also { buf ->
                System.arraycopy(template, 0, buf, 16, minOf(template.size, slotPayloadSize - 16))
            }
        }
    }

    override fun start() {
        if (running) return
        running = true
        producerThread = Thread({
            var seq = 0L
            while (running) {
                seq++
                val idx = (seq and mask.toLong()).toInt()
                val slot = slots[idx]
                stamps.set(idx, (seq shl 1) + 1L)
                writeLongLE(slot, 0, seq)
                writeLongLE(slot, 8, System.nanoTime())
                stamps.set(idx, seq shl 1)
                publishedSeq.set(seq)
                producedTotal.increment()
                if ((seq and 0xFFFL) == 0L) {
                    Thread.yield()
                }
            }
        }, "SpmcProducer-KotlinPort").apply {
            isDaemon = true
            priority = Thread.NORM_PRIORITY + 1
            start()
        }
    }

    override fun stop() {
        running = false
        producerThread?.join(500)
    }

    override fun readLatestBytes(): ByteArray {
        val out = ByteArray(slotPayloadSize)
        while (running) {
            val head = publishedSeq.get()
            if (head <= 0L) {
                Thread.onSpinWait()
                continue
            }
            if (tryCopySlot(head, out, 0)) {
                consumedTotal.increment()
                return out
            }
            Thread.onSpinWait()
        }
        return out
    }

    override fun readLatestInto(dst: ByteBuf): Int {
        val tmp = readLatestBytes()
        dst.writeBytes(tmp)
        return slotPayloadSize
    }

    override fun readNextBatchInto(cursorRef: LongArray, dst: ByteBuf, maxFrames: Int): Int {
        var head = publishedSeq.get()
        if (head <= 0L) return 0

        var nextSeq = cursorRef[0]
        if (nextSeq <= 0L) {
            nextSeq = head
        } else if (head - nextSeq >= capacity) {
            val target = head - (capacity ushr 1)
            lappedTotal.add(target - nextSeq)
            nextSeq = target
        }

        val tmp = ByteArray(slotPayloadSize)
        var read = 0
        var retries = 0
        while (read < maxFrames && nextSeq <= head && running) {
            if (tryCopySlot(nextSeq, tmp, 0)) {
                dst.writeBytes(tmp)
                read++
                nextSeq++
                retries = 0
            } else {
                head = publishedSeq.get()
                if (head - nextSeq >= capacity) {
                    val target = head - (capacity ushr 1)
                    lappedTotal.add(target - nextSeq)
                    nextSeq = target
                } else {
                    if (++retries > 64) break
                    Thread.onSpinWait()
                }
            }
        }
        cursorRef[0] = nextSeq
        if (read > 0) consumedTotal.add(read.toLong())
        return read
    }

    private fun tryCopySlot(seq: Long, dst: ByteArray, offset: Int): Boolean {
        val idx = (seq and mask.toLong()).toInt()
        val s1 = stamps.get(idx)
        if ((s1 and 1L) != 0L || (s1 ushr 1) != seq) return false
        System.arraycopy(slots[idx], 0, dst, offset, slotPayloadSize)
        val s2 = stamps.get(idx)
        return s1 == s2
    }

    override fun stats() = SpmcStatsSnapshot(
        publishedSeq.get(),
        producedTotal.sum(),
        consumedTotal.sum(),
        lappedTotal.sum()
    )

    private fun writeLongLE(buf: ByteArray, off: Int, v: Long) {
        buf[off] = v.toByte()
        buf[off + 1] = (v ushr 8).toByte()
        buf[off + 2] = (v ushr 16).toByte()
        buf[off + 3] = (v ushr 24).toByte()
        buf[off + 4] = (v ushr 32).toByte()
        buf[off + 5] = (v ushr 40).toByte()
        buf[off + 6] = (v ushr 48).toByte()
        buf[off + 7] = (v ushr 56).toByte()
    }
}

/**
 * High-performance off-heap direct ByteBuffer SPMC ring buffer with 128-byte cache-line isolated slots
 * (64B stamp line + 64B payload line) and VarHandle volatile/acquire/release ordering for zero-allocation reads.
 */
class DirectOffHeapSpmcBuffer(
    override val capacity: Int = 65536,
    override val slotPayloadSize: Int = 64
) : SpmcBuffer {
    companion object {
        private const val SLOT_STRIDE = 128
        private const val PAYLOAD_OFFSET = 64
        private val LONG_LE: VarHandle =
            MethodHandles.byteBufferViewVarHandle(LongArray::class.java, ByteOrder.LITTLE_ENDIAN)
    }

    init {
        require(capacity > 0 && (capacity and (capacity - 1)) == 0) { "Capacity must be power of 2" }
        require(slotPayloadSize == 64) { "DirectOffHeapSpmcBuffer uses 64-byte slot payload" }
    }

    private val mask = capacity - 1L
    private val ringBuffer: ByteBuffer = ByteBuffer.allocateDirect(capacity * SLOT_STRIDE).order(ByteOrder.LITTLE_ENDIAN)
    private val stateBuffer: ByteBuffer = ByteBuffer.allocateDirect(256).order(ByteOrder.LITTLE_ENDIAN)
    private val producedTotal = LongAdder()
    private val consumedTotal = LongAdder()
    private val lappedTotal = LongAdder()

    @Volatile
    private var running = false
    private var producerThread: Thread? = null

    init {
        val template = "SPMC_KOTLIN_DIRECT_OFFHEAP_000000000000000000000".toByteArray(Charsets.US_ASCII)
        for (i in 0 until capacity) {
            val base = i * SLOT_STRIDE + PAYLOAD_OFFSET + 16
            for (j in 0 until minOf(template.size, 48)) {
                ringBuffer.put(base + j, template[j])
            }
        }
    }

    override fun start() {
        if (running) return
        running = true
        producerThread = Thread({
            var seq = 0L
            val ring = ringBuffer
            val state = stateBuffer
            val m = mask
            while (running) {
                seq++
                val slotOff = ((seq and m).toInt()) * SLOT_STRIDE
                val payloadOff = slotOff + PAYLOAD_OFFSET

                LONG_LE.setVolatile(ring, slotOff, (seq shl 1) + 1L)
                LONG_LE.setOpaque(ring, payloadOff, seq)
                LONG_LE.setOpaque(ring, payloadOff + 8, System.nanoTime())
                LONG_LE.setRelease(ring, slotOff, seq shl 1)

                LONG_LE.setRelease(state, 0, seq)
                producedTotal.increment()

                if ((seq and 0xFFFL) == 0L) {
                    Thread.yield()
                }
            }
        }, "SpmcProducer-KotlinPerf").apply {
            isDaemon = true
            priority = Thread.NORM_PRIORITY + 1
            start()
        }
    }

    override fun stop() {
        running = false
        producerThread?.join(500)
    }

    override fun readLatestInto(dst: ByteBuf): Int {
        val writerIdx = dst.writerIndex()
        dst.ensureWritable(slotPayloadSize)
        while (running) {
            val head = LONG_LE.getAcquire(stateBuffer, 0) as Long
            if (head <= 0L) {
                Thread.onSpinWait()
                continue
            }
            if (tryCopySlotToByteBuf(head, dst, writerIdx)) {
                dst.writerIndex(writerIdx + slotPayloadSize)
                consumedTotal.increment()
                return slotPayloadSize
            }
            Thread.onSpinWait()
        }
        return 0
    }

    override fun readLatestBytes(): ByteArray {
        val arr = ByteArray(slotPayloadSize)
        val wrap = ByteBuffer.wrap(arr).order(ByteOrder.LITTLE_ENDIAN)
        while (running) {
            val head = LONG_LE.getAcquire(stateBuffer, 0) as Long
            if (head <= 0L) {
                Thread.onSpinWait()
                continue
            }
            if (tryCopySlotToNio(head, wrap)) {
                consumedTotal.increment()
                return arr
            }
            Thread.onSpinWait()
        }
        return arr
    }

    override fun readNextBatchInto(cursorRef: LongArray, dst: ByteBuf, maxFrames: Int): Int {
        var head = LONG_LE.getAcquire(stateBuffer, 0) as Long
        if (head <= 0L) return 0

        var nextSeq = cursorRef[0]
        if (nextSeq <= 0L) {
            nextSeq = head
        } else if (head - nextSeq >= capacity) {
            val target = head - (capacity ushr 1)
            lappedTotal.add(target - nextSeq)
            nextSeq = target
        }

        val totalWritable = maxFrames * slotPayloadSize
        dst.ensureWritable(totalWritable)
        val baseWriterIdx = dst.writerIndex()

        var read = 0
        var retries = 0
        while (read < maxFrames && nextSeq <= head && running) {
            if (tryCopySlotToByteBuf(nextSeq, dst, baseWriterIdx + read * slotPayloadSize)) {
                read++
                nextSeq++
                retries = 0
            } else {
                head = LONG_LE.getAcquire(stateBuffer, 0) as Long
                if (head - nextSeq >= capacity) {
                    val target = head - (capacity ushr 1)
                    lappedTotal.add(target - nextSeq)
                    nextSeq = target
                } else {
                    if (++retries > 64) break
                    Thread.onSpinWait()
                }
            }
        }
        cursorRef[0] = nextSeq
        if (read > 0) {
            dst.writerIndex(baseWriterIdx + read * slotPayloadSize)
            consumedTotal.add(read.toLong())
        }
        return read
    }

    private fun tryCopySlotToByteBuf(seq: Long, dst: ByteBuf, dstOff: Int): Boolean {
        val slotOff = ((seq and mask).toInt()) * SLOT_STRIDE
        val s1 = LONG_LE.getAcquire(ringBuffer, slotOff) as Long
        if ((s1 and 1L) != 0L || (s1 ushr 1) != seq) return false

        val pOff = slotOff + PAYLOAD_OFFSET
        for (i in 0 until 8) {
            val v = LONG_LE.getOpaque(ringBuffer, pOff + (i shl 3)) as Long
            dst.setLongLE(dstOff + (i shl 3), v)
        }

        // Full volatile load prevents opaque payload loads from reordering past s2 on ARM64/JMM
        val s2 = LONG_LE.getVolatile(ringBuffer, slotOff) as Long
        return s1 == s2
    }

    private fun tryCopySlotToNio(seq: Long, dstNio: ByteBuffer): Boolean {
        val slotOff = ((seq and mask).toInt()) * SLOT_STRIDE
        val s1 = LONG_LE.getAcquire(ringBuffer, slotOff) as Long
        if ((s1 and 1L) != 0L || (s1 ushr 1) != seq) return false

        val pOff = slotOff + PAYLOAD_OFFSET
        for (i in 0 until 8) {
            val v = LONG_LE.getOpaque(ringBuffer, pOff + (i shl 3)) as Long
            dstNio.putLong(i shl 3, v)
        }

        val s2 = LONG_LE.getVolatile(ringBuffer, slotOff) as Long
        return s1 == s2
    }

    override fun stats() = SpmcStatsSnapshot(
        LONG_LE.getAcquire(stateBuffer, 0) as Long,
        producedTotal.sum(),
        consumedTotal.sum(),
        lappedTotal.sum()
    )
}
