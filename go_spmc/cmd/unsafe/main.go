package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"runtime"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"benchmark_go_spmc/pkg/common"
	"golang.org/x/sys/unix"
)

const (
	ringCapacity  = 65536
	ringMask      = ringCapacity - 1
	slotStride    = 128 // 64B isolated stamp line + 64B payload line
	payloadOffset = 64
)

// UnsafeSpmcBuffer allocates off-heap page-aligned memory via syscall.Mmap
// with 128-byte cache-line isolated slots and unsafe pointer loads/stores.
type UnsafeSpmcBuffer struct {
	mem       []byte
	basePtr   unsafe.Pointer
	published atomic.Int64
	consumed  atomic.Int64
	lapped    atomic.Int64
	stopCh    chan struct{}
	doneCh    chan struct{}
	started   atomic.Bool
}

func NewUnsafeSpmcBuffer() *UnsafeSpmcBuffer {
	totalBytes := ringCapacity * slotStride
	mem, err := syscall.Mmap(-1, 0, totalBytes, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	if err != nil {
		log.Fatalf("mmap failed: %v", err)
	}
	b := &UnsafeSpmcBuffer{
		mem:     mem,
		basePtr: unsafe.Pointer(&mem[0]),
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
	tmpl := []byte("SPMC_GO_UNSAFE_MMAP_0000000000000000000000000000")
	for i := 0; i < ringCapacity; i++ {
		dst := unsafe.Add(b.basePtr, uintptr(i)*slotStride+payloadOffset+16)
		copy(unsafe.Slice((*byte)(dst), 48), tmpl)
	}
	return b
}

func (b *UnsafeSpmcBuffer) Start() {
	if !b.started.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer close(b.doneCh)
		var seq int64
		base := b.basePtr
		for {
			select {
			case <-b.stopCh:
				return
			default:
			}
			seq++
			slotPtr := unsafe.Add(base, uintptr(seq&ringMask)*slotStride)
			stamp := (*atomic.Int64)(slotPtr)
			pPtr := unsafe.Add(slotPtr, payloadOffset)

			stamp.Store((seq << 1) + 1)
			*(*int64)(pPtr) = seq
			*(*int64)(unsafe.Add(pPtr, 8)) = time.Now().UnixNano()
			stamp.Store(seq << 1)
			b.published.Store(seq)

			if seq&0x3FF == 0 {
				runtime.Gosched()
			}
		}
	}()
}

func (b *UnsafeSpmcBuffer) Stop() {
	close(b.stopCh)
	<-b.doneCh
	if b.mem != nil {
		_ = syscall.Munmap(b.mem)
		b.mem = nil
	}
}

func (b *UnsafeSpmcBuffer) ReadLatest(dst []byte) int {
	dstPtr := unsafe.Pointer(unsafe.SliceData(dst))
	for {
		head := b.published.Load()
		if head <= 0 {
			runtime.Gosched()
			continue
		}
		if b.tryReadPtr(head, dstPtr) {
			return common.SlotPayloadSize
		}
		runtime.Gosched()
	}
}

func (b *UnsafeSpmcBuffer) ReadNextBatch(nextSeq *int64, dst []byte, maxFrames int) int {
	head := b.published.Load()
	if head <= 0 {
		return 0
	}
	ns := *nextSeq
	if ns <= 0 {
		ns = head
	} else if head-ns >= ringCapacity {
		target := head - (ringCapacity >> 1)
		b.lapped.Add(target - ns)
		ns = target
	}

	dstBase := unsafe.Pointer(unsafe.SliceData(dst))
	read := 0
	retries := 0
	for read < maxFrames && ns <= head {
		if b.tryReadPtr(ns, unsafe.Add(dstBase, uintptr(read)*common.SlotPayloadSize)) {
			read++
			ns++
			retries = 0
		} else {
			head = b.published.Load()
			if head-ns >= ringCapacity {
				target := head - (ringCapacity >> 1)
				b.lapped.Add(target - ns)
				ns = target
			} else {
				retries++
				if retries > 64 {
					break
				}
				runtime.Gosched()
			}
		}
	}
	*nextSeq = ns
	if read > 0 {
		b.consumed.Add(int64(read))
	}
	return read
}

func (b *UnsafeSpmcBuffer) tryReadPtr(seq int64, dst unsafe.Pointer) bool {
	slotPtr := unsafe.Add(b.basePtr, uintptr(seq&ringMask)*slotStride)
	stamp := (*atomic.Int64)(slotPtr)
	s1 := stamp.Load()
	if s1&1 != 0 || (s1>>1) != seq {
		return false
	}
	pPtr := unsafe.Add(slotPtr, payloadOffset)
	// 8x 64-bit word copy directly from mmap off-heap buffer
	for i := uintptr(0); i < 8; i++ {
		*(*uint64)(unsafe.Add(dst, i*8)) = *(*uint64)(unsafe.Add(pPtr, i*8))
	}
	s2 := stamp.Load()
	return s1 == s2
}

func (b *UnsafeSpmcBuffer) Stats() common.SpmcStats {
	pub := b.published.Load()
	return common.SpmcStats{
		Published: pub,
		Produced:  pub,
		Consumed:  b.consumed.Load(),
		Lapped:    b.lapped.Load(),
	}
}

func reusePortConfig() net.ListenConfig {
	return net.ListenConfig{
		Control: func(network, address string, c syscall.RawConn) error {
			var opErr error
			if err := c.Control(func(fd uintptr) {
				opErr = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_REUSEPORT, 1)
			}); err != nil {
				return err
			}
			return opErr
		},
	}
}

func main() {
	http1Port, h2cPort, tlsQuicPort := "9087", "9187", "9447"
	if len(os.Args) > 1 {
		http1Port = os.Args[1]
	}
	if len(os.Args) > 2 {
		h2cPort = os.Args[2]
	}
	if len(os.Args) > 3 {
		tlsQuicPort = os.Args[3]
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	lc := reusePortConfig()
	spmc := NewUnsafeSpmcBuffer()
	err := common.RunServer(
		ctx,
		"GO SPMC UNSAFE",
		http1Port, h2cPort, tlsQuicPort,
		spmc,
		true,
		func(addr string) (net.Listener, error) { return lc.Listen(ctx, "tcp", addr) },
		func(addr string) (net.PacketConn, error) { return lc.ListenPacket(ctx, "udp", addr) },
	)
	if err != nil {
		log.Fatal(err)
	}
}
