package main

import (
	"context"
	"encoding/binary"
	"log"
	"net"
	"os"
	"os/signal"
	"runtime"
	"sync/atomic"
	"syscall"
	"time"

	"benchmark_go_spmc/pkg/common"
)

const (
	ringCapacity = 65536
	ringMask     = ringCapacity - 1
)

type safeSlot struct {
	stamp   atomic.Int64
	payload [common.SlotPayloadSize]byte
}

// SafeSpmcBuffer is idiomatic Go safe memory (no unsafe, no mmap).
type SafeSpmcBuffer struct {
	slots     []safeSlot
	published atomic.Int64
	produced  atomic.Int64
	consumed  atomic.Int64
	lapped    atomic.Int64
	stopCh    chan struct{}
	doneCh    chan struct{}
	started   atomic.Bool
}

func NewSafeSpmcBuffer() *SafeSpmcBuffer {
	b := &SafeSpmcBuffer{
		slots:  make([]safeSlot, ringCapacity),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	tmpl := []byte("SPMC_GO_SAFE_FRAME_00000000000000000000000000000")
	for i := range b.slots {
		copy(b.slots[i].payload[16:], tmpl)
	}
	return b
}

func (b *SafeSpmcBuffer) Start() {
	if !b.started.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer close(b.doneCh)
		var seq int64
		for {
			select {
			case <-b.stopCh:
				return
			default:
			}
			seq++
			slot := &b.slots[seq&ringMask]
			slot.stamp.Store((seq << 1) + 1)
			binary.LittleEndian.PutUint64(slot.payload[0:8], uint64(seq))
			binary.LittleEndian.PutUint64(slot.payload[8:16], uint64(time.Now().UnixNano()))
			slot.stamp.Store(seq << 1)
			b.published.Store(seq)
			b.produced.Add(1)
			if seq&0xFFF == 0 {
				runtime.Gosched()
			}
		}
	}()
}

func (b *SafeSpmcBuffer) Stop() {
	close(b.stopCh)
	<-b.doneCh
}

func (b *SafeSpmcBuffer) ReadLatest(dst []byte) int {
	for {
		head := b.published.Load()
		if head <= 0 {
			runtime.Gosched()
			continue
		}
		if b.tryRead(head, dst) {
			b.consumed.Add(1)
			return common.SlotPayloadSize
		}
		runtime.Gosched()
	}
}

func (b *SafeSpmcBuffer) ReadNextBatch(nextSeq *int64, dst []byte, maxFrames int) int {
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

	read := 0
	retries := 0
	for read < maxFrames && ns <= head {
		off := read * common.SlotPayloadSize
		if b.tryRead(ns, dst[off:off+common.SlotPayloadSize]) {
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

func (b *SafeSpmcBuffer) tryRead(seq int64, dst []byte) bool {
	slot := &b.slots[seq&ringMask]
	s1 := slot.stamp.Load()
	if s1&1 != 0 || (s1>>1) != seq {
		return false
	}
	copy(dst, slot.payload[:])
	s2 := slot.stamp.Load()
	return s1 == s2
}

func (b *SafeSpmcBuffer) Stats() common.SpmcStats {
	return common.SpmcStats{
		Published: b.published.Load(),
		Produced:  b.produced.Load(),
		Consumed:  b.consumed.Load(),
		Lapped:    b.lapped.Load(),
	}
}

func main() {
	http1Port, h2cPort, tlsQuicPort := "9086", "9186", "9446"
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

	spmc := NewSafeSpmcBuffer()
	err := common.RunServer(
		ctx,
		"GO SPMC SAFE",
		http1Port, h2cPort, tlsQuicPort,
		spmc,
		false,
		func(addr string) (net.Listener, error) { return net.Listen("tcp", addr) },
		func(addr string) (net.PacketConn, error) {
			u, err := net.ResolveUDPAddr("udp", addr)
			if err != nil {
				return nil, err
			}
			return net.ListenUDP("udp", u)
		},
	)
	if err != nil {
		log.Fatal(err)
	}
}
