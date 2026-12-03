package common

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/quic-go/quicvarint"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

const SlotPayloadSize = 64

type SpmcStats struct {
	Published int64
	Produced  int64
	Consumed  int64
	Lapped    int64
}

type SpmcBuffer interface {
	Start()
	Stop()
	ReadLatest(dst []byte) int
	ReadNextBatch(nextSeq *int64, dst []byte, maxFrames int) int
	Stats() SpmcStats
}

type Metrics struct {
	HttpRequests atomic.Int64
	WsMessages   atomic.Int64
	WtMessages   atomic.Int64
	BytesSent    atomic.Int64
	Errors       atomic.Int64
}

func GenerateSelfSignedTLS() (tls.Certificate, error) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(365 * 24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
	}, nil
}

func StartReporter(ctx context.Context, name string, spmc SpmcBuffer, m *Metrics) {
	go func() {
		var prevProd, prevHttp, prevWs, prevWt, prevBytes int64
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				st := spmc.Stats()
				h := m.HttpRequests.Load()
				w := m.WsMessages.Load()
				wt := m.WtMessages.Load()
				b := m.BytesSent.Load()
				e := m.Errors.Load()
				fmt.Printf("[%s] SPMC Prod: %d/s | HTTP: %d/s | WS: %d/s | WT: %d/s | Bandwidth: %.2f MB/s | Err: %d\n",
					name, st.Produced-prevProd, h-prevHttp, w-prevWs, wt-prevWt,
					float64(b-prevBytes)/(1024*1024), e)
				prevProd, prevHttp, prevWs, prevWt, prevBytes = st.Produced, h, w, wt, b
			}
		}
	}()
}

func RunServer(
	ctx context.Context,
	name string,
	http1Port, h2cPort, tlsQuicPort string,
	spmc SpmcBuffer,
	usePool bool,
	listenTCP func(addr string) (net.Listener, error),
	listenUDP func(addr string) (net.PacketConn, error),
) error {
	cert, err := GenerateSelfSignedTLS()
	if err != nil {
		return err
	}

	metrics := &Metrics{}
	spmc.Start()
	defer spmc.Stop()
	StartReporter(ctx, name, spmc, metrics)

	var slabPool sync.Pool
	if usePool {
		slabPool.New = func() any {
			b := make([]byte, 256*(5+SlotPayloadSize))
			return &b
		}
	}
	getBuf := func(size int) ([]byte, func()) {
		if usePool {
			ptr := slabPool.Get().(*[]byte)
			return (*ptr)[:size], func() { slabPool.Put(ptr) }
		}
		return make([]byte, size), func() {}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		buf, rel := getBuf(SlotPayloadSize)
		defer rel()
		n := spmc.ReadLatest(buf)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(n))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(buf[:n])
		metrics.HttpRequests.Add(1)
		metrics.BytesSent.Add(int64(n))
	})

	mux.HandleFunc("/spmc", func(w http.ResponseWriter, r *http.Request) {
		buf, rel := getBuf(SlotPayloadSize)
		defer rel()
		n := spmc.ReadLatest(buf)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(n))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(buf[:n])
		metrics.HttpRequests.Add(1)
		metrics.BytesSent.Add(int64(n))
	})

	mux.HandleFunc("/spmc/stream", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		mode := q.Get("mode")
		continuous := strings.EqualFold(mode, "continuous") || strings.EqualFold(mode, "stream")
		count := 1000
		if !continuous {
			if cStr := q.Get("count"); cStr != "" {
				if parsed, err := strconv.Atoi(cStr); err == nil {
					if parsed <= 0 {
						continuous = true
					} else if parsed <= 1_000_000 {
						count = parsed
					} else {
						count = 1_000_000
					}
				}
			}
		}

		w.Header().Set("Content-Type", "application/octet-stream")
		if !continuous {
			w.Header().Set("Content-Length", strconv.FormatInt(int64(count)*SlotPayloadSize, 10))
		}
		w.WriteHeader(http.StatusOK)
		metrics.HttpRequests.Add(1)

		rc := http.NewResponseController(w)
		const batchFrames = 256
		buf, rel := getBuf(batchFrames * SlotPayloadSize)
		defer rel()

		var cursor int64
		sent := 0
		empty := 0
		rctx := r.Context()
		for (continuous || sent < count) && rctx.Err() == nil {
			toRead := batchFrames
			if !continuous && count-sent < batchFrames {
				toRead = count - sent
			}
			read := spmc.ReadNextBatch(&cursor, buf, toRead)
			if read == 0 {
				empty++
				if empty < 8 {
					runtime.Gosched()
				} else {
					time.Sleep(time.Millisecond)
				}
				continue
			}
			empty = 0
			bytes := read * SlotPayloadSize
			if _, err := w.Write(buf[:bytes]); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
			sent += read
			metrics.BytesSent.Add(int64(bytes))
		}
	})

	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		st := spmc.Stats()
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"server":"%s","protocol":"%s","spmc":{"published":%d,"produced":%d,"consumed":%d,"lapped":%d},"metrics":{"httpRequests":%d,"wsMessages":%d,"wtMessages":%d,"bytesSent":%d,"errors":%d}}`,
			name, r.Proto, st.Published, st.Produced, st.Consumed, st.Lapped,
			metrics.HttpRequests.Load(), metrics.WsMessages.Load(), metrics.WtMessages.Load(), metrics.BytesSent.Load(), metrics.Errors.Load())
	})

	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			metrics.Errors.Add(1)
			return
		}
		defer c.CloseNow()

		wctx := r.Context()
		streamMode := strings.EqualFold(r.URL.Query().Get("mode"), "stream")

		runWsStream := func() {
			const batchFrames = 64
			buf, rel := getBuf(batchFrames * SlotPayloadSize)
			defer rel()

			sctx, cancel := context.WithCancel(wctx)
			defer cancel()
			go func() {
				for sctx.Err() == nil {
					if _, _, err := c.Read(sctx); err != nil {
						cancel()
						return
					}
				}
			}()

			var cursor int64
			empty := 0
			for sctx.Err() == nil {
				read := spmc.ReadNextBatch(&cursor, buf, batchFrames)
				if read == 0 {
					empty++
					if empty < 8 {
						runtime.Gosched()
					} else {
						time.Sleep(time.Millisecond)
					}
					continue
				}
				empty = 0
				bytes := read * SlotPayloadSize
				if err := c.Write(sctx, websocket.MessageBinary, buf[:bytes]); err != nil {
					return
				}
				metrics.WsMessages.Add(int64(read))
				metrics.BytesSent.Add(int64(bytes))
			}
		}

		if streamMode {
			runWsStream()
			return
		}

		sendBuf, rel := getBuf(SlotPayloadSize)
		defer rel()
		for wctx.Err() == nil {
			_, msg, err := c.Read(wctx)
			if err != nil {
				return
			}
			if string(msg) == "STREAM" {
				runWsStream()
				return
			}
			n := spmc.ReadLatest(sendBuf)
			if err := c.Write(wctx, websocket.MessageBinary, sendBuf[:n]); err != nil {
				return
			}
			metrics.WsMessages.Add(1)
			metrics.BytesSent.Add(int64(n))
		}
	})

	mux.HandleFunc("/wt", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			metrics.Errors.Add(1)
			http.Error(w, "expected CONNECT", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
		case <-ctx.Done():
		}
	})

	handleGrpc := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Add("Trailer", "Grpc-Status")
		w.WriteHeader(http.StatusOK)
		rc := http.NewResponseController(w)
		_ = rc.Flush()

		drainBody := func() {
			tmp := make([]byte, 4096)
			for {
				n, err := r.Body.Read(tmp)
				if n > 0 {
					metrics.BytesSent.Add(int64(n))
				}
				if err != nil {
					return
				}
			}
		}

		sendOneGrpc := func() {
			buf, rel := getBuf(5 + SlotPayloadSize)
			defer rel()
			buf[0] = 0
			binary.BigEndian.PutUint32(buf[1:5], SlotPayloadSize)
			spmc.ReadLatest(buf[5:])
			_, _ = w.Write(buf[:5+SlotPayloadSize])
			_ = rc.Flush()
			metrics.HttpRequests.Add(1)
			metrics.BytesSent.Add(int64(5 + SlotPayloadSize))
		}

		streamGrpc := func() {
			const batchFrames = 64
			const grpcSize = 5 + SlotPayloadSize
			raw, relRaw := getBuf(batchFrames * SlotPayloadSize)
			defer relRaw()
			gbuf, relG := getBuf(batchFrames * grpcSize)
			defer relG()

			metrics.HttpRequests.Add(1)
			var cursor int64
			empty := 0
			rctx := r.Context()
			for rctx.Err() == nil {
				read := spmc.ReadNextBatch(&cursor, raw, batchFrames)
				if read == 0 {
					empty++
					if empty < 8 {
						runtime.Gosched()
					} else {
						time.Sleep(time.Millisecond)
					}
					continue
				}
				empty = 0
				for i := 0; i < read; i++ {
					off := i * grpcSize
					gbuf[off] = 0
					binary.BigEndian.PutUint32(gbuf[off+1:off+5], SlotPayloadSize)
					copy(gbuf[off+5:off+grpcSize], raw[i*SlotPayloadSize:(i+1)*SlotPayloadSize])
				}
				bytes := read * grpcSize
				if _, err := w.Write(gbuf[:bytes]); err != nil {
					return
				}
				if err := rc.Flush(); err != nil {
					return
				}
				metrics.BytesSent.Add(int64(bytes))
			}
		}

		switch r.URL.Path {
		case "/spmc.SpmcService/Unary", "/spmc.SpmcService/ClientStream":
			drainBody()
			sendOneGrpc()
		case "/spmc.SpmcService/ServerStream":
			drainBody()
			streamGrpc()
		case "/spmc.SpmcService/BidiStream":
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				drainBody()
			}()
			streamGrpc()
			wg.Wait()
		default:
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Grpc-Status", "0")
	}

	mux.HandleFunc("/spmc.SpmcService/Unary", handleGrpc)
	mux.HandleFunc("/spmc.SpmcService/ServerStream", handleGrpc)
	mux.HandleFunc("/spmc.SpmcService/ClientStream", handleGrpc)
	mux.HandleFunc("/spmc.SpmcService/BidiStream", handleGrpc)

	h2Srv := &http2.Server{MaxConcurrentStreams: 2048}
	h2cHandler := h2c.NewHandler(mux, h2Srv)

	tlsCfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"h2", "http/1.1"},
	}

	h3TLS := http3.ConfigureTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{cert},
	})
	h3Srv := &http3.Server{
		Addr:            ":" + tlsQuicPort,
		TLSConfig:       h3TLS,
		Handler:         mux,
		EnableDatagrams: false,
		AdditionalSettings: map[uint64]uint64{
			0x2b603742: 1,
			0x2c7cf000: 1,
			0x14e9cd29: 1<<62 - 1,
			0xffd277:   1,
		},
		QUICConfig: &quic.Config{
			MaxIncomingStreams:    2048,
			MaxIncomingUniStreams: 2048,
		},
	}

	ln1, err := listenTCP(":" + http1Port)
	if err != nil {
		return err
	}
	ln2, err := listenTCP(":" + h2cPort)
	if err != nil {
		return err
	}
	lnTLS, err := listenTCP(":" + tlsQuicPort)
	if err != nil {
		return err
	}
	udpConn, err := listenUDP(":" + tlsQuicPort)
	if err != nil {
		return err
	}

	quicLn, err := quic.ListenEarly(udpConn, h3TLS, h3Srv.QUICConfig)
	if err != nil {
		return err
	}

	errCh := make(chan error, 4)
	srv1 := &http.Server{Handler: h2cHandler}
	srv2 := &http.Server{Handler: h2cHandler}
	srvTLS := &http.Server{Handler: mux, TLSConfig: tlsCfg}
	_ = http2.ConfigureServer(srvTLS, h2Srv)

	go func() { errCh <- srv1.Serve(ln1) }()
	go func() { errCh <- srv2.Serve(ln2) }()
	go func() { errCh <- srvTLS.ServeTLS(lnTLS, "", "") }()
	go func() {
		errCh <- serveHTTP3AndWT(ctx, quicLn, h3Srv, spmc, metrics, getBuf)
	}()

	fmt.Printf("%s listening: HTTP/1.1+WS :%s | h2c :%s | HTTPS(H1/H2/H3/WSS/WebTransport) :%s\n",
		name, http1Port, h2cPort, tlsQuicPort)

	select {
	case <-ctx.Done():
		_ = srv1.Close()
		_ = srv2.Close()
		_ = srvTLS.Close()
		_ = quicLn.Close()
		_ = h3Srv.Close()
		return nil
	case err := <-errCh:
		if err == io.EOF || err == http.ErrServerClosed {
			return nil
		}
		return err
	}
}

func serveHTTP3AndWT(
	ctx context.Context,
	ln *quic.EarlyListener,
	h3Srv *http3.Server,
	spmc SpmcBuffer,
	metrics *Metrics,
	getBuf func(int) ([]byte, func()),
) error {
	for {
		qconn, err := ln.Accept(ctx)
		if err != nil {
			return err
		}
		go func(c *quic.Conn) {
			hconn, err := h3Srv.NewRawServerConn(c)
			if err != nil {
				return
			}
			go func() {
				for {
					uStr, err := c.AcceptUniStream(ctx)
					if err != nil {
						return
					}
					go func(s *quic.ReceiveStream) {
						typ, err := quicvarint.Peek(s)
						if err != nil {
							s.CancelRead(quic.StreamErrorCode(http3.ErrCodeNoError))
							return
						}
						if typ == 0x54 {
							// Drain client unidirectional WT stream if opened.
							buf := make([]byte, 256)
							for {
								if _, rerr := s.Read(buf); rerr != nil {
									return
								}
							}
						}
						hconn.HandleUnidirectionalStream(s)
					}(uStr)
				}
			}()
			for {
				bStr, err := c.AcceptStream(ctx)
				if err != nil {
					return
				}
				go func(s *quic.Stream) {
					typ, err := quicvarint.Peek(s)
					if err != nil {
						s.CancelRead(quic.StreamErrorCode(http3.ErrCodeRequestIncomplete))
						s.CancelWrite(quic.StreamErrorCode(http3.ErrCodeRequestIncomplete))
						return
					}
					if typ != 0x41 {
						hconn.HandleRequestStream(s)
						return
					}
					handleWtStream(ctx, c.Context(), s, spmc, metrics, getBuf)
				}(bStr)
			}
		}(qconn)
	}
}

func handleWtStream(
	srvCtx context.Context,
	connCtx context.Context,
	st *quic.Stream,
	spmc SpmcBuffer,
	metrics *Metrics,
	getBuf func(int) ([]byte, func()),
) {
	defer st.Close()
	vr := quicvarint.NewReader(st)
	if _, err := quicvarint.Read(vr); err != nil {
		return
	}
	if _, err := quicvarint.Read(vr); err != nil {
		return
	}

	recv := make([]byte, 256)
	sendBuf, rel := getBuf(64 * SlotPayloadSize)
	defer rel()

	for srvCtx.Err() == nil && connCtx.Err() == nil {
		n, err := st.Read(recv)
		if n > 0 {
			if n == 6 && string(recv[:6]) == "STREAM" {
				var cursor int64
				empty := 0
				for srvCtx.Err() == nil && connCtx.Err() == nil {
					read := spmc.ReadNextBatch(&cursor, sendBuf, 64)
					if read == 0 {
						empty++
						if empty < 8 {
							runtime.Gosched()
						} else {
							time.Sleep(time.Millisecond)
						}
						continue
					}
					empty = 0
					bytes := read * SlotPayloadSize
					if _, werr := st.Write(sendBuf[:bytes]); werr != nil {
						return
					}
					metrics.WtMessages.Add(int64(read))
					metrics.BytesSent.Add(int64(bytes))
				}
				return
			}
			ln := spmc.ReadLatest(sendBuf)
			if _, werr := st.Write(sendBuf[:ln]); werr != nil {
				return
			}
			metrics.WtMessages.Add(1)
			metrics.BytesSent.Add(int64(ln))
		}
		if err != nil {
			return
		}
	}
}
