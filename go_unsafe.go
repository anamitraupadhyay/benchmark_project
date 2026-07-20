package main

import (
	"log"
	"net"
	"os"
	"strconv"
	"sync/atomic"
	"time"
	"unsafe"
)

var (
	requestsProcessed uint64
	errorsEncountered uint64
	globalFileID      uint64
)

var responsePayload = []byte("OK")

func main() {
	go metricsReporter()

	listener, err := net.Listen("tcp", ":8082")
	if err != nil {
		log.Fatalf("Failed to bind: %v", err)
	}
	log.Println("🚀 Go Unsafe I/O Server listening on :8082")

	tempDir := []byte(os.TempDir())

	for {
		conn, err := listener.Accept()
		if err != nil {
			continue
		}
		go handleConnection(conn, tempDir)
	}
}

func handleConnection(conn net.Conn, tempDir []byte) {
	defer conn.Close()
	buf := make([]byte, 32)
	fileData := []byte("nasa_level_engineering_test_payload")

	pathBuf := make([]byte, 0, 128)
	pathBuf = append(pathBuf, tempDir...)
	pathBuf = append(pathBuf, "/go_io_unsafe_"...)
	baseLen := len(pathBuf)

	for {
		_, err := conn.Read(buf)
		if err != nil {
			return 
		}
		
		fileID := atomic.AddUint64(&globalFileID, 1)
		
		pathBuf = pathBuf[:baseLen]
		pathBuf = strconv.AppendUint(pathBuf, fileID, 10)
		pathBuf = append(pathBuf, ".tmp"...)

		filePath := unsafe.String(unsafe.SliceData(pathBuf), len(pathBuf))

		err = os.WriteFile(filePath, fileData, 0644)
		if err != nil {
			atomic.AddUint64(&errorsEncountered, 1)
			continue
		}

		err = os.Remove(filePath)
		if err != nil {
			atomic.AddUint64(&errorsEncountered, 1)
			continue
		}

		conn.Write(responsePayload)
		atomic.AddUint64(&requestsProcessed, 1)
	}
}

func metricsReporter() {
	var lastReqs uint64
	ticker := time.NewTicker(1 * time.Second)
	
	for range ticker.C {
		curr := atomic.LoadUint64(&requestsProcessed)
		errs := atomic.LoadUint64(&errorsEncountered)
		
		log.Printf("[GO UNSAFE METRICS] Throughput: %d req/sec | Total Errors: %d\n", curr-lastReqs, errs)
		lastReqs = curr
	}
}