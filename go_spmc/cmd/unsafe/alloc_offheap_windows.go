//go:build windows

package main

import (
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

func allocOffHeap(size int) ([]byte, error) {
	ptr, err := windows.VirtualAlloc(uintptr(unsafe.Pointer(nil)), uintptr(size), windows.MEM_COMMIT|windows.MEM_RESERVE, windows.PAGE_READWRITE)
	if err != nil {
		return nil, err
	}
	return unsafe.Slice((*byte)(unsafe.Pointer(ptr)), size), nil
}

func freeOffHeap(mem []byte) {
	if len(mem) == 0 {
		return
	}
	base := unsafe.Pointer(unsafe.SliceData(mem))
	_ = windows.VirtualFree(uintptr(base), 0, windows.MEM_RELEASE)
}

func setReusePort(fd int) error {
	// Windows has no SO_REUSEPORT; SO_REUSEADDR is the closest equivalent for
	// localhost benchmark listeners.
	return syscall.SetsockoptInt(syscall.Handle(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
}
