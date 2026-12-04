//go:build !windows

package main

import (
	"syscall"

	"golang.org/x/sys/unix"
)

func allocOffHeap(size int) ([]byte, error) {
	return syscall.Mmap(-1, 0, size, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
}

func freeOffHeap(mem []byte) {
	_ = syscall.Munmap(mem)
}

func setReusePort(fd int) error {
	return unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEPORT, 1)
}
