package sock

import (
	"fmt"
	"net"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// Pair returns a private connected pair, with the child's side ready to pass as an extra file to exec. The Conn is the
// parent's end, which limits how many streams the worker can open (privateStreams).
func Pair() (*Conn, *os.File, error) {
	syscall.ForkLock.RLock()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err == nil {
		unix.CloseOnExec(fds[0])
		unix.CloseOnExec(fds[1])
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		return nil, nil, fmt.Errorf("create private worker socket: %w", err)
	}
	local := os.NewFile(uintptr(fds[0]), "goproc-parent")
	remote := os.NewFile(uintptr(fds[1]), "goproc-worker")
	c, err := FileConn(local)
	if err != nil {
		remote.Close()
		return nil, nil, err
	}
	return &Conn{c: c, end: privateParent}, remote, nil
}

// FileConn makes a pollable connection from f and takes ownership of f.
func FileConn(f *os.File) (net.Conn, error) {
	defer f.Close()
	c, err := net.FileConn(f)
	if err != nil {
		return nil, fmt.Errorf("open private worker socket: %w", err)
	}
	return c, nil
}
