package jailsetup

import (
	"os"
	"strconv"

	"golang.org/x/sys/unix"
)

// inherited holds the descriptors above stderr without FD_CLOEXEC that a jailed worker had when this package was
// initialized: what it inherited, before anything in it could open more. GOPROC_JAILED must match envJailed in
// internal/wire.
var inherited = inheritedFDs(os.Getenv("GOPROC_JAILED") == "1")

func inheritedFDs(jailed bool) []int {
	if !jailed {
		return nil
	}
	var fds []int
	keep := func(fd int) {
		if flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0); err == nil && flags&unix.FD_CLOEXEC == 0 {
			fds = append(fds, fd)
		}
	}
	if entries, err := os.ReadDir("/proc/self/fd"); err == nil {
		for _, e := range entries {
			if fd, err := strconv.Atoi(e.Name()); err == nil && fd > 2 {
				keep(fd)
			}
		}
		return fds
	}
	var limit unix.Rlimit
	if unix.Getrlimit(unix.RLIMIT_NOFILE, &limit) != nil {
		limit.Cur = 1024
	}
	for fd := 3; uint64(fd) < min(limit.Cur, 1<<16); fd++ {
		keep(fd)
	}
	return fds
}

// closeInherited closes the descriptors that the worker inherited although the parent did not give them to it, such as
// ones that a C library of the parent opened without O_CLOEXEC: the parent gives it given descriptors from 3 on.
func closeInherited(given int) {
	for _, fd := range inherited {
		if fd >= 3+given {
			unix.Close(fd)
		}
	}
	inherited = nil
}
