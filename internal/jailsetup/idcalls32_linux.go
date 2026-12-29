//go:build linux && (386 || arm)

package jailsetup

import "golang.org/x/sys/unix"

// The calls with which Go sets the IDs of a process that it starts, before exec: those of 32-bit IDs.
const (
	sysSetgroups = unix.SYS_SETGROUPS32
	sysSetgid    = unix.SYS_SETGID32
	sysSetuid    = unix.SYS_SETUID32
)
