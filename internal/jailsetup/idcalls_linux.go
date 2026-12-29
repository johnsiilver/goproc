//go:build linux && !386 && !arm

package jailsetup

import "golang.org/x/sys/unix"

// The calls with which Go sets the IDs of a process that it starts, before exec.
const (
	sysSetgroups = unix.SYS_SETGROUPS
	sysSetgid    = unix.SYS_SETGID
	sysSetuid    = unix.SYS_SETUID
)
