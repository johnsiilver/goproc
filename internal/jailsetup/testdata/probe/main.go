// Command probe starts with package jailsetup linked in, for TestProbesAreApart, which runs it where some calls end a
// process, and as the program that probes run. With $GOPROC_TEST_DROP_ROOT, it first gives up root but for
// CAP_SYS_ADMIN and CAP_NET_ADMIN, as a daemon that keeps them does, and checks a network policy, for
// TestCheckNetworkKeepsCapabilities. With $GOPROC_TEST_DROP_NET_ADMIN_BOUNDING, it stays root but drops CAP_NET_ADMIN
// from its bounding set. With $GOPROC_TEST_DROP_ROOT_IDS, it gives up root but for CAP_SETUID, CAP_SETGID and CAP_KILL,
// keeping its groups, and checks an Identity policy, for TestCheckIdentityWhereSetgroupsEndsProcess.
package main

import (
	"fmt"
	"os"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/johnsiilver/goproc/internal/jailsetup"
	"github.com/johnsiilver/goproc/jail"
)

func main() {
	if os.Getenv("GOPROC_TEST_DROP_NET_ADMIN_BOUNDING") != "" {
		// Root, but a process it starts does not get CAP_NET_ADMIN.
		_, _, errno := syscall.AllThreadsSyscall(unix.SYS_PRCTL, unix.PR_CAPBSET_DROP, unix.CAP_NET_ADMIN, 0)
		p := jail.Policy{Linux: jail.Linux{Identity: jail.Identity{UID: 65534, GID: 65534}, Network: jail.Network{Egress: []jail.NetworkRule{}}}}
		fmt.Println("check:", errno, jailsetup.Check(p, 0))
		return
	}
	if os.Getenv("GOPROC_TEST_DROP_ROOT") != "" {
		fmt.Println("check:", dropRoot(true, unix.CAP_SYS_ADMIN, unix.CAP_NET_ADMIN),
			jailsetup.Check(jail.Policy{Linux: jail.Linux{Network: jail.Network{Egress: []jail.NetworkRule{}}}}, 0))
		return
	}
	if os.Getenv("GOPROC_TEST_DROP_ROOT_IDS") != "" {
		fmt.Println("check:", dropRoot(false, unix.CAP_SETUID, unix.CAP_SETGID, unix.CAP_KILL),
			jailsetup.Check(jail.Policy{Linux: jail.Linux{Identity: jail.Identity{UID: 65534, GID: 65534}}}, 0))
		return
	}
	fmt.Println("started", jailsetup.Check(jail.Policy{}, 0) == nil)
}

// dropRoot makes every thread run as UID and GID 65534 with only caps, permitted and effective, not inheritable or
// ambient, and none in its bounding set, as libcap-ng's CAPNG_CLEAR_BOUNDING leaves it. Its groups are cleared if
// clearGroups.
func dropRoot(clearGroups bool, caps ...uint) error {
	if _, _, errno := syscall.AllThreadsSyscall(unix.SYS_PRCTL, unix.PR_SET_KEEPCAPS, 1, 0); errno != 0 {
		return fmt.Errorf("keep capabilities: %w", errno)
	}
	for c := 0; c <= unix.CAP_LAST_CAP; c++ {
		if _, _, errno := syscall.AllThreadsSyscall(unix.SYS_PRCTL, unix.PR_CAPBSET_DROP, uintptr(c), 0); errno != 0 && errno != unix.EINVAL {
			return fmt.Errorf("drop capability %d from the bounding set: %w", c, errno)
		}
	}
	if clearGroups {
		if err := syscall.Setgroups(nil); err != nil {
			return err
		}
	}
	if err := syscall.Setresgid(65534, 65534, 65534); err != nil {
		return err
	}
	if err := syscall.Setresuid(65534, 65534, 65534); err != nil {
		return err
	}
	hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var data [2]unix.CapUserData
	for _, c := range caps {
		data[c/32].Permitted |= 1 << (c % 32)
		data[c/32].Effective |= 1 << (c % 32)
	}
	if _, _, errno := syscall.AllThreadsSyscall(unix.SYS_CAPSET, uintptr(unsafe.Pointer(&hdr)), uintptr(unsafe.Pointer(&data[0])), 0); errno != 0 {
		return fmt.Errorf("set capabilities: %w", errno)
	}
	return nil
}
