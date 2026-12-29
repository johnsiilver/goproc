package jailsetup

import (
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"unsafe"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/jail"
	"golang.org/x/sys/unix"
)

var errRootNetwork = fmt.Errorf("network jail started by root requires an explicit non-root identity")

// Launch owns the parent-side resources for one worker. Start and Close must not race.
type Launch struct {
	cgroup  *cgroup
	network *network
	mu      sync.Mutex
	closed  bool
}

// Prepare configures the exec and reserves resources before the worker starts.
func Prepare(cmd *exec.Cmd, p jail.Policy) (*Launch, error) {
	l := &Launch{}
	cfg := p.Linux
	if i := cfg.Identity; !i.IsZero() {
		cmd.SysProcAttr.Credential = &syscall.Credential{Uid: i.UID, Gid: i.GID}
		cmd.Dir = "/"
	}
	if !cfg.Network.IsZero() {
		if os.Geteuid() == 0 && cfg.Identity.IsZero() {
			return nil, errors.Permanent(errRootNetwork)
		}
		n, err := prepareNetwork(cfg.Network)
		if err != nil {
			return nil, LaunchError(err)
		}
		l.network = n
		cmd.SysProcAttr.Cloneflags |= unix.CLONE_NEWNET
	}
	if !cfg.Resources.IsZero() {
		g, err := newCgroup(cfg.Resources)
		if err != nil {
			return nil, LaunchError(err)
		}
		l.cgroup = g
		cmd.SysProcAttr.UseCgroupFD = true
		cmd.SysProcAttr.CgroupFD = int(g.dir.Fd())
	}
	return l, nil
}

// Start completes setup before the worker is admitted. onFailure is called if a required helper exits unexpectedly.
func (l *Launch) Start(start, lifetime context.Context, pid int, onFailure func(error)) error {
	if l.network != nil {
		return l.network.start(start, lifetime, pid, onFailure)
	}
	return nil
}

// Close tears down resources after the worker has been reaped (or if exec failed).
func (l *Launch) Close() error {
	if l.network != nil {
		l.network.stop()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	if l.cgroup != nil {
		return l.cgroup.close()
	}
	return nil
}

// Kill uses the kernel cgroup interface if one was configured.
func (l *Launch) Kill() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cgroup == nil || l.closed {
		return nil
	}
	return l.cgroup.terminate()
}

// Apply checks the identity and locks down the child before it accepts work.
func (c Child) Apply() error {
	if !c.Enabled {
		return nil
	}
	// The parent gives the worker its socket and the files of its filesystem rules, see PinnedFD.
	closeInherited(PinnedFD - 3 + len(c.Filesystem))
	if i := c.Identity; !i.IsZero() {
		groups, err := os.Getgroups()
		if err != nil {
			return fmt.Errorf("read worker groups: %w", err)
		}
		if uint32(os.Getuid()) != i.UID || uint32(os.Geteuid()) != i.UID ||
			uint32(os.Getgid()) != i.GID || uint32(os.Getegid()) != i.GID || len(groups) != 0 {
			return errors.Permanent(fmt.Errorf("worker did not start with the requested UID, GID and empty supplementary groups"))
		}
	}
	// A worker that is not root keeps the ambient capabilities of its parent, such as CAP_SETUID, with which it could
	// become any user, root included. A worker that is root has every capability, such as CAP_SYS_MODULE, which no
	// Landlock rule or seccomp filter stops, and the kernel gives them back to whatever it starts unless it locks that off
	// first. It stays the owner of what root owns.
	if os.Geteuid() == 0 {
		if err := lockRootCapabilities(); err != nil {
			return permanent(err)
		}
	}
	if err := dropCapabilities(); err != nil {
		return permanent(err)
	}
	if err := restrictProcess(c.Network, c.Filesystem != nil); err != nil {
		return LaunchError(err)
	}
	if c.Filesystem != nil {
		return LaunchError(restrictFilesystem(c.Filesystem, c.RestrictUnixSockets))
	}
	return nil
}

// rootSecurebits keep a process that runs as root, and what it starts, from having capabilities for being root
// (capabilities(7)): SECBIT_NOROOT, SECBIT_NO_SETUID_FIXUP, SECBIT_NO_CAP_AMBIENT_RAISE, locked, and SECBIT_KEEP_CAPS_LOCKED.
// caps_cgo_linux.go sets the same.
const rootSecurebits = 1<<0 | 1<<1 | 1<<2 | 1<<3 | 1<<5 | 1<<6 | 1<<7

// lockRootCapabilities sets rootSecurebits on every thread of the process, which must still have CAP_SETPCAP. A build with
// cgo sets them in a C constructor, see dropCapabilities().
func lockRootCapabilities() error {
	_, _, errno := syscall.AllThreadsSyscall6(unix.SYS_PRCTL, unix.PR_SET_SECUREBITS, rootSecurebits, 0, 0, 0, 0)
	if errno != 0 && errno != unix.ENOTSUP {
		return fmt.Errorf("lock worker capabilities: %w", errno)
	}
	bits, err := unix.PrctlRetInt(unix.PR_GET_SECUREBITS, 0, 0, 0, 0)
	if err != nil {
		return fmt.Errorf("check worker securebits: %w", err)
	}
	if bits&rootSecurebits != rootSecurebits {
		return fmt.Errorf("worker securebits are %#x, want %#x set", bits, rootSecurebits)
	}
	return nil
}

// dropCapabilities clears every capability set of every thread of the process, and checks that none is left. Capabilities
// belong to a thread: one that kept them could, with CAP_SETUID, become root, or with CAP_SYS_ADMIN, leave its network
// namespace. A build without cgo drops them on all threads with AllThreadsSyscall. That is not supported with cgo, so
// such a build drops them in a C constructor, before the Go runtime starts its threads, see caps_cgo_linux.go.
func dropCapabilities() error {
	_, _, errno := syscall.AllThreadsSyscall6(unix.SYS_PRCTL, unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0, 0)
	switch errno {
	case 0, unix.EINVAL:
		header := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
		var caps [2]unix.CapUserData
		if _, _, errno := syscall.AllThreadsSyscall(unix.SYS_CAPSET, uintptr(unsafe.Pointer(&header)), uintptr(unsafe.Pointer(&caps[0])), 0); errno != 0 {
			return fmt.Errorf("drop worker capabilities: %w", errno)
		}
	case unix.ENOTSUP:
	default:
		return fmt.Errorf("clear ambient capabilities: %w", errno)
	}
	return checkNoCapabilities()
}

// checkNoCapabilities fails unless no thread of the process has a capability in its inheritable, permitted, effective
// or ambient set.
func checkNoCapabilities() error {
	tasks, err := os.ReadDir("/proc/self/task")
	if err != nil {
		return fmt.Errorf("check worker capabilities: %w", err)
	}
	for _, task := range tasks {
		b, err := os.ReadFile("/proc/self/task/" + task.Name() + "/status")
		if err != nil {
			if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ESRCH) {
				continue // The thread has exited, before or while it was read.
			}
			return fmt.Errorf("check worker capabilities: %w", err)
		}
		found := 0
		for line := range strings.Lines(string(b)) {
			name, value, ok := strings.Cut(line, ":")
			switch name {
			case "CapInh", "CapPrm", "CapEff", "CapAmb":
			default:
				continue
			}
			found++
			if v, err := strconv.ParseUint(strings.TrimSpace(value), 16, 64); !ok || err != nil || v != 0 {
				return fmt.Errorf("worker thread %s still has capabilities after dropping them: %s", task.Name(), strings.TrimSpace(line))
			}
		}
		if found != 4 {
			return fmt.Errorf("check worker capabilities: thread %s status has %d of 4 capability sets", task.Name(), found)
		}
	}
	return nil
}
