package jailsetup

import (
	"fmt"
	"os"
	"runtime"
	"unsafe"

	"golang.org/x/sys/unix"
)

func restrictThreads(network, filesystem bool) error {
	// With TSYNC the kernel also synchronizes no_new_privs, including onto threads not managed by the Go runtime.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return fmt.Errorf("set no_new_privs: %w", err)
	}
	f, err := workerFilter(network, filesystem)
	if err != nil {
		return err
	}
	p := unix.SockFprog{Len: uint16(len(f)), Filter: &f[0]}
	tid, _, errno := unix.Syscall(unix.SYS_SECCOMP, unix.SECCOMP_SET_MODE_FILTER, unix.SECCOMP_FILTER_FLAG_TSYNC, uintptr(unsafe.Pointer(&p)))
	runtime.KeepAlive(f)
	if errno != 0 {
		return fmt.Errorf("apply worker seccomp filter: %w", errno)
	}
	if tid != 0 {
		return fmt.Errorf("worker seccomp filter could not synchronize thread %d", tid)
	}
	return nil
}

// insn is a BPF instruction whose jumps go to labels. An instruction with a label and no code only marks where that is.
type insn struct {
	label  string
	code   uint16
	k      uint32
	jt, jf string // Where to go if the comparison holds, or does not. Empty means the next instruction.
}

// assemble resolves the labels of prog.
func assemble(prog []insn) ([]unix.SockFilter, error) {
	at := map[string]int{}
	n := 0
	for _, in := range prog {
		if in.label != "" {
			at[in.label] = n
			continue
		}
		n++
	}
	var f []unix.SockFilter
	for _, in := range prog {
		if in.label != "" {
			continue
		}
		jump := func(label string) (uint8, error) {
			if label == "" {
				return 0, nil
			}
			to, ok := at[label]
			if !ok || to <= len(f) || to-len(f)-1 > 255 {
				return 0, fmt.Errorf("seccomp filter: bad jump to %q", label)
			}
			return uint8(to - len(f) - 1), nil
		}
		jt, err := jump(in.jt)
		if err != nil {
			return nil, err
		}
		jf, err := jump(in.jf)
		if err != nil {
			return nil, err
		}
		f = append(f, unix.SockFilter{Code: in.code, K: in.k, Jt: jt, Jf: jf})
	}
	return f, nil
}

// pidCalls are the calls that change the limits or the scheduling of the process or thread that their first argument
// names. A worker can run as the user of the parent, which is all the kernel asks of most of them, so it could otherwise
// end the parent by lowering its CPU limit, or slow it down. A worker may only name itself, with 0.
var pidCalls = []uint32{
	unix.SYS_PRLIMIT64,
	unix.SYS_SCHED_SETAFFINITY,
	unix.SYS_SCHED_SETSCHEDULER,
	unix.SYS_SCHED_SETPARAM,
	unix.SYS_SCHED_SETATTR,
}

// metadataCalls change the mode, owner, attributes or extended attributes of a file by its path, which Landlock does not
// check: a worker could otherwise change those of any file of its user, such as making one that it may not read
// readable by everyone. The calls that do it through a descriptor that the worker opened are allowed. utimensat(), which
// changes times, is allowed only without a path, as futimens() calls it.
var metadataCalls = append([]uint32{
	unix.SYS_FCHMODAT,
	unix.SYS_FCHMODAT2,
	unix.SYS_FCHOWNAT,
	unix.SYS_FILE_SETATTR,
	unix.SYS_SETXATTR,
	unix.SYS_LSETXATTR,
	unix.SYS_SETXATTRAT,
	unix.SYS_REMOVEXATTR,
	unix.SYS_LREMOVEXATTR,
	unix.SYS_REMOVEXATTRAT,
}, legacyMetadataCalls...)

// processCalls reach into other processes: their memory, their descriptors, or what they run. A worker that runs as the
// user of the parent could otherwise use them on the parent. The keyring calls reach the keys of the session that the
// worker inherits from the parent, which a separate Identity does not change, and those of its user.
var processCalls = []uint32{
	unix.SYS_PTRACE,
	unix.SYS_PROCESS_VM_READV,
	unix.SYS_PROCESS_VM_WRITEV,
	unix.SYS_PIDFD_GETFD,
	unix.SYS_KEYCTL,
	unix.SYS_ADD_KEY,
	unix.SYS_REQUEST_KEY,
}

// workerFilter returns the seccomp filter of a jailed worker. With network, it also only lets it make Unix, IPv4 and
// IPv6 sockets. With filesystem, it denies metadataCalls. With either, it denies io_uring, whose operations seccomp
// cannot see, such as setting extended attributes by path.
func workerFilter(network, filesystem bool) ([]unix.SockFilter, error) {
	const (
		load             = unix.BPF_LD | unix.BPF_W | unix.BPF_ABS
		eq               = unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K
		ge               = unix.BPF_JMP | unix.BPF_JGE | unix.BPF_K
		set              = unix.BPF_JMP | unix.BPF_JSET | unix.BPF_K
		ret              = unix.BPF_RET | unix.BPF_K
		deny             = unix.SECCOMP_RET_ERRNO | uint32(unix.EPERM)
		arg0             = 16 // seccomp_data.args[0], its low word on amd64 and arm64.
		arg1             = 24
		arg1High         = 28
		enosys           = unix.SECCOMP_RET_ERRNO | uint32(unix.ENOSYS)
		nr               = 0 // seccomp_data.nr
		arch             = 4 // seccomp_data.arch
		x32              = 0x40000000
		ioprioWhoProcess = 1
	)
	var audit uint32
	switch runtime.GOARCH {
	case "amd64":
		audit = unix.AUDIT_ARCH_X86_64
	case "arm64":
		audit = unix.AUDIT_ARCH_AARCH64
	default:
		// The numbers of calls, and where the low word of an argument is, differ elsewhere.
		return nil, errArch
	}
	// Calls of another ABI have other numbers, which would get past the checks below.
	prog := []insn{
		{code: load, k: arch},
		{code: eq, k: audit, jt: "native"},
		{code: ret, k: unix.SECCOMP_RET_KILL_PROCESS},
		{label: "native"},
		{code: load, k: nr},
		{code: ge, k: x32, jt: "deny"},
	}
	for _, call := range processCalls {
		prog = append(prog, insn{code: eq, k: call, jt: "deny"})
	}
	// A child that the worker starts with CLONE_PARENT is one of the parent, which would not reap it. clone3() takes its
	// flags in memory, which seccomp cannot see: ENOSYS makes C libraries use clone() instead, and Go only uses it for
	// what it cannot do otherwise.
	prog = append(prog,
		insn{code: eq, k: unix.SYS_CLONE, jt: "clone"},
		insn{code: eq, k: unix.SYS_CLONE3, jt: "enosys"},
	)
	for _, call := range pidCalls {
		prog = append(prog, insn{code: eq, k: call, jt: "self"})
	}
	// setpriority(which, who, prio) and ioprio_set(which, who, ioprio) can also name a process group or a user, which
	// with 0 are those of the worker: the parent can be in them.
	prog = append(prog,
		insn{code: eq, k: unix.SYS_SETPRIORITY, jt: "setpriority"},
		insn{code: eq, k: unix.SYS_IOPRIO_SET, jt: "ioprio"},
		// The parent ends a worker and what it started by killing its process group, which these would leave.
		insn{code: eq, k: unix.SYS_SETSID, jt: "deny"},
		insn{code: eq, k: unix.SYS_SETPGID, jt: "deny"},
		insn{code: eq, k: unix.SYS_KILL, jt: "kill"},
	)
	if filesystem {
		for _, call := range metadataCalls {
			prog = append(prog, insn{code: eq, k: call, jt: "deny"})
		}
		prog = append(prog, insn{code: eq, k: unix.SYS_UTIMENSAT, jt: "futimens"})
	}
	if filesystem || network {
		prog = append(prog, insn{code: eq, k: unix.SYS_IO_URING_SETUP, jt: "deny"})
	}
	if network {
		prog = append(prog,
			insn{code: eq, k: unix.SYS_SOCKET, jt: "socket"},
			insn{code: eq, k: unix.SYS_SOCKETPAIR, jt: "socket"},
		)
	}
	// BPF only jumps forward, so where the checks end is last.
	prog = append(prog,
		insn{code: ret, k: unix.SECCOMP_RET_ALLOW},

		insn{label: "self"},
		insn{code: load, k: arg0},
		insn{code: eq, k: 0, jt: "allow", jf: "deny"},

		insn{label: "setpriority"},
		insn{code: load, k: arg0},
		insn{code: eq, k: unix.PRIO_PROCESS, jf: "deny"},
		insn{code: load, k: arg1},
		insn{code: eq, k: 0, jt: "allow", jf: "deny"},

		insn{label: "ioprio"},
		insn{code: load, k: arg0},
		insn{code: eq, k: ioprioWhoProcess, jf: "deny"},
		insn{code: load, k: arg1},
		insn{code: eq, k: 0, jt: "allow", jf: "deny"},

		// As what the worker starts cannot make a process group of its own, a signal to its group, such as coreutils
		// timeout sends when what it runs outlasts it, would reach the worker and all that it runs. The worker leads its
		// group, whose number is its pid, and ends it with SIGKILL when its parent is gone. -1 is every process that the
		// worker may signal, which can include the parent.
		insn{label: "kill"},
		insn{code: load, k: arg0},
		insn{code: eq, k: 0, jt: "deny"},
		insn{code: eq, k: ^uint32(0), jt: "deny"},
		insn{code: eq, k: uint32(-int32(os.Getpid())), jf: "allow"},
		insn{code: load, k: arg1},
		insn{code: eq, k: uint32(unix.SIGKILL), jt: "allow", jf: "deny"},

		insn{label: "clone"},
		insn{code: load, k: arg0}, // The flags, on amd64 and arm64.
		insn{code: set, k: unix.CLONE_PARENT, jt: "deny", jf: "allow"},
	)
	if filesystem {
		// utimensat(fd, NULL, times, flags) is futimens(fd, times), which only changes a file that the worker opened.
		prog = append(prog,
			insn{label: "futimens"},
			insn{code: load, k: arg1},
			insn{code: eq, k: 0, jf: "deny"},
			insn{code: load, k: arg1High},
			insn{code: eq, k: 0, jt: "allow", jf: "deny"},
		)
	}
	if network {
		prog = append(prog,
			insn{label: "socket"},
			insn{code: load, k: arg0}, // The socket family.
			insn{code: eq, k: unix.AF_UNIX, jt: "allow"},
			insn{code: eq, k: unix.AF_INET, jt: "allow"},
			insn{code: eq, k: unix.AF_INET6, jt: "allow", jf: "deny"},
		)
	}
	prog = append(prog,
		insn{label: "allow"},
		insn{code: ret, k: unix.SECCOMP_RET_ALLOW},
		insn{label: "deny"},
		insn{code: ret, k: deny},
		insn{label: "enosys"},
		insn{code: ret, k: enosys},
	)
	return assemble(prog)
}

// errArch is why jails cannot run on an architecture that workerFilter() does not know.
var errArch = fmt.Errorf("jails are not supported on Linux %s", runtime.GOARCH)
