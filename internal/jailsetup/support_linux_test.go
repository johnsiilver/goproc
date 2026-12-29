package jailsetup

import (
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"

	goerrors "github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/jail"
	"golang.org/x/sys/unix"
)

func TestSupportCheck(t *testing.T) {
	full := Support{
		Root:         true,
		Capabilities: Capabilities{SetIDs: true, Kill: true, SysAdmin: true, NetAdmin: true, SysPtrace: true, SetPCAP: true, NetBindService: true},
		Tools:        map[string]string{"slirp4netns": "/s", "nsenter": "/n", "nft": "/f", "ip": "/i"},
	}
	// nonRoot is a process of user 1000 with all the capabilities that jails use.
	nonRoot := func(s Support) Support {
		s.Root, s.EUID = false, 1000
		return s
	}
	id := jail.Identity{UID: 65534, GID: 65534}
	v4 := []jail.NetworkRule{{CIDR: netip.MustParsePrefix("10.0.0.0/8")}}
	v6 := []jail.NetworkRule{{CIDR: netip.MustParsePrefix("fd00::/8")}}
	deny := jail.Network{Egress: []jail.NetworkRule{}}
	noLandlock := errors.New("no landlock")

	for _, test := range []struct {
		name    string
		support func(Support) Support
		policy  jail.Linux
		want    []string // Parts of the error; none for success.
		// temporary is set if the error is not permanent: running the check again may succeed.
		temporary bool
	}{
		{name: "everything supported", policy: jail.Linux{Filesystem: []jail.PathRule{}, Identity: id, Network: jail.Network{Egress: v6}}},
		{
			name: "no Landlock",
			support: func(s Support) Support {
				s.Filesystem, s.FilesystemUnix = noLandlock, noLandlock
				return s
			},
			policy: jail.Linux{Filesystem: []jail.PathRule{}},
			want:   []string{"no landlock"},
		},
		{
			name: "Landlock too old for unix sockets only",
			support: func(s Support) Support {
				s.FilesystemUnix = noLandlock
				return s
			},
			policy: jail.Linux{Filesystem: []jail.PathRule{}},
		},
		{
			name: "no seccomp",
			support: func(s Support) Support {
				s.Seccomp = errors.New("no seccomp")
				return s
			},
			policy: jail.Linux{Identity: id},
			want:   []string{"no seccomp"},
		},
		{
			name: "identity without CAP_SETUID",
			support: func(s Support) Support {
				s.Capabilities.SetIDs = false
				return s
			},
			policy: jail.Linux{Identity: id},
			want:   []string{"CAP_SETUID"},
		},
		{
			name: "root without capabilities, as in a container",
			support: func(s Support) Support {
				s.Capabilities = Capabilities{}
				return s
			},
			policy: jail.Linux{Identity: id, Network: jail.Network{Egress: v4}},
			want:   []string{"CAP_SETUID", "CAP_KILL", "CAP_SYS_ADMIN", "CAP_NET_ADMIN", "CAP_SYS_PTRACE"},
		},
		{
			name: "root worker without CAP_SETPCAP",
			support: func(s Support) Support {
				s.Capabilities.SetPCAP = false
				return s
			},
			policy: jail.Linux{Filesystem: []jail.PathRule{}},
			want:   []string{"CAP_SETPCAP"},
		},
		{
			name: "identity of root without CAP_SETPCAP",
			support: func(s Support) Support {
				s = nonRoot(s)
				s.Capabilities.SetPCAP = false
				return s
			},
			policy: jail.Linux{Identity: jail.Identity{UID: 0, GID: 1}},
			want:   []string{"CAP_SETPCAP"},
		},
		{
			name: "worker of another user needs no CAP_SETPCAP",
			support: func(s Support) Support {
				s.Capabilities.SetPCAP = false
				return s
			},
			policy: jail.Linux{Identity: id},
		},
		{
			name: "egress without a TUN device",
			support: func(s Support) Support {
				s.Tun = func() error { return errors.New("no /dev/net/tun") }
				return s
			},
			policy: jail.Linux{Identity: id, Network: jail.Network{Egress: v4}},
			want:   []string{"no /dev/net/tun"},
		},
		{
			name: "no egress needs no TUN device",
			support: func(s Support) Support {
				s.Tun = func() error { return errors.New("no /dev/net/tun") }
				return s
			},
			policy: jail.Linux{Identity: id, Network: deny},
		},
		{
			name: "egress without CAP_SETPCAP, which slirp4netns needs to drop capabilities",
			support: func(s Support) Support {
				s.Capabilities.SetPCAP = false
				return s
			},
			policy: jail.Linux{Identity: id, Network: jail.Network{Egress: v4}},
			want:   []string{"CAP_SETPCAP"},
		},
		{
			name: "egress without CAP_NET_BIND_SERVICE, which slirp4netns keeps",
			support: func(s Support) Support {
				s.Capabilities.NetBindService = false
				return s
			},
			policy: jail.Linux{Identity: id, Network: jail.Network{Egress: v4}},
			want:   []string{"CAP_NET_BIND_SERVICE"},
		},
		{
			name: "egress without permission to mount, as under an AppArmor profile that denies it",
			support: func(s Support) Support {
				s.Mount = func(time.Duration) error { return errors.New("mount denied") }
				return s
			},
			policy: jail.Linux{Identity: id, Network: jail.Network{Egress: v4}},
			want:   []string{"mount denied"},
		},
		{
			name: "no egress needs no mounting",
			support: func(s Support) Support {
				s.Mount = func(time.Duration) error { return errors.New("mount denied") }
				return s
			},
			policy: jail.Linux{Identity: id, Network: deny},
		},
		{
			name: "egress without CAP_SYS_PTRACE",
			support: func(s Support) Support {
				s.Capabilities.SysPtrace = false
				return s
			},
			policy: jail.Linux{Identity: id, Network: jail.Network{Egress: v4}},
			want:   []string{"CAP_SYS_PTRACE"},
		},
		{
			name: "identity of another user without CAP_KILL",
			support: func(s Support) Support {
				s.Capabilities.Kill = false
				return s
			},
			policy: jail.Linux{Identity: id},
			want:   []string{"CAP_KILL"},
		},
		{
			name: "identity of the same user needs no CAP_KILL",
			support: func(s Support) Support {
				s = nonRoot(s)
				s.EUID, s.Capabilities.Kill = 65534, false
				return s
			},
			policy: jail.Linux{Identity: id},
		},
		{name: "non-root with capabilities can use an identity", support: nonRoot, policy: jail.Linux{Identity: id}},
		{
			name: "network without CAP_SYS_ADMIN",
			support: func(s Support) Support {
				s.Capabilities.SysAdmin = false
				return s
			},
			policy: jail.Linux{Identity: id, Network: deny},
			want:   []string{"CAP_SYS_ADMIN"},
		},
		{
			name: "network without CAP_NET_ADMIN, to bring up loopback",
			support: func(s Support) Support {
				s.Capabilities.NetAdmin = false
				return s
			},
			policy: jail.Linux{Identity: id, Network: deny},
			want:   []string{"CAP_NET_ADMIN"},
		},
		{
			name: "network of another user without CAP_SYS_PTRACE, to open its namespace",
			support: func(s Support) Support {
				s.Capabilities.SysPtrace = false
				return s
			},
			policy: jail.Linux{Identity: id, Network: deny},
			want:   []string{"CAP_SYS_PTRACE"},
		},
		{
			name: "network of this user and another group without CAP_SYS_PTRACE",
			support: func(s Support) Support {
				s = nonRoot(s)
				s.EUID, s.EGID, s.Capabilities.SysPtrace = 65534, 1000, false
				return s
			},
			policy: jail.Linux{Identity: id, Network: deny},
			want:   []string{"CAP_SYS_PTRACE"},
		},
		{
			name: "network of this user and group without CAP_SYS_PTRACE",
			support: func(s Support) Support {
				s = nonRoot(s)
				s.EUID, s.EGID, s.Capabilities.SysPtrace = 65534, 65534, false
				return s
			},
			policy: jail.Linux{Identity: id, Network: deny},
		},
		{
			name: "network of this user without CAP_SYS_PTRACE",
			support: func(s Support) Support {
				s = nonRoot(s)
				s.Capabilities.SysPtrace = false
				return s
			},
			policy: jail.Linux{Network: deny},
		},
		{name: "network as root without identity", policy: jail.Linux{Network: deny}, want: []string{"non-root identity"}},
		{name: "network without identity, non-root", support: nonRoot, policy: jail.Linux{Network: deny}},
		{name: "egress rules need root", support: nonRoot, policy: jail.Linux{Identity: id, Network: jail.Network{Egress: v4}}, want: []string{"running as root"}},
		{
			name: "no egress needs no tools",
			support: func(s Support) Support {
				s.Tools = nil
				return s
			},
			policy: jail.Linux{Identity: id, Network: deny},
		},
		{
			name: "missing egress tools, all reported",
			support: func(s Support) Support {
				s.Tools = map[string]string{"nft": "/f"}
				return s
			},
			policy: jail.Linux{Identity: id, Network: jail.Network{Egress: v4}},
			want:   []string{"slirp4netns, nsenter"},
		},
		{
			name: "ip only for IPv6",
			support: func(s Support) Support {
				delete(s.Tools, "ip")
				return s
			},
			policy: jail.Linux{Identity: id, Network: jail.Network{Egress: v4}},
		},
		{
			name: "ip for IPv6",
			support: func(s Support) Support {
				delete(s.Tools, "ip")
				return s
			},
			policy: jail.Linux{Identity: id, Network: jail.Network{Egress: v6}},
			want:   []string{"requires ip"},
		},
		{
			name:   "missing cgroup parent",
			policy: jail.Linux{Resources: jail.Resources{Parent: "/nonexistent/goproc", MemoryMaxBytes: 1 << 20}},
			want:   []string{"inspect cgroup parent"},
		},
		{
			name: "no clone3",
			support: func(s Support) Support {
				s.Clone3 = func(time.Duration) error { return errors.New("cgroups need clone3") }
				return s
			},
			policy: jail.Linux{Resources: jail.Resources{Parent: "/nonexistent/goproc", MemoryMaxBytes: 1 << 20}},
			want:   []string{"cgroups need clone3", "inspect cgroup parent"},
		},
		{
			name: "a probe timed out",
			support: func(s Support) Support {
				s.Mount = func(time.Duration) error { return fmt.Errorf("probe slirp4netns: %w", errProbeTimeout) }
				return s
			},
			policy:    jail.Linux{Identity: id, Network: jail.Network{Egress: v4}},
			want:      []string{"timed out"},
			temporary: true,
		},
		{
			name: "a probe could not start a process",
			support: func(s Support) Support {
				s.Mount = func(time.Duration) error { return fmt.Errorf("probe slirp4netns: %w", unix.EAGAIN) }
				return s
			},
			policy:    jail.Linux{Identity: id, Network: jail.Network{Egress: v4}},
			want:      []string{"resource temporarily unavailable"},
			temporary: true,
		},
		{
			name: "a probe found no space",
			support: func(s Support) Support {
				s.Mount = func(time.Duration) error { return fmt.Errorf("probe slirp4netns: %w", unix.ENOSPC) }
				return s
			},
			policy:    jail.Linux{Identity: id, Network: jail.Network{Egress: v4}},
			want:      []string{"no space left on device"},
			temporary: true,
		},
		{
			name: "identity that may not execute the program",
			support: func(s Support) Support {
				s.Exe = &ExeFile{Path: "/opt/app", Mode: 0o100750, UID: 0, GID: 0}
				return s
			},
			policy: jail.Linux{Identity: id},
			want:   []string{"may not execute /opt/app"},
		},
		{
			name: "identity that may execute the program by an ACL",
			support: func(s Support) Support {
				s.Exe = &ExeFile{Path: "/opt/app", Mode: 0o100750, UID: 0, GID: 0, ACL: true}
				return s
			},
			policy: jail.Linux{Identity: id},
		},
		{
			name: "identity that may execute the program as its group",
			support: func(s Support) Support {
				s.Exe = &ExeFile{Path: "/opt/app", Mode: 0o100750, UID: 0, GID: 65534}
				return s
			},
			policy: jail.Linux{Identity: id},
		},
		{
			name: "identity not mapped in the user namespace",
			support: func(s Support) Support {
				s.UIDs = []IDRange{{First: 0, Count: 1000}}
				s.GIDs = []IDRange{{First: 0, Count: 1}, {First: 65534, Count: 1}}
				return s
			},
			policy: jail.Linux{Identity: id},
			want:   []string{"UID 65534 is not mapped"},
		},
		{
			name: "identity where the user namespace denies setgroups",
			support: func(s Support) Support {
				s.SetGroupsDenied = true
				return s
			},
			policy: jail.Linux{Identity: id},
			want:   []string{"identity requires setgroups"},
		},
		{
			name: "every problem at once",
			support: func(s Support) Support {
				s = nonRoot(s)
				s.Capabilities, s.Tools = Capabilities{}, nil
				return s
			},
			policy: jail.Linux{Identity: id, Network: jail.Network{Egress: v4}},
			want:   []string{"CAP_SETUID", "CAP_SYS_ADMIN", "running as root", "slirp4netns, nsenter, nft"},
		},
	} {
		s := full
		s.Tools = maps.Clone(full.Tools)
		if test.support != nil {
			s = test.support(s)
		}
		err := s.Check(jail.Policy{Linux: test.policy})
		if len(test.want) == 0 {
			if err != nil {
				t.Errorf("TestSupportCheck(%s): got err == %v, want nil", test.name, err)
			}
			continue
		}
		if err == nil || errors.Is(err, goerrors.ErrPermanent) == test.temporary {
			t.Errorf("TestSupportCheck(%s): got err == %v, want an error that is permanent: %t", test.name, err, !test.temporary)
			continue
		}
		for _, part := range test.want {
			if !strings.Contains(err.Error(), part) {
				t.Errorf("TestSupportCheck(%s): got err == %v, want it to mention %q", test.name, err, part)
			}
		}
	}
}

func TestKernelAtLeast(t *testing.T) {
	for _, test := range []struct {
		release string
		want    bool
	}{
		{"5.14.0", true},
		{"5.13.19-100-generic", false},
		{"6.1.0-rc3", true},
		{"5.15+", true},
		{"4.19.0", false},
		{"weird", false},
	} {
		if got := kernelAtLeast(test.release, 5, 14); got != test.want {
			t.Errorf("kernelAtLeast(%q, 5, 14): got %t, want %t", test.release, got, test.want)
		}
	}
}

// TestProbesAreApart checks that a program that may not make a call that probing the host makes, as under a seccomp
// filter of systemd or of a container that ends a process for it, starts with this package linked in, and that the
// probe then reports what the call is needed for as unsupported, for each way such a filter may deny it. The program is
// built without cgo, as glibc creates threads with clone3, so that no program that uses it could start under a filter
// that denies clone3.
func TestProbesAreApart(t *testing.T) {
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skipf("go is needed to build the program: %v", err)
	}
	prog := filepath.Join(t.TempDir(), "probe")
	build := exec.Command(gobin, "build", "-o", prog, "./testdata/probe")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v: %s", err, out)
	}
	exe, timeout := probeExe, probeTimeout
	probeExe, probeTimeout = prog, 2*time.Second
	defer func() { probeExe, probeTimeout = exe, timeout }()

	landlock := func() error {
		_, fs, _, err := probeLandlock(0)
		if err != nil {
			return err
		}
		return fs
	}
	calls := []struct {
		name  string
		nr    uint32
		probe func() error
	}{
		{name: "landlock_create_ruleset", nr: unix.SYS_LANDLOCK_CREATE_RULESET, probe: landlock},
		{name: "openat2", nr: unix.SYS_OPENAT2, probe: landlock}, // Which Pin calls for filesystem policies.
		{name: "seccomp", nr: unix.SYS_SECCOMP, probe: func() error { return probeSeccomp(0) }},
		{name: "clone3", nr: unix.SYS_CLONE3, probe: func() error { return probeClone3(0) }},
		{name: "setns", nr: unix.SYS_SETNS, probe: func() error { return probeNetNamespace(0) }},
		{name: "unshare", nr: unix.SYS_UNSHARE, probe: func() error { return probeUnshare(0) }},
		// Which bringing up a worker's loopback interface calls, also where the probe cannot make a namespace.
		{name: "ioctl", nr: unix.SYS_IOCTL, probe: func() error { return probeNetNamespace(0) }},
		// What detecting the host and checking a policy call in this process.
		{name: "capget", nr: unix.SYS_CAPGET, probe: func() error { return probeHost(0) }},
		{name: "getxattr", nr: unix.SYS_GETXATTR, probe: func() error { return probeHost(0) }},
		{name: "faccessat2", nr: unix.SYS_FACCESSAT2, probe: func() error { return probeHost(0) }},
	}
	actions := []struct {
		name   string
		action uint32
		denied bool // If it is reported as denied, permanently, rather than as a lack of memory.
	}{
		{name: "process ended", action: unix.SECCOMP_RET_KILL_PROCESS, denied: true},
		{name: "thread ended", action: unix.SECCOMP_RET_KILL_THREAD, denied: true},
		{name: "trapped", action: unix.SECCOMP_RET_TRAP, denied: true},
		{name: "out of memory", action: unix.SECCOMP_RET_ERRNO | uint32(unix.ENOMEM)},
	}
	for _, call := range calls {
		for _, test := range actions {
			t.Run(call.name+"/"+test.name, func(t *testing.T) {
				r := underFilter(t, call.nr, test.action, func() ([]byte, error, error) {
					out, err := exec.Command(prog).CombinedOutput()
					return out, err, call.probe()
				})
				if test.action == unix.SECCOMP_RET_KILL_PROCESS && (r.err != nil || strings.TrimSpace(string(r.out)) != "started true") {
					t.Fatalf("a program that may not call %s: got err == %v, output %q, want it to start", call.name, r.err, r.out)
				}
				err := permanent(r.probe)
				switch {
				case r.probe == nil:
					t.Fatalf("probe: got err == nil, want %s reported", call.name)
				case test.denied && (!strings.Contains(r.probe.Error(), "seccomp") || !strings.Contains(r.probe.Error(), call.name) ||
					!errors.Is(err, goerrors.ErrPermanent)):
					t.Errorf("probe: got err == %v, want a permanent error that names seccomp and %s", err, call.name)
				case !test.denied && (!Exhausted(err) || errors.Is(err, goerrors.ErrPermanent)):
					t.Errorf("probe: got err == %v, want a lack of memory, not permanent", err)
				}
			})
		}
	}
	for _, call := range calls {
		if err := call.probe(); err != nil {
			t.Errorf("probe of %s: got err == %v, want nil", call.name, err)
		}
	}
}

type filteredResult struct {
	out        []byte
	err, probe error
}

// underFilter runs f on a thread where call nr gets action, which processes started from it inherit.
func underFilter(t *testing.T, nr, action uint32, f func() ([]byte, error, error)) filteredResult {
	t.Helper()
	return underFilterOf(t, []insn{
		{code: filterLoad, k: 0}, // seccomp_data.nr
		{code: filterEq, k: nr, jt: "deny"},
		{code: filterRet, k: unix.SECCOMP_RET_ALLOW},
		{label: "deny"},
		{code: filterRet, k: action},
	}, f)
}

const (
	filterLoad = unix.BPF_LD | unix.BPF_W | unix.BPF_ABS
	filterEq   = unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K
	filterSet  = unix.BPF_JMP | unix.BPF_JSET | unix.BPF_K
	filterRet  = unix.BPF_RET | unix.BPF_K
)

// underFilterOf runs f on a thread with the seccomp filter insns, which processes started from it inherit.
func underFilterOf(t *testing.T, insns []insn, f func() ([]byte, error, error)) filteredResult {
	t.Helper()
	prog, err := assemble(insns)
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan filteredResult, 1)
	go func() {
		// The filter ends with the goroutine's thread, as it stays locked.
		runtime.LockOSThread()
		if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
			results <- filteredResult{err: err}
			return
		}
		p := unix.SockFprog{Len: uint16(len(prog)), Filter: &prog[0]}
		if _, _, errno := unix.Syscall(unix.SYS_SECCOMP, unix.SECCOMP_SET_MODE_FILTER, 0, uintptr(unsafe.Pointer(&p))); errno != 0 {
			results <- filteredResult{err: errno}
			return
		}
		out, err, probe := f()
		results <- filteredResult{out: out, err: err, probe: probe}
	}()
	r := <-results
	if r.out == nil && r.err != nil && r.probe == nil {
		t.Fatalf("seccomp filter: %v", r.err)
	}
	return r
}

// TestProbeEnds checks how a probe reports a process that does not report, such as one ended by another signal than of
// seccomp, which is temporary, that it does not wait for other processes that hold its output, and that it leaves none
// of the processes that the program started, as its inits may, behind.
func TestProbeEnds(t *testing.T) {
	exe, timeout := probeExe, probeTimeout
	probeTimeout = 2 * time.Second
	defer func() { probeExe, probeTimeout = exe, timeout }()

	for _, test := range []struct {
		name   string
		script string
		want   error // nil if it is to succeed.
	}{
		{name: "supported, with output held", script: "sleep 30 &\necho $! >\"$PIDFILE\"\necho started >&3\necho 0 >&3\n"},
		{name: "supported, after other output", script: "printf loading\necho started >&3\necho other >&3\necho 0 >&3\n"},
		{name: "ended", script: "echo started >&3\nkill -KILL $$\n", want: errProbeEnded},
		{name: "exited", script: "echo started >&3\n", want: errProbeEnded},
		{name: "slow to start", script: "sleep 30 &\necho $! >\"$PIDFILE\"\nwait\n", want: errProbeTimeout},
	} {
		t.Run(test.name, func(t *testing.T) {
			probeExe = filepath.Join(t.TempDir(), "probe")
			pidFile := probeExe + ".pid"
			t.Setenv("PIDFILE", pidFile)
			if err := os.WriteFile(probeExe, []byte("#!/bin/sh\n"+test.script), 0o755); err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			err := probeClone3(2 * time.Second) // As WithStartTimeout gives it.
			if took := time.Since(start); took > 5*time.Second {
				t.Errorf("probeClone3() took %v", took)
			}
			if test.want == nil && err != nil || test.want != nil && (!errors.Is(err, test.want) || errors.Is(permanent(err), goerrors.ErrPermanent)) {
				t.Errorf("probeClone3(): got err == %v, want %v, not permanent", err, test.want)
			}
			b, err := os.ReadFile(pidFile)
			if err != nil {
				return // It started nothing.
			}
			pid := strings.TrimSpace(string(b))
			for start := time.Now(); ; time.Sleep(10 * time.Millisecond) {
				stat, err := os.ReadFile("/proc/" + pid + "/stat")
				if err != nil || strings.Contains(string(stat), ") Z ") {
					break // Gone, or ended and not reaped yet.
				}
				if time.Since(start) > 2*time.Second {
					t.Fatalf("process %s that the program started is left after the probe", pid)
				}
			}
		})
	}
}

// TestCheckClone3 checks that the probe of clone3 succeeds where it is available, without starting a process.
func TestCheckClone3(t *testing.T) {
	if err := checkClone3(); err != nil {
		t.Skipf("clone3 with CLONE_INTO_CGROUP is not available: %v", err)
	}
	if err := checkClone3(); err != nil {
		t.Errorf("checkClone3(): got err == %v, want nil", err)
	}
}

// TestCheckProbesEgressLast checks that New() sets up a network as for a worker with egress rules, to find what else
// keeps it from working, only when nothing that is checked otherwise is missing, and for IPv6 if a rule is.
func TestCheckProbesEgressLast(t *testing.T) {
	v4 := jail.NetworkRule{CIDR: netip.MustParsePrefix("10.0.0.0/8")}
	v6 := jail.NetworkRule{CIDR: netip.MustParsePrefix("fd00::/8")}
	id := jail.Identity{UID: 65534, GID: 65534}
	for _, test := range []struct {
		name       string
		rules      []jail.NetworkRule
		noNFT      bool
		noSysAdmin bool
		wantProbe  string // The probe expected, "" for none.
	}{
		{name: "IPv4", rules: []jail.NetworkRule{v4}, wantProbe: "v4"},
		{name: "IPv6", rules: []jail.NetworkRule{v4, v6}, wantProbe: "v6"},
		{name: "a missing tool is reported instead", rules: []jail.NetworkRule{v4}, noNFT: true},
		{name: "a missing capability is reported instead", rules: []jail.NetworkRule{v4}, noSysAdmin: true},
	} {
		probed := ""
		s := Support{
			Root:         true,
			Capabilities: Capabilities{SetIDs: true, Kill: true, SysAdmin: true, NetAdmin: true, SysPtrace: true, SetPCAP: true, NetBindService: true},
			Tools:        map[string]string{"slirp4netns": "/s", "nsenter": "/n", "nft": "/f", "ip": "/i"},
			Egress: func(ipv6 bool) error {
				probed = map[bool]string{false: "v4", true: "v6"}[ipv6]
				return errors.New("slirp4netns: unrecognized option")
			},
		}
		if test.noNFT {
			delete(s.Tools, "nft")
		}
		s.Capabilities.SysAdmin = !test.noSysAdmin
		err := s.Check(jail.Policy{Linux: jail.Linux{Identity: id, Network: jail.Network{Egress: test.rules}}})
		if probed != test.wantProbe {
			t.Errorf("TestCheckProbesEgressLast(%s): probed %q, want %q", test.name, probed, test.wantProbe)
		}
		if test.wantProbe != "" && (err == nil || !strings.Contains(err.Error(), "unrecognized option")) {
			t.Errorf("TestCheckProbesEgressLast(%s): got err == %v, want the failure of the probe", test.name, err)
		}
	}
}

// TestCheckTun checks that a TUN device that slirp4netns cannot open is reported, not only a missing one.
func TestCheckTun(t *testing.T) {
	regular := filepath.Join(t.TempDir(), "tun")
	if err := os.WriteFile(regular, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		path string
		want string
	}{
		{path: filepath.Join(t.TempDir(), "missing"), want: "require"},
		{path: regular, want: "character device"},
		{path: "/dev/null", want: ""}, // A character device that opens.
	} {
		err := checkTun(test.path)
		if (test.want == "") != (err == nil) || err != nil && !strings.Contains(err.Error(), test.want) {
			t.Errorf("checkTun(%s): got err == %v, want one containing %q", test.path, err, test.want)
		}
	}
}

// TestCommonCgroup checks the cgroup whose cgroup.procs a process must be able to write to, to start a process in
// another: a cgroup parent that a user can write to is not enough when that is under another user's cgroup.
func TestCommonCgroup(t *testing.T) {
	for _, test := range []struct{ a, b, want string }{
		{
			"/sys/fs/cgroup/user.slice/user-1000.slice/session-3.scope",
			"/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/app",
			"/sys/fs/cgroup/user.slice/user-1000.slice",
		},
		{"/sys/fs/cgroup/a/b", "/sys/fs/cgroup/a/bc", "/sys/fs/cgroup/a"},
		{"/sys/fs/cgroup/a", "/sys/fs/cgroup/a/b", "/sys/fs/cgroup/a"},
		{"/sys/fs/cgroup", "/sys/fs/cgroup/x", "/sys/fs/cgroup"},
	} {
		if got := commonCgroup(test.a, test.b); got != test.want {
			t.Errorf("commonCgroup(%s, %s) = %s, want %s", test.a, test.b, got, test.want)
		}
	}
}

// TestProbesRetryFailures checks that a probe that failed, such as for want of descriptors, is tried again by the next
// New(), and one that succeeded is not.
func TestProbesRetryFailures(t *testing.T) {
	calls, fail := 0, true
	probe := retryFailures(func() error {
		calls++
		if fail {
			return errors.New("failed")
		}
		return nil
	})
	probe()
	fail = false
	if err := probe(); err != nil {
		t.Errorf("probe() after it failed once: got err == %v, want nil", err)
	}
	probe()
	if calls != 2 {
		t.Errorf("probe ran %d times, want 2", calls)
	}
}

// TestCgroupAncestor checks which cgroup.procs a process must be able to write to, to start a process under a cgroup
// parent, also when the cgroup mount shows only a subtree, as a bind mount does, or more than the cgroup namespace of the
// process, where the kernel starts processes only inside the namespace.
func TestCgroupAncestor(t *testing.T) {
	// nsRoot finds the root of the namespace at /sys/fs/cgroup/tenant, 1 below the mount, as for an inherited mount.
	nsRoot := func(depth int, own string) string {
		if depth == 1 && own == "/main" {
			return "/sys/fs/cgroup/tenant"
		}
		return ""
	}
	for _, test := range []struct {
		name                  string
		mountPoint, mountRoot string
		own, parent           string
		want                  string // Empty if it cannot be checked through the mount.
		wantErr               bool
		noDelegate            bool // The hierarchy is not mounted with nsdelegate.
	}{
		{
			name:       "whole hierarchy",
			mountPoint: "/sys/fs/cgroup", mountRoot: "/",
			own: "/user.slice/u/session-3.scope", parent: "/sys/fs/cgroup/user.slice/u/user@1000.service/app",
			want: "/sys/fs/cgroup/user.slice/u/cgroup.procs",
		},
		{name: "own cgroup is the root", mountPoint: "/sys/fs/cgroup", mountRoot: "/", own: "/", parent: "/sys/fs/cgroup/x", want: "/sys/fs/cgroup/cgroup.procs"},
		{name: "bind mount of a subtree", mountPoint: "/delegated", mountRoot: "/svc", own: "/svc/main", parent: "/delegated/workers", want: "/delegated/cgroup.procs"},
		{name: "own cgroup outside a bind mount", mountPoint: "/delegated", mountRoot: "/svc", own: "/other", parent: "/delegated/workers"},
		{
			name:       "inherited mount, parent inside the namespace",
			mountPoint: "/sys/fs/cgroup", mountRoot: "/..", own: "/main", parent: "/sys/fs/cgroup/tenant/workers",
			want: "/sys/fs/cgroup/tenant/cgroup.procs",
		},
		{
			name:       "inherited mount, parent outside the namespace",
			mountPoint: "/sys/fs/cgroup", mountRoot: "/..", own: "/main", parent: "/sys/fs/cgroup/other/workers",
			wantErr: true,
		},
		{name: "inherited mount, process moved out of the namespace", mountPoint: "/sys/fs/cgroup", mountRoot: "/..", own: "/../main", parent: "/sys/fs/cgroup/tenant/workers", wantErr: true},
		{name: "inherited mount, process moved out of the namespace, without nsdelegate", mountPoint: "/sys/fs/cgroup", mountRoot: "/..", own: "/../main", parent: "/sys/fs/cgroup/tenant/workers", noDelegate: true},
		{
			name:       "process moved out of the namespace of its own mount",
			mountPoint: "/sys/fs/cgroup", mountRoot: "/", own: "/../main", parent: "/sys/fs/cgroup/workers",
			wantErr: true,
		},
		{
			name:       "process moved out of the namespace of its own mount, without nsdelegate",
			mountPoint: "/sys/fs/cgroup", mountRoot: "/", own: "/../main", parent: "/sys/fs/cgroup/workers", noDelegate: true,
		},
		{name: "inherited mount, namespace not found", mountPoint: "/sys/fs/cgroup", mountRoot: "/../..", own: "/main", parent: "/sys/fs/cgroup/x/y"},
		{name: "mount of another branch outside the namespace", mountPoint: "/host", mountRoot: "/../other", own: "/", parent: "/host/goproc", wantErr: true},
		{
			name:       "inherited mount, parent outside the namespace, without nsdelegate",
			mountPoint: "/sys/fs/cgroup", mountRoot: "/..", own: "/main", parent: "/sys/fs/cgroup/other/workers", noDelegate: true,
			want: "/sys/fs/cgroup/cgroup.procs",
		},
		{
			name:       "mount of another branch outside the namespace, without nsdelegate",
			mountPoint: "/host", mountRoot: "/../other", own: "/", parent: "/host/goproc", noDelegate: true,
		},
	} {
		got, err := cgroupAncestor(test.mountPoint, test.mountRoot, test.own, test.parent, !test.noDelegate, nsRoot)
		if got != test.want || (err != nil) != test.wantErr {
			t.Errorf("cgroupAncestor(%s): got (%q, %v), want (%q, error %t)", test.name, got, err, test.want, test.wantErr)
		}
	}
}

// TestDetectSetGroupsDenied checks that detection finds that a user namespace, such as one of an unprivileged user,
// denies setgroups, which workers of an Identity need. It runs this test again in such a namespace.
func TestDetectSetGroupsDenied(t *testing.T) {
	if os.Getenv("GOPROC_TEST_IN_USERNS") != "" {
		if s, _ := detect(nil, 0); !s.SetGroupsDenied {
			t.Errorf("detect() in a user namespace that denies setgroups: got SetGroupsDenied == false, want true")
		}
		return
	}
	unshare, err := exec.LookPath("unshare")
	if err != nil {
		t.Skipf("needs unshare: %v", err)
	}
	cmd := exec.Command(unshare, "-Ur", os.Args[0], "-test.run=^TestDetectSetGroupsDenied$", "-test.v")
	cmd.Env = append(os.Environ(), "GOPROC_TEST_IN_USERNS=1")
	out, err := cmd.CombinedOutput()
	if err != nil && strings.Contains(string(out), "unshare failed") {
		t.Skipf("user namespaces are not available: %s", out)
	}
	if err != nil || !strings.Contains(string(out), "--- PASS: TestDetectSetGroupsDenied") {
		t.Errorf("in a user namespace: got err == %v: %s", err, out)
	}
	if s, _ := detect(nil, 0); s.SetGroupsDenied {
		t.Errorf("detect(): got SetGroupsDenied == true, want false outside a user namespace that denies it")
	}
}

// TestCheckGivesProbesStartTimeout checks that a probe that runs the program again is given the start timeout of the
// Runtime, as a worker is, rather than a fixed one: the inits of a program may take longer.
func TestCheckGivesProbesStartTimeout(t *testing.T) {
	var got time.Duration
	s := Support{StartTimeout: 7 * time.Minute, Clone3: func(d time.Duration) error { got = d; return nil }}
	s.Check(jail.Policy{Linux: jail.Linux{Resources: jail.Resources{Parent: "/nonexistent/goproc", MemoryMaxBytes: 1 << 20}}})
	if got != 7*time.Minute {
		t.Errorf("Check(): the probe of clone3 got start timeout %v, want %v", got, 7*time.Minute)
	}
	got = 0
	s = Support{StartTimeout: 7 * time.Minute, Root: true, Capabilities: Capabilities{SysAdmin: true},
		Mount: func(d time.Duration) error { got = d; return nil }}
	s.Check(jail.Policy{Linux: jail.Linux{Network: jail.Network{Egress: []jail.NetworkRule{
		{CIDR: netip.MustParsePrefix("192.0.2.0/24"), Protocol: jail.TCP, Port: 80}}}}})
	if got != 7*time.Minute {
		t.Errorf("Check(): the probe of mounting for slirp4netns got start timeout %v, want %v", got, 7*time.Minute)
	}
}

// TestCheckCgroupParentType checks that a cgroup parent that is not a domain, such as one in a threaded subtree, is
// rejected: the cgroups made under it cannot hold a process. It needs root and a delegated cgroup.
func TestCheckCgroupParentType(t *testing.T) {
	base := os.Getenv("WORKER_JAIL_TEST_CGROUP")
	if os.Geteuid() != 0 || os.Getenv("WORKER_JAIL_TEST_PRIVILEGED") == "" || base == "" {
		t.Skip("needs root, WORKER_JAIL_TEST_PRIVILEGED and WORKER_JAIL_TEST_CGROUP")
	}
	domain := filepath.Join(base, "typecheck")
	threaded := filepath.Join(domain, "threaded")
	for _, dir := range []string{domain, threaded} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		os.Remove(threaded)
		os.Remove(domain)
	})
	if err := os.WriteFile(filepath.Join(domain, "cgroup.subtree_control"), []byte("+cpu"), 0); err != nil {
		t.Fatal(err)
	}
	if err := checkCgroupParent(jail.Resources{Parent: domain, CPUQuota: time.Millisecond}); err != nil && strings.Contains(err.Error(), "cgroup.type") {
		t.Errorf("checkCgroupParent() of a domain: got err == %v, want no complaint about its type", err)
	}
	if err := os.WriteFile(filepath.Join(threaded, "cgroup.type"), []byte("threaded"), 0); err != nil {
		t.Fatal(err)
	}
	for _, parent := range []string{domain, threaded} { // "domain threaded" and "threaded".
		if err := checkCgroupParent(jail.Resources{Parent: parent, CPUQuota: time.Millisecond}); err == nil || !strings.Contains(err.Error(), "cgroup.type") {
			t.Errorf("checkCgroupParent(%s): got err == %v, want its cgroup.type reported", parent, err)
		}
	}
}

// TestProbeOutlivesEndingThreads checks that a probe is not ended when a thread of this process ends, as one does when
// a goroutine ends locked to it: the kernel sends Pdeathsig when the thread that started the process ends.
func TestProbeOutlivesEndingThreads(t *testing.T) {
	stop := make(chan struct{})
	var ending sync.WaitGroup
	for range 4 {
		ending.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				done := make(chan struct{})
				go func() {
					runtime.LockOSThread() // Not unlocked: the thread ends with the goroutine.
					close(done)
				}()
				<-done
			}
		})
	}
	defer func() {
		close(stop)
		ending.Wait()
	}()
	for i := range 20 {
		if err := probeSeccomp(0); err != nil {
			t.Fatalf("probe %d while threads end: got err == %v, want nil", i, err)
		}
	}
}

// TestCheckNetworkWhereCallEndsProcess checks that a policy is reported as unsupported where a seccomp filter ends a
// process that makes a call that the parent makes for it, rather than accepted or ending the program: setns for every
// worker of a network policy, unshare for probing egress rules only, setsid for every jailed worker. It runs a copy of
// this test under such a filter, which needs root.
func TestCheckNetworkWhereCallEndsProcess(t *testing.T) {
	if egress := os.Getenv("GOPROC_TEST_CHECK_NETWORK"); egress != "" {
		p := jail.Policy{Linux: jail.Linux{Identity: jail.Identity{UID: 65534, GID: 65534}, Network: jail.Network{Egress: []jail.NetworkRule{}}}}
		switch egress {
		case "egress":
			p.Linux.Network.Egress = []jail.NetworkRule{{CIDR: netip.MustParsePrefix("192.0.2.0/24"), Protocol: jail.TCP, Port: 80}}
		case "filesystem": // Neither a network nor an Identity.
			p = jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{}}}
		}
		fmt.Printf("check: %v\n", Check(p, 0))
		return
	}
	if os.Geteuid() != 0 || os.Getenv("WORKER_JAIL_TEST_PRIVILEGED") == "" {
		t.Skip("needs root and WORKER_JAIL_TEST_PRIVILEGED")
	}
	for _, test := range []struct {
		call   string
		nr     uint32
		egress string
		denied bool
		// notNamed is what the error must not say: other calls are not denied.
		notNamed string
	}{
		{call: "setns", nr: unix.SYS_SETNS, egress: "loopback", denied: true},
		{call: "setns", nr: unix.SYS_SETNS, egress: "egress", denied: true, notNamed: "jails need unshare"},
		{call: "unshare", nr: unix.SYS_UNSHARE, egress: "loopback"}, // A worker does not need it.
		{call: "unshare", nr: unix.SYS_UNSHARE, egress: "egress", denied: true},
		// Which a process that this one starts makes before exec, as slirp4netns for egress rules, or a worker with an
		// Identity: before Linux 5.16, one that a seccomp filter ends then ends this one too, as they share memory.
		{call: "mount", nr: unix.SYS_MOUNT, egress: "egress", denied: true},
		{call: "setgroups", nr: unix.SYS_SETGROUPS, egress: "loopback", denied: true},
		{call: "setsid", nr: unix.SYS_SETSID, egress: "filesystem", denied: true},
	} {
		t.Run(test.call+"/"+test.egress, func(t *testing.T) {
			if test.egress == "egress" && Detected(0).Tools["slirp4netns"] == "" {
				t.Skip("needs slirp4netns")
			}
			r := underFilter(t, test.nr, unix.SECCOMP_RET_KILL_PROCESS, func() ([]byte, error, error) {
				cmd := exec.Command(os.Args[0], "-test.run=^TestCheckNetworkWhereCallEndsProcess$")
				cmd.Env = append(os.Environ(), "GOPROC_TEST_CHECK_NETWORK="+test.egress)
				out, err := cmd.CombinedOutput()
				return out, err, nil
			})
			out := string(r.out)
			switch {
			case r.err != nil:
				t.Fatalf("check under a filter that ends %s: %v: %s", test.call, r.err, r.out)
			case !strings.Contains(out, "check: "):
				t.Fatalf("check under a filter that ends %s: got %s, want a check", test.call, out)
			case test.denied && (strings.Contains(out, "check: <nil>") || !strings.Contains(out, test.call)):
				t.Fatalf("check under a filter that ends %s: got %s, want an error that names it", test.call, out)
			case !test.denied && !strings.Contains(out, "check: <nil>"):
				t.Fatalf("check under a filter that ends %s: got %s, want no error", test.call, out)
			case test.notNamed != "" && strings.Contains(out, test.notNamed):
				t.Fatalf("check under a filter that ends %s: got %s, want no error that says %q", test.call, out, test.notNamed)
			}
		})
	}
}

// TestCheckNetworkKeepsCapabilities checks that a network policy is accepted for a process that is not root but has
// CAP_SYS_ADMIN and CAP_NET_ADMIN, not ambient and not in its bounding set, as a daemon that gives up root does: the
// process that probes the network namespace calls cannot have them.
func TestCheckNetworkKeepsCapabilities(t *testing.T) {
	if os.Geteuid() != 0 || os.Getenv("WORKER_JAIL_TEST_PRIVILEGED") == "" {
		t.Skip("needs root and WORKER_JAIL_TEST_PRIVILEGED")
	}
	prog := buildProbe(t)
	for _, test := range []struct{ env, want string }{
		{env: "GOPROC_TEST_DROP_ROOT", want: "check: <nil> <nil>"},
		// Root, whose processes do not get CAP_NET_ADMIN, as the one of the probe would not.
		{env: "GOPROC_TEST_DROP_NET_ADMIN_BOUNDING", want: "check: errno 0 <nil>"},
	} {
		cmd := exec.Command(prog)
		cmd.Env = append(os.Environ(), test.env+"=1")
		out, err := cmd.CombinedOutput()
		if err != nil || strings.TrimSpace(string(out)) != test.want {
			t.Errorf("%s: check of a network policy with its capabilities: got err == %v, output %q, want %q",
				test.env, err, out, test.want)
		}
	}
}

// buildProbe builds testdata/probe without cgo, which it needs to change the IDs of its threads, into a directory that
// any user may search, and returns its path.
func buildProbe(t *testing.T) string {
	t.Helper()
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skipf("go is needed to build the program: %v", err)
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	prog := filepath.Join(dir, "probe")
	build := exec.Command(gobin, "build", "-o", prog, "./testdata/probe")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v: %s", err, out)
	}
	return prog
}

// TestCheckIdentityWhereSetgroupsEndsProcess checks that an Identity policy is reported as unsupported for a process
// that is not root, but has CAP_SETUID and CAP_SETGID, where a seccomp filter ends a process for setgroups: its
// workers clear their groups with it all the same.
func TestCheckIdentityWhereSetgroupsEndsProcess(t *testing.T) {
	if os.Geteuid() != 0 || os.Getenv("WORKER_JAIL_TEST_PRIVILEGED") == "" {
		t.Skip("needs root and WORKER_JAIL_TEST_PRIVILEGED")
	}
	prog := buildProbe(t)
	r := underFilter(t, unix.SYS_SETGROUPS, unix.SECCOMP_RET_KILL_PROCESS, func() ([]byte, error, error) {
		cmd := exec.Command(prog)
		cmd.Env = append(os.Environ(), "GOPROC_TEST_DROP_ROOT_IDS=1")
		out, err := cmd.CombinedOutput()
		return out, err, nil
	})
	out := string(r.out)
	if r.err != nil || !strings.HasPrefix(out, "check: <nil> ") || !strings.Contains(out, "setgroups") {
		t.Errorf("check of an Identity under a filter that ends setgroups: got err == %v, output %q, want an error "+
			"that names setgroups", r.err, out)
	}
}

// TestStartProbeInUserNamespace checks that the probe of how workers start passes for root in a user namespace that
// allows setgroups but does not map a supplementary group of the process, as a worker clears them: it is not given
// those, which the namespace shows as the overflow group, also unmapped.
func TestStartProbeInUserNamespace(t *testing.T) {
	switch os.Getenv("GOPROC_TEST_START_PROBE") {
	case "userns":
		if err := checkStart(&IDs{}); err != nil {
			t.Errorf("checkStart(0:0) with an unmapped supplementary group: got err == %v, want nil", err)
		}
		return
	case "groups":
		cmd := exec.Command(os.Args[0], "-test.run=^TestStartProbeInUserNamespace$", "-test.v")
		cmd.Env = append(os.Environ(), "GOPROC_TEST_START_PROBE=userns")
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Cloneflags:                 unix.CLONE_NEWUSER,
			UidMappings:                []syscall.SysProcIDMap{{ContainerID: 0, HostID: 0, Size: 1}},
			GidMappings:                []syscall.SysProcIDMap{{ContainerID: 0, HostID: 0, Size: 1}},
			GidMappingsEnableSetgroups: true,
		}
		if err := cmd.Run(); err != nil {
			t.Errorf("in a user namespace: %v", err)
		}
		return
	}
	if os.Geteuid() != 0 || os.Getenv("WORKER_JAIL_TEST_PRIVILEGED") == "" {
		t.Skip("needs root and WORKER_JAIL_TEST_PRIVILEGED")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestStartProbeInUserNamespace$", "-test.v")
	cmd.Env = append(os.Environ(), "GOPROC_TEST_START_PROBE=groups")
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Groups: []uint32{0, 4321}}}
	out, err := cmd.CombinedOutput()
	if err != nil || strings.Count(string(out), "--- PASS: TestStartProbeInUserNamespace") != 2 {
		t.Errorf("with a supplementary group that a user namespace does not map: got err == %v: %s", err, out)
	}
}

// TestNetNamespaceProbeStartsProcessInOne checks that the probe of the network namespace calls starts a process in a
// network namespace of its own, as a worker of a network policy is started, which a filter that ends a process for
// clone(CLONE_NEWNET) but not for other clones would otherwise end this process for, after the probe passed.
func TestNetNamespaceProbeStartsProcessInOne(t *testing.T) {
	timeout := probeTimeout
	probeTimeout = 2 * time.Second
	defer func() { probeTimeout = timeout }()
	r := underFilterOf(t, []insn{
		{code: filterLoad, k: 0}, // seccomp_data.nr
		{code: filterEq, k: unix.SYS_CLONE, jf: "allow"},
		{code: filterLoad, k: 16}, // The low half of seccomp_data.args[0], the flags.
		{code: filterSet, k: unix.CLONE_NEWNET, jt: "deny"},
		{label: "allow"},
		{code: filterRet, k: unix.SECCOMP_RET_ALLOW},
		{label: "deny"},
		{code: filterRet, k: unix.SECCOMP_RET_KILL_PROCESS},
	}, func() ([]byte, error, error) { return nil, nil, probeNetNamespace(0) })
	if r.probe == nil || !errors.Is(permanent(r.probe), goerrors.ErrPermanent) {
		t.Fatalf("probe under a filter that ends clone(CLONE_NEWNET): got err == %v, want a permanent error", r.probe)
	}
}

// TestNetNamespaceCallsDeniedHere checks that the network namespace calls that this process makes for a worker are
// reported where a seccomp filter denies them with EPERM, as systemd's RestrictNamespaces= does, which the probe's
// process cannot tell from a lack of capabilities. It needs root.
func TestNetNamespaceCallsDeniedHere(t *testing.T) {
	if name := os.Getenv("GOPROC_TEST_DENY"); name != "" {
		filterProcess(t, deniedNetNamespaceCalls[name])
		if err := checkNetNamespaceHere(); !errors.Is(err, unix.EPERM) {
			t.Errorf("checkNetNamespaceHere() where %s is denied: got err == %v, want EPERM", name, err)
		}
		return
	}
	if os.Geteuid() != 0 || os.Getenv("WORKER_JAIL_TEST_PRIVILEGED") == "" {
		t.Skip("needs root and WORKER_JAIL_TEST_PRIVILEGED")
	}
	if err := checkNetNamespaceHere(); err != nil {
		t.Fatalf("checkNetNamespaceHere(): got err == %v, want nil", err)
	}
	for name := range deniedNetNamespaceCalls {
		t.Run(name, func(t *testing.T) {
			// In a process of its own, as the filter is for every thread, as one of the host is, and for good.
			cmd := exec.Command(os.Args[0], "-test.run=^TestNetNamespaceCallsDeniedHere$", "-test.v")
			cmd.Env = append(os.Environ(), "GOPROC_TEST_DENY="+name)
			if out, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(out), "--- PASS") {
				t.Errorf("where %s is denied: got err == %v: %s", name, err, out)
			}
		})
	}
}

// TestStartErrorDescriptors checks that starting a process failing with EBADF, as Go's fork does where descriptors
// are near RLIMIT_NOFILE, is temporary, also once a probe's process reported it, and EBADF elsewhere is not.
func TestStartErrorDescriptors(t *testing.T) {
	err := fmt.Errorf("probe of capget: fork/exec /proc/self/exe: %w", unix.EBADF)
	if temporary(err) {
		t.Errorf("temporary(%v): got true, want false where it is not from starting a process", err)
	}
	if got := startError(err); !temporary(got) {
		t.Errorf("temporary(startError(%v)): got false, want true", err)
	}
	if got := encodeError(startError(err)).decode(); !temporary(got) || got.Error() != startError(err).Error() {
		t.Errorf("startError(%v) reported by a probe: got %v, temporary %t, want it, temporary", err, got, temporary(got))
	}
	if got := startError(unix.ENOENT); got != unix.ENOENT {
		t.Errorf("startError(ENOENT): got %v, want it unchanged", got)
	}
}

// TestMayHaveACL checks that an executable whose ACL cannot be read is taken as one that may have one, which may let
// the user of an Identity execute it, rather than one that has none, and that one without is found to have none.
func TestMayHaveACL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "exe")
	if err := os.WriteFile(path, nil, 0o700); err != nil {
		t.Fatal(err)
	}
	if mayHaveACL(path) {
		t.Errorf("mayHaveACL() of a file without an ACL: got true, want false")
	}
	r := underFilter(t, unix.SYS_GETXATTR, unix.SECCOMP_RET_ERRNO|uint32(unix.EPERM), func() ([]byte, error, error) {
		if !mayHaveACL(path) {
			return nil, nil, errors.New("got false")
		}
		return nil, nil, nil
	})
	if r.probe != nil {
		t.Errorf("mayHaveACL() where getxattr is denied: %v, want true", r.probe)
	}
}

// TestStartProbeMakesEveryCall checks that the probe of how workers start finds a call that ends a process where the
// calls before it fail, as setgroups and setgid do without the capabilities of an Identity, which stops Go's start of a
// process before it makes the others.
func TestStartProbeMakesEveryCall(t *testing.T) {
	ids := &IDs{UID: uint32(os.Getuid()), GID: uint32(os.Getgid())}
	r := underFilterOf(t, []insn{
		{code: filterLoad, k: 0},
		{code: filterEq, k: unix.SYS_SETGROUPS, jt: "eperm"},
		{code: filterEq, k: unix.SYS_SETGID, jt: "eperm"},
		{code: filterEq, k: unix.SYS_CHDIR, jt: "kill"},
		{code: filterRet, k: unix.SECCOMP_RET_ALLOW},
		{label: "eperm"},
		{code: filterRet, k: unix.SECCOMP_RET_ERRNO | uint32(unix.EPERM)},
		{label: "kill"},
		{code: filterRet, k: unix.SECCOMP_RET_KILL_PROCESS},
	}, func() ([]byte, error, error) { return nil, nil, probeStart(ids, 0) })
	if r.probe == nil || !strings.Contains(r.probe.Error(), "chdir") {
		t.Errorf("probeStart() where setgroups and setgid fail and chdir ends a process: got err == %v, want an error "+
			"that names chdir", r.probe)
	}
}

// TestStartHereEndedByFilter checks that starting a process in this one as a jailed worker is started reports a
// process that a filter ended before exec, which looks started.
func TestStartHereEndedByFilter(t *testing.T) {
	r := underFilter(t, unix.SYS_SETSID, unix.SECCOMP_RET_KILL_PROCESS, func() ([]byte, error, error) {
		return nil, nil, checkStartHere(nil)
	})
	if r.probe == nil || !errors.Is(r.probe, goerrors.ErrPermanent) || !strings.Contains(r.probe.Error(), "setsid") {
		t.Errorf("checkStartHere() where setsid ends a process: got err == %v, want a permanent error that names it", r.probe)
	}
}

// TestStartWithUnmappedOwnGroup checks that starting workers of an Identity is not reported as unsupported for root in
// a user namespace that maps the Identity's IDs but not its own group: the probes start processes with those IDs.
func TestStartWithUnmappedOwnGroup(t *testing.T) {
	ids := &IDs{UID: 1000, GID: 1000}
	if os.Getenv("GOPROC_TEST_START_UNMAPPED") != "" {
		if err := probeStart(ids, 0); err != nil {
			t.Errorf("probeStart(1000:1000) where the group of this process is not mapped: got err == %v, want nil", err)
		}
		if err := checkStartHere(ids); err != nil {
			t.Errorf("checkStartHere(1000:1000) where the group of this process is not mapped: got err == %v, want nil", err)
		}
		return
	}
	if os.Geteuid() != 0 || os.Getenv("WORKER_JAIL_TEST_PRIVILEGED") == "" {
		t.Skip("needs root and WORKER_JAIL_TEST_PRIVILEGED")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestStartWithUnmappedOwnGroup$", "-test.v")
	cmd.Env = append(os.Environ(), "GOPROC_TEST_START_UNMAPPED=1")
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:                 unix.CLONE_NEWUSER,
		UidMappings:                []syscall.SysProcIDMap{{ContainerID: 0, HostID: 0, Size: 1}, {ContainerID: 1000, HostID: 1000, Size: 1}},
		GidMappings:                []syscall.SysProcIDMap{{ContainerID: 1000, HostID: 1000, Size: 1}},
		GidMappingsEnableSetgroups: true,
	}
	if out, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(out), "--- PASS") {
		t.Errorf("in a user namespace that does not map the group of this process: got err == %v: %s", err, out)
	}
}

// TestStartCallsDeniedHere checks that a policy is reported as unsupported where a seccomp filter denies with EPERM a
// call that a jailed worker makes before exec, which the probe's process cannot tell from a lack of capabilities:
// setsid for every one, setgroups, setgid, setuid and chdir for an Identity. It needs root.
func TestStartCallsDeniedHere(t *testing.T) {
	calls := map[string]uint32{
		"setsid": unix.SYS_SETSID, "setgroups": unix.SYS_SETGROUPS, "setgid": unix.SYS_SETGID, "setuid": unix.SYS_SETUID,
		"chdir": unix.SYS_CHDIR,
	}
	if name := os.Getenv("GOPROC_TEST_DENY"); name != "" {
		p := jail.Policy{Linux: jail.Linux{Identity: jail.Identity{UID: 65534, GID: 65534}}}
		if name == "setsid" {
			p = jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{}}}
		}
		filterProcess(t, []insn{
			{code: filterLoad, k: 0},
			{code: filterEq, k: calls[name], jt: "deny"},
			{code: filterRet, k: unix.SECCOMP_RET_ALLOW},
			{label: "deny"},
			{code: filterRet, k: unix.SECCOMP_RET_ERRNO | uint32(unix.EPERM)},
		})
		if err := Check(p, 0); !errors.Is(err, unix.EPERM) || !strings.Contains(err.Error(), name) {
			t.Errorf("Check() where %s is denied: got err == %v, want EPERM and an error that names it", name, err)
		}
		return
	}
	if os.Geteuid() != 0 || os.Getenv("WORKER_JAIL_TEST_PRIVILEGED") == "" {
		t.Skip("needs root and WORKER_JAIL_TEST_PRIVILEGED")
	}
	for name := range calls {
		t.Run(name, func(t *testing.T) {
			// In a process of its own, as the filter is for every thread, as one of the host is, and for good.
			cmd := exec.Command(os.Args[0], "-test.run=^TestStartCallsDeniedHere$", "-test.v")
			cmd.Env = append(os.Environ(), "GOPROC_TEST_DENY="+name)
			if out, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(out), "--- PASS") {
				t.Errorf("where %s is denied: got err == %v: %s", name, err, out)
			}
		})
	}
}

// TestStartHereExhausted checks that starting a process as a jailed worker is started in this process is reported as
// temporary where descriptors ran out, as trying again may work, rather than as a filter that denies a call.
func TestStartHereExhausted(t *testing.T) {
	var limit unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &limit); err != nil {
		t.Fatal(err)
	}
	low := limit
	low.Cur = 3 // Lower than the descriptors that are open, so that none can be opened.
	if err := unix.Setrlimit(unix.RLIMIT_NOFILE, &low); err != nil {
		t.Fatal(err)
	}
	err := checkStartHere(nil)
	if err := unix.Setrlimit(unix.RLIMIT_NOFILE, &limit); err != nil {
		t.Fatal(err)
	}
	if !Exhausted(err) || errors.Is(permanent(err), goerrors.ErrPermanent) {
		t.Errorf("checkStartHere() without descriptors: got err == %v, want a temporary one", err)
	}
}

// deniedNetNamespaceCalls are seccomp filters that deny a call that this process makes for a worker of a network
// policy with EPERM, by the name of the call.
var deniedNetNamespaceCalls = map[string][]insn{
	"setns": {
		{code: filterLoad, k: 0},
		{code: filterEq, k: unix.SYS_SETNS, jt: "deny"},
		{code: filterRet, k: unix.SECCOMP_RET_ALLOW},
		{label: "deny"},
		{code: filterRet, k: unix.SECCOMP_RET_ERRNO | uint32(unix.EPERM)},
	},
	"clone(CLONE_NEWNET)": {
		{code: filterLoad, k: 0},
		{code: filterEq, k: unix.SYS_CLONE, jf: "allow"},
		{code: filterLoad, k: 16},
		{code: filterSet, k: unix.CLONE_NEWNET, jt: "deny"},
		{label: "allow"},
		{code: filterRet, k: unix.SECCOMP_RET_ALLOW},
		{label: "deny"},
		{code: filterRet, k: unix.SECCOMP_RET_ERRNO | uint32(unix.EPERM)},
	},
	"ioctl": {
		{code: filterLoad, k: 0},
		{code: filterEq, k: unix.SYS_IOCTL, jt: "deny"},
		{code: filterRet, k: unix.SECCOMP_RET_ALLOW},
		{label: "deny"},
		{code: filterRet, k: unix.SECCOMP_RET_ERRNO | uint32(unix.EPERM)},
	},
}

// filterProcess applies the seccomp filter insns to every thread of this process, for good.
func filterProcess(t *testing.T, insns []insn) {
	t.Helper()
	prog, err := assemble(insns)
	if err != nil {
		t.Fatal(err)
	}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		t.Fatal(err)
	}
	p := unix.SockFprog{Len: uint16(len(prog)), Filter: &prog[0]}
	if _, _, errno := unix.Syscall(unix.SYS_SECCOMP, unix.SECCOMP_SET_MODE_FILTER, unix.SECCOMP_FILTER_FLAG_TSYNC,
		uintptr(unsafe.Pointer(&p))); errno != 0 {
		t.Fatalf("seccomp filter: %v", errno)
	}
}

// TestNetNamespaceHereInUserNamespace checks that the network namespace calls are not reported as denied for a process
// in a user namespace whose network namespace is its parent's, as with rootless podman's host network: it cannot enter
// that, but a worker's network namespace is its own.
func TestNetNamespaceHereInUserNamespace(t *testing.T) {
	if os.Getenv("GOPROC_TEST_IN_USERNS") != "" {
		if err := checkNetNamespaceHere(); err != nil {
			t.Errorf("checkNetNamespaceHere() in a user namespace: got err == %v, want nil", err)
		}
		// Entering a worker's namespace must still be found denied.
		filterProcess(t, deniedNetNamespaceCalls["setns"])
		if err := checkNetNamespaceHere(); !errors.Is(err, unix.EPERM) {
			t.Errorf("checkNetNamespaceHere() in a user namespace where setns is denied: got err == %v, want EPERM", err)
		}
		return
	}
	unshare, err := exec.LookPath("unshare")
	if err != nil {
		t.Skipf("needs unshare: %v", err)
	}
	cmd := exec.Command(unshare, "-Ur", os.Args[0], "-test.run=^TestNetNamespaceHereInUserNamespace$", "-test.v")
	cmd.Env = append(os.Environ(), "GOPROC_TEST_IN_USERNS=1")
	out, err := cmd.CombinedOutput()
	if err != nil && strings.Contains(string(out), "unshare failed") {
		t.Skipf("user namespaces are not available: %s", out)
	}
	if err != nil || !strings.Contains(string(out), "--- PASS: TestNetNamespaceHereInUserNamespace") {
		t.Errorf("in a user namespace: got err == %v: %s", err, out)
	}
}

// TestNetNamespaceKeepsMainThread checks that bringing up the loopback interface of network namespaces, where this
// process cannot return to its own namespace, as in a user namespace that shares its parent's network, never leaves the
// main thread in one: Go never ends the main thread, and /proc/self/ns/net, which is the main thread's, would then be
// a worker's.
func TestNetNamespaceKeepsMainThread(t *testing.T) {
	if os.Getenv("GOPROC_TEST_IN_USERNS") != "" {
		before, err := os.Readlink("/proc/self/ns/net")
		if err != nil {
			t.Fatal(err)
		}
		for i := range 100 {
			ns, err := newNetNamespace()
			if err != nil {
				t.Fatalf("newNetNamespace(): %v", err)
			}
			err = loopbackUp(ns)
			ns.Close()
			if err != nil {
				t.Fatalf("loopbackUp(): %v", err)
			}
			if after, _ := os.Readlink("/proc/self/ns/net"); after != before {
				t.Fatalf("after %d namespaces, the main thread is in network namespace %s, want %s", i+1, after, before)
			}
		}
		return
	}
	unshare, err := exec.LookPath("unshare")
	if err != nil {
		t.Skipf("needs unshare: %v", err)
	}
	cmd := exec.Command(unshare, "-Ur", os.Args[0], "-test.run=^TestNetNamespaceKeepsMainThread$", "-test.v")
	cmd.Env = append(os.Environ(), "GOPROC_TEST_IN_USERNS=1", "GOMAXPROCS=2")
	out, err := cmd.CombinedOutput()
	if err != nil && strings.Contains(string(out), "unshare failed") {
		t.Skipf("user namespaces are not available: %s", out)
	}
	if err != nil || !strings.Contains(string(out), "--- PASS: TestNetNamespaceKeepsMainThread") {
		t.Errorf("in a user namespace: got err == %v: %s", err, out)
	}
}
