package jailsetup

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/jail"
	"golang.org/x/sys/unix"
)

// Support is what this host supports of jail policies. Host holds it for the running process.
type Support struct {
	// LandlockABI is the kernel's Landlock ABI, 0 without Landlock.
	LandlockABI int
	// Filesystem is why filesystem policies cannot be applied, nil if they can. FilesystemUnix is the same for
	// policies that also set RestrictUnixSockets.
	Filesystem, FilesystemUnix error
	// Seccomp is why the seccomp filter that every jailed worker gets cannot be applied, nil if it can.
	Seccomp error
	// Calls is why this process cannot make the calls that detecting the rest and checking a policy make, as a seccomp
	// filter would end it for one, nil if it can. Without them, the rest is not detected, and no policy is supported.
	Calls error
	// Root is true if the process runs as root. Privileges come from Capabilities, also for root.
	Root bool
	// EUID and EGID are the effective UID and GID of the process.
	EUID, EGID uint32
	// Capabilities are the effective capabilities of the process that jails use.
	Capabilities Capabilities
	// Clone3, if not nil, reports why this process cannot start workers in the cgroups of Resources policies, nil if it
	// can. It starts a process the first time.
	Clone3 func(startTimeout time.Duration) error
	// NetNamespace, if not nil, reports why this process cannot start a process in a network namespace of its own, enter
	// that to bring up its loopback interface, and return, as it does for every worker of a network policy. The calls are
	// probed in a process of their own first, as a seccomp filter may end a process that makes one.
	NetNamespace func(startTimeout time.Duration) error
	// Unshare, if not nil, reports why this process cannot make a network namespace with unshare, as probing egress rules
	// does in it, which a seccomp filter may end a process for. It is probed in a process of its own.
	Unshare func(startTimeout time.Duration) error
	// NetworkArch is why network policies are not supported on this architecture, nil if they are.
	NetworkArch error
	// Tools maps the helpers that network policies with egress rules need to their paths; missing ones are absent.
	Tools map[string]string
	// Mount, if not nil, reports why slirp4netns cannot mount in a mount namespace of its own for egress rules, as under
	// an AppArmor profile that denies mounting, such as Docker's default. It starts a process the first time.
	Mount func(startTimeout time.Duration) error
	// Start, if not nil, reports why this process cannot start jailed workers, of an Identity of ids if not nil, as a
	// seccomp filter may end a process for setsid, or for setting its IDs, before exec, or deny one. It is probed in a
	// process of its own, then rehearsed in this one. ids must only be given if this process has the capabilities of an
	// Identity, and its user namespace maps them.
	Start func(ids *IDs, startTimeout time.Duration) error
	// Tun, if not nil, reports why slirp4netns cannot make the TAP device of egress rules, nil if it can: /dev/net/tun is missing, as in
	// a container that was not given it.
	Tun func() error
	// UIDs and GIDs are the IDs mapped in the user namespace of the process, which are all of them when nil.
	UIDs, GIDs []IDRange
	// StartTimeout is how long probes that run the program again may take to start, see Check.
	StartTimeout time.Duration
	// SetGroupsDenied is set if the user namespace of the process denies setgroups (/proc/self/setgroups is "deny"),
	// with which a worker of an Identity drops the supplementary groups of this process.
	SetGroupsDenied bool
	// Exe is the file that workers run, nil if it is not known.
	Exe *ExeFile
	// Egress, if not nil, reports why the network of a worker with egress rules, IPv6 ones too with ipv6, cannot be set
	// up, for what the other checks do not find: it sets up a network namespace as for a worker, the first time.
	Egress func(ipv6 bool) error
}

// IDRange is a range of user or group IDs.
type IDRange struct {
	First, Count uint32
}

// ExeFile is what decides who may execute the file that workers run.
type ExeFile struct {
	Path     string
	Mode     uint32
	UID, GID uint32
	// ACL is set if the file has an access ACL, which can let others execute it than its mode does, or if that is not known.
	ACL bool
}

// Capabilities are the capabilities that jails need.
type Capabilities struct {
	// SetIDs (CAP_SETUID and CAP_SETGID) starts workers with an Identity.
	SetIDs bool
	// Kill (CAP_KILL) signals workers that run as another user.
	Kill bool
	// SysAdmin (CAP_SYS_ADMIN) creates network namespaces, and enters them.
	SysAdmin bool
	// NetAdmin (CAP_NET_ADMIN) brings up the loopback interface of network namespaces, and installs the firewall of
	// egress rules.
	NetAdmin bool
	// SysPtrace (CAP_SYS_PTRACE) opens the network namespace of a worker that runs as another user.
	SysPtrace bool
	// SetPCAP (CAP_SETPCAP) locks a worker that runs as root out of the capabilities of root, and lets slirp4netns drop
	// its capabilities for egress rules.
	SetPCAP bool
	// NetBindService (CAP_NET_BIND_SERVICE) is the capability that slirp4netns keeps for egress rules.
	NetBindService bool
}

// Host is what Detected() found the running process supports. Tests change it.
var Host Support

// host guards Host, and holds if it was detected, and if it was tried.
var host struct {
	mu          sync.Mutex
	done, tried bool
}

func init() {
	if os.Getenv(envHold) != "" {
		io.Copy(io.Discard, os.Stdin) // A process that checkNetNamespaceHere starts, which ends with its stdin.
		os.Exit(0)
	}
	if arg := os.Getenv(envProbe); arg != "" {
		runProbe(arg) // A process that probes for its parent, see probe().
	}
}

// Detected returns what the running process supports. It is detected the first time a policy needs it, not when the
// program starts, as probing may end a process under a seccomp filter: a program that uses no jail is not affected. It
// is detected again until the probes found out, as one may time out.
func Detected(startTimeout time.Duration) Support {
	host.mu.Lock()
	defer host.mu.Unlock()
	if !host.done {
		var tools map[string]string
		if host.tried {
			// The helpers are those found the first time, which may be in use: a later change of $PATH must not
			// select others.
			tools = Host.Tools
		}
		Host, host.done = detect(tools, startTimeout)
		host.tried = true
	}
	return Host
}

// detectedTools returns the helpers that Detected() found, without detecting again.
func detectedTools() map[string]string {
	host.mu.Lock()
	defer host.mu.Unlock()
	return Host.Tools
}

// Check reports everything that keeps p from running on this host, see Support.Check. Probes that run the program
// again are given startTimeout to start, as workers are, 30 seconds if it is 0.
func Check(p jail.Policy, startTimeout time.Duration) error {
	if p.IsZero() {
		return nil
	}
	s := Detected(startTimeout)
	s.StartTimeout = startTimeout
	return s.Check(p)
}

// egressTools are the helpers that a network policy with egress rules needs; ip only for IPv6 rules.
var egressTools = []string{"slirp4netns", "nsenter", "nft", "ip"}

// detect returns what the running process supports, and if the probes found out, rather than fail as by timing out or
// running out of memory, which may not happen again. It looks the helpers up in $PATH, unless tools are given.
func detect(tools map[string]string, startTimeout time.Duration) (Support, bool) {
	s := Support{Root: os.Geteuid() == 0, EUID: uint32(os.Geteuid()), EGID: uint32(os.Getegid()), Tools: tools}
	var landlockErr error
	var probing sync.WaitGroup
	probing.Go(func() {
		s.LandlockABI, s.Filesystem, s.FilesystemUnix, landlockErr = probeLandlock(startTimeout)
		if landlockErr != nil {
			s.Filesystem, s.FilesystemUnix = landlockErr, landlockErr
		}
	})
	probing.Go(func() { s.Seccomp = probeSeccomp(startTimeout) })
	probing.Go(func() { s.Calls = probeHost(startTimeout) })
	probing.Wait()
	done := !slices.ContainsFunc([]error{s.Filesystem, s.FilesystemUnix, s.Seccomp, s.Calls}, temporary)
	if runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" {
		s.Seccomp = errArch // Every policy has a seccomp filter.
	}
	if s.Calls != nil {
		return s, done
	}

	header := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var caps [2]unix.CapUserData
	if unix.Capget(&header, &caps[0]) == nil {
		has := func(c int) bool { return caps[c/32].Effective&(1<<(c%32)) != 0 }
		s.Capabilities = Capabilities{
			SetIDs:    has(unix.CAP_SETUID) && has(unix.CAP_SETGID),
			Kill:      has(unix.CAP_KILL),
			SysAdmin:  has(unix.CAP_SYS_ADMIN),
			NetAdmin:  has(unix.CAP_NET_ADMIN),
			SysPtrace: has(unix.CAP_SYS_PTRACE),
			SetPCAP:   has(unix.CAP_SETPCAP),
			// Kept apart from the others, as gofmt would otherwise align them all to its name.
			NetBindService: has(unix.CAP_NET_BIND_SERVICE),
		}
	}
	s.Clone3 = retryFailuresOf(probeClone3)
	s.Unshare = retryFailuresOf(probeUnshare)
	var startsMu sync.Mutex
	starts := map[IDs]func(time.Duration) error{} // By the IDs of an Identity, the zero ones for none.
	s.Start = func(ids *IDs, startTimeout time.Duration) error {
		var key IDs
		if ids != nil {
			key = *ids
		}
		startsMu.Lock()
		start, ok := starts[key]
		if !ok {
			start = retryFailuresOf(func(startTimeout time.Duration) error {
				if err := probeStart(ids, startTimeout); err != nil {
					return err
				}
				return checkStartHere(ids)
			})
			starts[key] = start
		}
		startsMu.Unlock()
		return start(startTimeout)
	}
	s.NetNamespace = retryFailuresOf(func(startTimeout time.Duration) error {
		if err := probeNetNamespace(startTimeout); err != nil {
			return err
		}
		return checkNetNamespaceHere()
	})
	s.UIDs, s.GIDs = readIDMap("/proc/self/uid_map"), readIDMap("/proc/self/gid_map")
	if b, err := os.ReadFile("/proc/self/setgroups"); err == nil && strings.TrimSpace(string(b)) == "deny" {
		s.SetGroupsDenied = true
	}
	// Workers run the file of /proc/self/exe; the directories of its path are not searched for that.
	var st unix.Stat_t
	if unix.Stat("/proc/self/exe", &st) == nil {
		path, _ := os.Readlink("/proc/self/exe")
		s.Exe = &ExeFile{Path: path, Mode: st.Mode, UID: st.Uid, GID: st.Gid}
		s.Exe.ACL = mayHaveACL("/proc/self/exe")
	}
	if runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" {
		s.NetworkArch = fmt.Errorf("network jails are not supported on Linux %s", runtime.GOARCH)
	}
	s.Tun = retryFailures(func() error { return checkTun("/dev/net/tun") }) // Opened on first use, not by every program.
	if s.Tools == nil {
		s.Tools = map[string]string{}
		for _, tool := range egressTools {
			if path, err := exec.LookPath(tool); err == nil {
				s.Tools[tool] = path
			}
		}
	}
	if slirp := s.Tools["slirp4netns"]; slirp != "" {
		s.Mount = retryFailuresOf(func(startTimeout time.Duration) error { return probeMount(slirp, startTimeout) })
		v4, v6 := retryFailures(func() error { return probeEgress(false) }), retryFailures(func() error { return probeEgress(true) })
		s.Egress = func(ipv6 bool) error {
			if ipv6 {
				return v6()
			}
			return v4()
		}
	}
	return s, done
}

// Check reports everything that keeps p from running on a host with s. The cgroup of a Resources policy is inspected
// now, as it is the policy's own. It does not check what can change until a worker starts, such as Filesystem paths.
func (s Support) Check(p jail.Policy) error {
	if p.IsZero() {
		return nil
	}
	l := p.Linux
	var errs []error
	if s.Seccomp != nil {
		errs = append(errs, s.Seccomp)
	}
	if l.Filesystem != nil {
		if l.RestrictUnixSockets {
			errs = append(errs, s.FilesystemUnix)
		} else {
			errs = append(errs, s.Filesystem)
		}
	}
	if s.Calls != nil {
		// The rest was not detected, and checking it makes the calls that a filter ends this process for.
		return permanent(errors.Join(append(errs, s.Calls)...))
	}
	if s.Start != nil {
		// Without what an Identity needs, which is reported below, starting a worker of one is not rehearsed.
		var ids *IDs
		if i := l.Identity; !i.IsZero() && s.Capabilities.SetIDs && !s.SetGroupsDenied && mapped(s.UIDs, i.UID) && mapped(s.GIDs, i.GID) {
			ids = &IDs{UID: i.UID, GID: i.GID}
		}
		errs = append(errs, s.Start(ids, s.StartTimeout))
	}
	if !l.Identity.IsZero() {
		if !s.Capabilities.SetIDs {
			errs = append(errs, fmt.Errorf("identity requires CAP_SETUID and CAP_SETGID"))
		}
		if l.Identity.UID != s.EUID && !s.Capabilities.Kill {
			errs = append(errs, fmt.Errorf("identity of another user requires CAP_KILL, to stop its workers"))
		}
		if !mapped(s.UIDs, l.Identity.UID) {
			errs = append(errs, fmt.Errorf("identity UID %d is not mapped in the user namespace of this process", l.Identity.UID))
		}
		if !mapped(s.GIDs, l.Identity.GID) {
			errs = append(errs, fmt.Errorf("identity GID %d is not mapped in the user namespace of this process", l.Identity.GID))
		}
		if s.SetGroupsDenied {
			errs = append(errs, fmt.Errorf("identity requires setgroups, to drop the supplementary groups of this process, "+
				"which the user namespace of this process denies (/proc/self/setgroups)"))
		}
		if e := s.Exe; e != nil && !mayExecute(*e, l.Identity.UID, l.Identity.GID) {
			errs = append(errs, fmt.Errorf("identity UID %d, GID %d may not execute %s, which workers run (mode %#o, owned by %d:%d)",
				l.Identity.UID, l.Identity.GID, e.Path, e.Mode&0o7777, e.UID, e.GID))
		}
	}
	if root := (l.Identity.IsZero() && s.EUID == 0) || (!l.Identity.IsZero() && l.Identity.UID == 0); root &&
		!s.Capabilities.SetPCAP {
		errs = append(errs, fmt.Errorf("a worker that runs as root requires CAP_SETPCAP, to lock it out of the capabilities of root"))
	}
	if !l.Network.IsZero() {
		found := countErrors(errs) // What a network policy needs is missing if more are found from here.
		errs = append(errs, s.NetworkArch)
		// The parent enters the namespace of the worker to bring up its loopback interface, which needs opening it, so
		// CAP_SYS_PTRACE for a worker of another user or group: the kernel lets a process open that of one with both its
		// own.
		switch c := s.Capabilities; {
		case !c.SysAdmin || !c.NetAdmin:
			errs = append(errs, fmt.Errorf("network policy requires CAP_SYS_ADMIN and CAP_NET_ADMIN"))
		case !l.Identity.IsZero() && (l.Identity.UID != s.EUID || l.Identity.GID != s.EGID) && !c.SysPtrace:
			errs = append(errs, fmt.Errorf("network policy with the identity of another user or group requires CAP_SYS_PTRACE"))
		}
		if s.Root && l.Identity.IsZero() {
			errs = append(errs, errRootNetwork)
		}
		// Without those, it fails for what is already reported. It comes before probing egress, which does the same here.
		if s.NetNamespace != nil && s.Capabilities.SysAdmin && s.Capabilities.NetAdmin {
			errs = append(errs, s.NetNamespace(s.StartTimeout))
		}
		if len(l.Network.Egress) > 0 {
			// The helpers keep the capabilities they need across exec only when they are started by root.
			// slirp4netns, with --enable-sandbox, drops its capabilities but CAP_NET_BIND_SERVICE, and exits if it cannot.
			c := s.Capabilities
			if !s.Root || !c.SysAdmin || !c.NetAdmin || !c.SysPtrace || !c.SetPCAP || !c.NetBindService {
				errs = append(errs, fmt.Errorf("network egress rules require running as root with CAP_SYS_ADMIN, "+
					"CAP_NET_ADMIN, CAP_SYS_PTRACE, CAP_SETPCAP and CAP_NET_BIND_SERVICE"))
			}
			if s.Tun != nil {
				errs = append(errs, s.Tun())
			}
			if s.Mount != nil && s.Root && s.Capabilities.SysAdmin {
				errs = append(errs, s.Mount(s.StartTimeout)) // Without those, it fails for what is already reported.
			}
			need := egressTools[:3]
			if slices.ContainsFunc(l.Network.Egress, func(r jail.NetworkRule) bool { return r.CIDR.Addr().Is6() }) {
				need = egressTools
			}
			var missing []string
			for _, tool := range need {
				if s.Tools[tool] == "" {
					missing = append(missing, tool)
				}
			}
			if len(missing) > 0 {
				errs = append(errs, fmt.Errorf("network egress requires %s, not found in $PATH", strings.Join(missing, ", ")))
			}
			if s.Unshare != nil {
				errs = append(errs, s.Unshare(s.StartTimeout)) // Which probing them makes, in this process.
			}
			// Setting up a network as for a worker only finds more if nothing that it needs is known to be missing.
			if s.Egress != nil && countErrors(errs) == found {
				errs = append(errs, s.Egress(slices.ContainsFunc(l.Network.Egress, func(r jail.NetworkRule) bool { return r.CIDR.Addr().Is6() })))
			}
		}
	}
	if !l.Resources.IsZero() {
		if s.Clone3 != nil {
			errs = append(errs, s.Clone3(s.StartTimeout))
		}
		errs = append(errs, checkCgroupParent(l.Resources))
	}
	if err := errors.Join(errs...); err != nil {
		return permanent(err)
	}
	return nil
}

// readIDMap returns the ranges of IDs mapped by the uid_map or gid_map at path, nil if it cannot be read.
func readIDMap(path string) []IDRange {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	ranges := []IDRange{}
	for line := range strings.Lines(string(b)) {
		// The ID in the namespace, the ID outside it, and how many.
		fields := strings.Fields(line)
		if len(fields) != 3 {
			continue
		}
		first, err1 := strconv.ParseUint(fields[0], 10, 32)
		count, err2 := strconv.ParseUint(fields[2], 10, 32)
		if err1 == nil && err2 == nil {
			ranges = append(ranges, IDRange{First: uint32(first), Count: uint32(count)})
		}
	}
	return ranges
}

// mapped reports if id is in ranges, nil for all IDs.
func mapped(ranges []IDRange, id uint32) bool {
	if ranges == nil {
		return true
	}
	for _, r := range ranges {
		if id >= r.First && uint64(id) < uint64(r.First)+uint64(r.Count) {
			return true
		}
	}
	return false
}

// mayHaveACL reports if the file at path has an access ACL, or if that cannot be told, as where a seccomp filter denies
// getxattr: starting a worker finds out then.
func mayHaveACL(path string) bool {
	n, err := unix.Getxattr(path, "system.posix_acl_access", nil)
	switch {
	case err == nil:
		return n > 0
	case errors.Is(err, unix.ENODATA), errors.Is(err, unix.EOPNOTSUPP):
		return false
	}
	return true
}

// mayExecute reports if a process of user uid and group gid, without supplementary groups, may execute e. Root may
// execute a file that anyone may. With an ACL, it reports true: starting the worker finds out.
func mayExecute(e ExeFile, uid, gid uint32) bool {
	switch {
	case e.ACL:
		return true
	case uid == 0:
		return e.Mode&0o111 != 0
	case uid == e.UID:
		return e.Mode&0o100 != 0
	case gid == e.GID:
		return e.Mode&0o010 != 0
	}
	return e.Mode&0o001 != 0
}

// countErrors returns how many of errs are not nil.
func countErrors(errs []error) int {
	n := 0
	for _, err := range errs {
		if err != nil {
			n++
		}
	}
	return n
}

// checkCgroupParent checks that the parent cgroup of r exists on cgroup v2, and delegates the controllers r needs.
func checkCgroupParent(r jail.Resources) error {
	var fs unix.Statfs_t
	if err := unix.Statfs(r.Parent, &fs); err != nil {
		return fmt.Errorf("inspect cgroup parent %q: %w", r.Parent, err)
	}
	if fs.Type != unix.CGROUP2_SUPER_MAGIC {
		return fmt.Errorf("cgroup parent %q is not on cgroup v2", r.Parent)
	}
	// A cgroup made under one that is not a domain, such as one in a threaded subtree, is "domain invalid", which
	// cannot hold a process.
	if b, err := os.ReadFile(r.Parent + "/cgroup.type"); err == nil && strings.TrimSpace(string(b)) != "domain" {
		return fmt.Errorf("cgroup parent %q is of cgroup.type %q, under which processes cannot run, want \"domain\"", r.Parent, strings.TrimSpace(string(b)))
	}
	b, err := os.ReadFile(r.Parent + "/cgroup.subtree_control")
	if err != nil {
		return fmt.Errorf("read controllers of cgroup parent %q: %w", r.Parent, err)
	}
	enabled := strings.Fields(string(b))
	var missing []string
	for controller, needed := range map[string]bool{"cpu": r.CPUQuota != 0, "memory": r.MemoryMaxBytes != 0, "pids": r.Processes != 0} {
		if needed && !slices.Contains(enabled, controller) {
			missing = append(missing, controller)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return fmt.Errorf("cgroup parent %q does not enable %s in cgroup.subtree_control", r.Parent, strings.Join(missing, ", "))
	}
	if err := unix.Faccessat(unix.AT_FDCWD, r.Parent, unix.W_OK, unix.AT_EACCESS); err != nil {
		return fmt.Errorf("cannot create cgroups in %q: %w", r.Parent, err)
	}
	// Starting a process in another cgroup needs write access to cgroup.procs of the nearest cgroup above both, such as
	// the user's slice for a parent delegated to the user's systemd service when the program runs in a login session.
	parent, err := filepath.EvalSymlinks(r.Parent)
	if err != nil {
		return fmt.Errorf("resolve cgroup parent %q: %w", r.Parent, err)
	}
	mountPoint, mountRoot, nsDelegate, err := cgroupMount(parent)
	if err != nil {
		return err
	}
	if err := checkCgroupKill(parent, mountPoint); err != nil {
		return err
	}
	own, err := ownCgroup()
	if err != nil {
		return err
	}
	procs, err := cgroupAncestor(mountPoint, mountRoot, own, parent, nsDelegate, findNamespaceRoot(mountPoint))
	switch {
	case err != nil:
		return fmt.Errorf("cgroup parent %q: %w", r.Parent, err)
	case procs == "":
		return nil // The cgroup of this process is not under the mount, so that can only be found out by starting one.
	}
	if err := inodeWritable(procs); err != nil {
		return fmt.Errorf("cannot start workers in cgroups under %q from cgroup %q, which needs writing to %s: %w",
			r.Parent, own, procs, err)
	}
	return nil
}

// inodeWritable reports why this process may not write to the file at path, regardless of whether the mount that shows
// it is read-only: the kernel only checks the permission of cgroup.procs of a cgroup above the one it starts a process
// in, which can be on a read-only mount when the cgroup itself is delegated on a writable one.
func inodeWritable(path string) error {
	err := unix.Faccessat(unix.AT_FDCWD, path, unix.W_OK, unix.AT_EACCESS)
	if err != unix.EROFS {
		return err
	}
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		return err
	}
	euid := uint32(os.Geteuid())
	groups, _ := os.Getgroups()
	inGroup := st.Gid == uint32(os.Getegid()) || slices.Contains(groups, int(st.Gid))
	switch {
	case euid == 0, st.Uid == euid && st.Mode&0o200 != 0, st.Uid != euid && inGroup && st.Mode&0o020 != 0,
		st.Uid != euid && !inGroup && st.Mode&0o002 != 0:
		return nil
	}
	return unix.EACCES
}

// ownCgroup returns the cgroup of this process, as a path in its cgroup namespace.
func ownCgroup() (string, error) {
	b, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return "", fmt.Errorf("read cgroup of this process: %w", err)
	}
	for line := range strings.Lines(string(b)) {
		if rel, ok := strings.CutPrefix(strings.TrimSpace(line), "0::"); ok {
			return rel, nil
		}
	}
	return "", fmt.Errorf("this process is not in a cgroup v2 hierarchy")
}

// cgroupMount returns where the cgroup v2 mount that shows path is, and the cgroup it shows there, as a path in the
// cgroup namespace of this process. nsDelegate is whether cgroup namespaces are delegation boundaries, which is the same
// for every mount of the hierarchy.
func cgroupMount(path string) (mountPoint, mountRoot string, nsDelegate bool, err error) {
	b, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return "", "", false, fmt.Errorf("read mounts: %w", err)
	}
	unescape := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	for line := range strings.Lines(string(b)) {
		// ID, parent ID, device, root, mount point, options, optional fields, "-", type, source, super options.
		fields := strings.Fields(line)
		sep := slices.Index(fields, "-")
		if len(fields) < 5 || sep < 0 || sep+1 >= len(fields) || fields[sep+1] != "cgroup2" {
			continue
		}
		point := unescape.Replace(fields[4])
		if path != point && !strings.HasPrefix(path, strings.TrimSuffix(point, "/")+"/") || len(point) < len(mountPoint) {
			continue
		}
		mountPoint, mountRoot = point, unescape.Replace(fields[3]) // The last of nested mounts is the one in use.
		nsDelegate = sep+3 < len(fields) && slices.Contains(strings.Split(fields[sep+3], ","), "nsdelegate")
	}
	if mountPoint == "" {
		return "", "", false, fmt.Errorf("found no cgroup v2 mount of %q", path)
	}
	return mountPoint, mountRoot, nsDelegate, nil
}

// checkCgroupKill reports why the cgroups of workers under parent, on the cgroup v2 mount at mountPoint, would not have
// cgroup.kill (Linux 5.14), which ends their processes. Only the root cgroup does not have it.
func checkCgroupKill(parent, mountPoint string) error {
	_, err := os.Stat(filepath.Join(parent, "cgroup.kill"))
	switch {
	case err == nil:
		return nil
	case !errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("inspect cgroup.kill of cgroup parent %q: %w", parent, err)
	}
	if _, err := os.Stat(filepath.Join(parent, "cgroup.type")); err == nil || parent != mountPoint {
		return fmt.Errorf("cgroup parent %q has no cgroup.kill, which needs Linux 5.14 or later", parent)
	}
	var u unix.Utsname
	if err := unix.Uname(&u); err != nil {
		return fmt.Errorf("find the kernel version: %w", err)
	}
	if !kernelAtLeast(unix.ByteSliceToString(u.Release[:]), 5, 14) {
		return fmt.Errorf("cgroups need cgroup.kill, which needs Linux 5.14 or later")
	}
	return nil
}

// kernelAtLeast reports if release, such as "6.8.0-45-generic", is of version major.minor or later.
func kernelAtLeast(release string, major, minor int) bool {
	parts := strings.SplitN(release, ".", 3)
	if len(parts) < 2 {
		return false
	}
	gotMajor, err := strconv.Atoi(parts[0])
	if err != nil {
		return false
	}
	gotMinor, err := strconv.Atoi(strings.TrimRightFunc(parts[1], func(r rune) bool { return r < '0' || r > '9' }))
	if err != nil {
		return false
	}
	return gotMajor > major || gotMajor == major && gotMinor >= minor
}

// cgroupAncestor returns the cgroup.procs of the nearest cgroup above both own, the cgroup of this process, and parent, a
// directory under mountPoint, a mount of cgroup mountRoot; both are paths in the cgroup namespace of this process. It
// returns "" if that cannot be found through the mount. A mount can show more than the namespace, such as one that was
// mounted before the namespace was made: its root then starts with "/..", and nsRoot finds the directory of the root of
// the namespace that many levels below it, or "". With nsDelegate, parent must be in the namespace.
func cgroupAncestor(mountPoint, mountRoot, own, parent string, nsDelegate bool, nsRoot func(depth int, own string) string) (string, error) {
	errOutside := fmt.Errorf("it is outside the cgroup namespace of this process, which cannot start processes there")
	errMovedOut := fmt.Errorf("this process was moved out of its cgroup namespace, which cannot start processes from there")
	if !nsDelegate {
		// A process may start processes outside its cgroup namespace if it is not a delegation boundary.
		errOutside, errMovedOut = nil, nil
	}
	if mountRoot == "/.." || strings.HasPrefix(mountRoot, "/../") {
		up := strings.Split(strings.TrimPrefix(mountRoot, "/"), "/")
		depth := 0
		for depth < len(up) && up[depth] == ".." {
			depth++
		}
		if depth < len(up) {
			return "", errOutside // The mount shows another branch of the hierarchy, which the namespace is not in.
		}
		if own == "/.." || strings.HasPrefix(own, "/../") {
			return "", errMovedOut // Not below the root of its namespace.
		}
		root := nsRoot(depth, own)
		switch {
		case root == "":
			return "", nil
		case nsDelegate && parent != root && !strings.HasPrefix(parent, root+"/"):
			return "", errOutside
		}
		return filepath.Join(commonCgroup(filepath.Join(root, own), parent), "cgroup.procs"), nil
	}
	if own == "/.." || strings.HasPrefix(own, "/../") {
		// Moved out of its namespace, which the mount shows: the cgroup above both is outside it, and not in the mount.
		return "", errMovedOut
	}
	rel := strings.TrimPrefix(strings.TrimPrefix(parent, mountPoint), "/")
	common := commonCgroup(own, filepath.Join(mountRoot, rel))
	under, ok := strings.CutPrefix(common, mountRoot)
	if !ok || mountRoot != "/" && under != "" && !strings.HasPrefix(under, "/") {
		return "", nil
	}
	return filepath.Join(mountPoint, under, "cgroup.procs"), nil
}

// findNamespaceRoot returns a function that finds the directory, depth levels below mountPoint, that is the root of the
// cgroup namespace of this process: the one with this process in cgroup.procs of own below it.
func findNamespaceRoot(mountPoint string) func(depth int, own string) string {
	return func(depth int, own string) string {
		pattern := mountPoint + strings.Repeat("/*", depth)
		candidates, _ := filepath.Glob(pattern)
		pid := strconv.Itoa(os.Getpid())
		for _, c := range candidates {
			b, err := os.ReadFile(filepath.Join(c, own, "cgroup.procs"))
			if err == nil && slices.Contains(strings.Fields(string(b)), pid) {
				return c
			}
		}
		return ""
	}
}

// commonCgroup returns the nearest cgroup that contains both a and b, which are clean absolute paths.
func commonCgroup(a, b string) string {
	as, bs := strings.Split(a, "/"), strings.Split(b, "/")
	n := 0
	for n < len(as) && n < len(bs) && as[n] == bs[n] {
		n++
	}
	if common := strings.Join(as[:n], "/"); common != "" {
		return common
	}
	return "/"
}

// retryFailures returns a probe that runs f until it succeeds once: a failure, such as for want of descriptors, can be
// temporary.
func retryFailures(f func() error) func() error {
	var (
		mu sync.Mutex
		ok bool
	)
	return func() error {
		mu.Lock()
		defer mu.Unlock()
		if ok {
			return nil
		}
		err := f()
		ok = err == nil
		return err
	}
}

// retryFailuresOf is retryFailures for a function with an argument.
func retryFailuresOf[T any](f func(T) error) func(T) error {
	var (
		mu sync.Mutex
		ok bool
	)
	return func(arg T) error {
		mu.Lock()
		defer mu.Unlock()
		if ok {
			return nil
		}
		err := f(arg)
		ok = err == nil
		return err
	}
}

// checkTun reports why slirp4netns cannot open the TUN device at path, as when it is missing, or a container may not use
// it although it was mounted there. Opening it alone makes no device.
func checkTun(path string) error {
	fi, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("network egress rules require %s: %w", path, err)
	}
	if fi.Mode()&os.ModeCharDevice == 0 {
		return fmt.Errorf("network egress rules require %s to be a character device", path)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("network egress rules require opening %s: %w", path, err)
	}
	f.Close()
	return nil
}

// probeMountHere starts slirp4netns as it is for egress rules, in a mount namespace of its own, which Go makes private
// with a mount, to report if it can mount there. It runs in a process of probe(): see probes.
func probeMountHere(slirp string) error {
	// Before the parent stops waiting for the report.
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout/2)
	defer cancel()
	cmd := exec.CommandContext(ctx, slirp, "--version")
	cmd.SysProcAttr = &syscall.SysProcAttr{Unshareflags: unix.CLONE_NEWNS}
	if out, err := cmd.CombinedOutput(); err != nil {
		switch {
		case ctx.Err() != nil:
			return fmt.Errorf("probe of mounting in a mount namespace of slirp4netns: %w", errProbeTimeout)
		case temporary(startError(err)):
			return fmt.Errorf("probe of mounting in a mount namespace of slirp4netns: %w", startError(err))
		case endedBySIGSYS(err):
			return fmt.Errorf("network egress rules require unshare and mount, to mount in a mount namespace of "+
				"slirp4netns, for calling which a process is ended (a seccomp profile may deny it): %w", err)
		}
		return fmt.Errorf("network egress rules require mounting in a mount namespace of slirp4netns, which failed "+
			"(an AppArmor profile, such as Docker's default, may deny it): %w: %s", err, bytes.TrimSpace(out))
	}
	return nil
}
