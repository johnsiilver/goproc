package jailsetup

import (
	"bufio"
	"cmp"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/johnsiilver/goproc/errors"
	"golang.org/x/sys/unix"
)

// envProbe makes a process of this program run a probe for its parent, and exit, as soon as this package is
// initialized, see probe(). It is the descriptor to report on and the name of the probe, separated by a space.
const envProbe = "GOPROC_PROBE"

// envProbeArg is what a probe is given by its parent, such as the path of slirp4netns for probe "mount".
const envProbeArg = "GOPROC_PROBE_ARG"

// envHold makes a process of this program wait for its stdin to end, and exit, see checkNetNamespaceHere.
const envHold = "GOPROC_PROBE_HOLD"

// probeExe is the program that probe() runs. Tests change it.
var probeExe = "/proc/self/exe"

// defaultProbeStart is how long a process of probe() may take to start when no start timeout is given.
const defaultProbeStart = 30 * time.Second

// probes are what a process of this program can probe for its parent, by name, with the call that each makes. They
// are probed in a process of their own, as a seccomp filter, such as of systemd's SystemCallFilter= or of a
// container, may end a process that makes the call, rather than make it fail. Each returns what to report.
var probes = map[string]struct {
	call string
	run  func() any
}{
	"landlock": {call: "landlock_create_ruleset and openat2", run: func() any {
		r := landlockReport{Filesystem: encodeError(checkLandlock(false)), FilesystemUnix: encodeError(checkLandlock(true))}
		if r.Filesystem == nil || r.FilesystemUnix == nil {
			pin := encodeError(checkPin()) // What this process does for a filesystem policy, see Pin.
			r.Filesystem, r.FilesystemUnix = cmp.Or(r.Filesystem, pin), cmp.Or(r.FilesystemUnix, pin)
		}
		if abi, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, 0, 0, unix.LANDLOCK_CREATE_RULESET_VERSION); errno == 0 {
			r.ABI = int(abi)
		}
		return r
	}},
	"seccomp": {call: "seccomp", run: func() any { return encodeError(checkSeccomp()) }},
	"clone3":  {call: "clone3", run: func() any { return int(clone3Errno()) }},
	"netns":   {call: "setns, ioctl and clone(CLONE_NEWNET)", run: func() any { return encodeError(checkNetNamespace()) }},
	"unshare": {call: "unshare", run: func() any { return encodeError(checkUnshare()) }},
	// Made in a process that the probe starts, before exec, which, before Linux 5.16, a seccomp filter that ends that
	// process ends this one along with, as they share memory until exec.
	"mount": {call: "mount and unshare", run: func() any { return encodeError(probeMountHere(os.Getenv(envProbeArg))) }},
	"start": {call: "setsid, setgroups, setgid, setuid and chdir", run: func() any { return encodeError(checkStart(parseIDs(os.Getenv(envProbeArg)))) }},
	"host":  {call: "capget, getxattr and faccessat2", run: func() any { return encodeError(checkHost()) }},
}

// landlockReport is what the probe "landlock" reports.
type landlockReport struct {
	ABI                        int
	Filesystem, FilesystemUnix *reportedError
}

// reportedError is an error that a probe reports.
type reportedError struct {
	Msg       string
	Errno     unix.Errno
	Permanent bool
	Timeout   bool // Of errProbeTimeout, which is temporary.
	// Descriptors is set for errStartDescriptors, which is temporary.
	Descriptors bool
}

func encodeError(err error) *reportedError {
	if err == nil {
		return nil
	}
	r := &reportedError{Msg: err.Error(), Permanent: errors.Is(err, errors.ErrPermanent), Timeout: errors.Is(err, errProbeTimeout),
		Descriptors: errors.Is(err, errStartDescriptors)}
	errors.As(err, &r.Errno)
	return r
}

// decode returns the error that r is, nil for none. It is what the error that was reported is: its errno, such as one
// of running out of memory, and if it is permanent.
func (r *reportedError) decode() error {
	if r == nil {
		return nil
	}
	err := probedError{msg: r.Msg}
	if r.Errno != 0 {
		err.errs = append(err.errs, r.Errno)
	}
	if r.Permanent {
		err.errs = append(err.errs, errors.ErrPermanent)
	}
	if r.Timeout {
		err.errs = append(err.errs, errProbeTimeout)
	}
	if r.Descriptors {
		err.errs = append(err.errs, errStartDescriptors)
	}
	return err
}

type probedError struct {
	msg  string
	errs []error
}

func (e probedError) Error() string   { return e.msg }
func (e probedError) Unwrap() []error { return e.errs }

// runProbe is what a process from probe() does: it reports on descriptor fd that it started, and then what the probe
// found, in JSON.
func runProbe(arg string) {
	fd, name, _ := strings.Cut(arg, " ")
	n, err := strconv.Atoi(fd)
	p, ok := probes[name]
	if err != nil || !ok {
		os.Exit(1)
	}
	report := os.NewFile(uintptr(n), "report")
	fmt.Fprintln(report, "started")
	// A seccomp filter may trap the call with SIGSYS, from which the runtime would exit with status 2, as from a crash.
	// By default, SIGSYS ends the process, which the parent sees. The runtime does not need its handler from here on.
	var dfl [4]uint64 // struct sigaction of the kernel, all zero: SIG_DFL.
	unix.RawSyscall6(unix.SYS_RT_SIGACTION, uintptr(unix.SIGSYS), uintptr(unsafe.Pointer(&dfl)), 0, 8, 0, 0)
	b, err := json.Marshal(p.run())
	if err != nil {
		os.Exit(1)
	}
	fmt.Fprintf(report, "%s\n", b)
	os.Exit(0)
}

// probe runs the probe name in a process of this program, and decodes what it reports into v. The process may take up
// to startTimeout to initialize the packages before this one, which it does first, like a worker; then it is given
// probeTimeout to report. The process runs in a process group of its own, which is ended with it, so that
// nothing that the inits of the program started in it is left.
func probe(name string, v any, startTimeout time.Duration, arg ...string) error {
	call := probes[name].call
	// The kernel sends Pdeathsig when the thread that started the process ends, which a goroutine that ends locked to it
	// would do: it must be this one's until the process is reaped.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	r, w, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("probe of %s: %w", call, err)
	}
	defer r.Close()
	cmd := exec.Command(probeExe)
	cmd.Args = []string{os.Args[0]} // The name that Spawner.launch gives a worker.
	// On a descriptor of its own, as inits may write to stdout. A file rather than a writer: nothing waits for others
	// that hold it, such as what an init started.
	cmd.ExtraFiles = []*os.File{w}
	cmd.Env = append(os.Environ(), envProbe+"=3 "+name)
	if len(arg) > 0 {
		cmd.Env = append(cmd.Env, envProbeArg+"="+arg[0])
	}
	// Ended with this process, which would otherwise not end it, such as when a filter ended only its thread.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: unix.SIGKILL}
	err = startError(cmd.Start())
	w.Close()
	if err != nil {
		return fmt.Errorf("probe of %s: %w", call, err)
	}
	pid := cmd.Process.Pid
	// Waits without reaping the process: until it is reaped, its process group cannot be another's, which ending the
	// group would then hit. What ended it is taken from here, as another may reap it first, such as the reaper of a
	// program that is PID 1; it is 0 if that is not known.
	exited := make(chan struct{})
	var signaled unix.Signal
	go func() {
		defer close(exited)
		var info unix.Siginfo
		for {
			err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT, nil)
			if err == unix.EINTR {
				continue
			}
			if err == nil && (info.Code == cldKilled || info.Code == cldDumped) {
				signaled = unix.Signal(*(*int32)(unsafe.Pointer(uintptr(unsafe.Pointer(&info)) + siginfoStatus)))
			}
			return
		}
	}()
	end := sync.OnceFunc(func() {
		unix.Kill(-pid, unix.SIGKILL)
		<-exited
		cmd.Wait()
	})
	defer end()
	lines, done := make(chan string), make(chan struct{})
	defer close(done)
	go func() {
		defer close(lines)
		for sc := bufio.NewScanner(r); sc.Scan(); {
			select {
			case lines <- sc.Text():
			case <-done:
				return
			}
		}
	}()

	denied := fmt.Errorf("jails need %s, for calling which this process is ended (a seccomp profile may deny it)", call)
	started := false
	// handle reports if line is the report, and decodes it.
	handle := func(line string) (bool, error) {
		if line == "started" {
			started = true
			return false, nil
		}
		if !started {
			return false, nil
		}
		if err := json.Unmarshal([]byte(line), v); err != nil {
			return false, nil // Not a report.
		}
		return true, nil
	}
	if startTimeout <= 0 {
		startTimeout = defaultProbeStart
	}
	timer := time.NewTimer(startTimeout)
	defer timer.Stop()
	for {
		select {
		case line, ok := <-lines:
			if !ok {
				lines = nil
				continue
			}
			wasStarted := started
			if ok, err := handle(line); ok {
				return err
			}
			if started && !wasStarted {
				timer.Reset(probeTimeout)
			}
		case <-exited:
			// What it wrote last may still be in the pipe.
			late := time.After(time.Second)
		drain:
			for lines != nil {
				select {
				case line, ok := <-lines:
					if !ok {
						break drain
					}
					if ok, err := handle(line); ok {
						return err
					}
				case <-late:
					break drain
				}
			}
			end()
			if signaled == unix.SIGSYS {
				return fmt.Errorf("%w: %v", denied, signaled)
			}
			how := "exited"
			if signaled != 0 {
				how = signaled.String()
			}
			return fmt.Errorf("probe of %s: %w: %s", call, errProbeEnded, how)
		case <-timer.C:
			if started {
				// Only the thread that made the call was ended, as by SECCOMP_RET_KILL_THREAD.
				return denied
			}
			return fmt.Errorf("probe of %s: %w", call, errProbeTimeout)
		}
	}
}

const (
	// cldKilled and cldDumped are the si_code of a child that a signal ended, without and with a core dump.
	cldKilled = 2
	cldDumped = 3
	// siginfoStatus is the offset of si_status in a siginfo_t for SIGCHLD: after si_signo, si_errno, si_code and
	// padding to 8 bytes come si_pid and si_uid.
	siginfoStatus = 24
)

// probeLandlock returns what probe "landlock" finds: the Landlock ABI, and why filesystem policies cannot be applied,
// without and with RestrictUnixSockets. err is why it could not find out.
func probeLandlock(startTimeout time.Duration) (abi int, fs, fsUnix error, err error) {
	var r landlockReport
	if err := probe("landlock", &r, startTimeout); err != nil {
		return 0, nil, nil, err
	}
	return r.ABI, r.Filesystem.decode(), r.FilesystemUnix.decode(), nil
}

// probeSeccomp returns what probe "seccomp" finds, see checkSeccomp.
func probeSeccomp(startTimeout time.Duration) error {
	var r *reportedError
	if err := probe("seccomp", &r, startTimeout); err != nil {
		return err
	}
	return r.decode()
}

// probeClone3 returns what probe "clone3" finds, see checkClone3.
func probeClone3(startTimeout time.Duration) error {
	var errno unix.Errno
	if err := probe("clone3", &errno, startTimeout); err != nil {
		return err
	}
	return clone3Error(errno)
}

// probeNetNamespace returns what probe "netns" finds, see checkNetNamespace.
func probeNetNamespace(startTimeout time.Duration) error {
	var r *reportedError
	if err := probe("netns", &r, startTimeout); err != nil {
		return err
	}
	return r.decode()
}

// checkNetNamespace makes the calls that this process makes for every worker of a network policy: it starts the worker
// in a network namespace of its own with clone, and enters that with setns to bring up its loopback interface with
// ioctl. A process of probe() may not have the capabilities for them, which this one has: a seccomp filter acts before
// the kernel checks them, so it only finds out if they end a process, and ignores EPERM, which checkNetNamespaceHere
// finds.
func checkNetNamespace() error {
	missing := func(err error) error {
		if errors.Is(err, unix.EPERM) {
			return nil
		}
		return err
	}
	if err := enterOwnNetNamespace(); missing(err) != nil {
		return err
	}
	if err := readFlags("lo"); missing(err) != nil {
		return err
	}
	return missing(startInNetNamespace())
}

// probeUnshare returns what probe "unshare" finds, see checkUnshare.
func probeUnshare(startTimeout time.Duration) error {
	var r *reportedError
	if err := probe("unshare", &r, startTimeout); err != nil {
		return err
	}
	return r.decode()
}

// checkUnshare makes a network namespace with unshare, as probing egress rules does in this process, and no other call
// that the probe of a network namespace makes. EPERM is ignored, as for checkNetNamespace. The thread stays in the
// namespace, and the process ends after.
func checkUnshare() error {
	runtime.LockOSThread()
	if err := unix.Unshare(unix.CLONE_NEWNET); err != nil && !errors.Is(err, unix.EPERM) {
		return fmt.Errorf("make a network namespace: %w", err)
	}
	return nil
}

// probeMount returns what probe "mount" finds for slirp4netns at slirp, see probeMountHere.
func probeMount(slirp string, startTimeout time.Duration) error {
	var r *reportedError
	if err := probe("mount", &r, startTimeout, slirp); err != nil {
		return err
	}
	return r.decode()
}

// IDs are the user and group IDs of an Identity.
type IDs struct{ UID, GID uint32 }

// parseIDs returns the IDs that a probe is given as "UID:GID", nil if it is not.
func parseIDs(arg string) *IDs {
	var ids IDs
	if _, err := fmt.Sscanf(arg, "%d:%d", &ids.UID, &ids.GID); err != nil {
		return nil
	}
	return &ids
}

// probeStart returns what probe "start" finds, see checkStart.
func probeStart(ids *IDs, startTimeout time.Duration) error {
	arg := ""
	if ids != nil {
		arg = fmt.Sprintf("%d:%d", ids.UID, ids.GID)
	}
	var r *reportedError
	if err := probe("start", &r, startTimeout, arg); err != nil {
		return err
	}
	return r.decode()
}

// checkStart starts processes as a jailed worker is started, with the calls that it makes before exec: setsid, and for
// an Identity of ids, setgroups, setgid, setuid and chdir. Without the capabilities of one, the calls fail before all
// are made, so they are also made with the IDs of this process and without setgroups, which needs none. EPERM, and
// EINVAL for IDs that its user namespace does not map, are ignored, as for checkNetNamespace: what this process can do
// is checked by checkStartHere. As those may keep a process from making the calls after them, each is also made here,
// failing for what it is given, which a seccomp filter that ends a process for it does not look at.
func checkStart(ids *IDs) error {
	cmds := []*exec.Cmd{startAsWorker(ids, false)}
	if ids != nil {
		cmds = append(cmds, startAsWorker(&IDs{UID: uint32(os.Getuid()), GID: uint32(os.Getgid())}, true))
	}
	for _, cmd := range cmds {
		switch err := startError(cmd.Start()); {
		case err == nil:
			// A process that a filter ended before exec looks started.
			if err := cmd.Wait(); endedBySIGSYS(err) {
				return errors.Permanent(fmt.Errorf("jails require setsid, and an Identity setgroups, setgid, setuid and "+
					"chdir, for calling which a process is ended before exec (a seccomp profile may deny it): %w", err))
			}
		case errors.Is(err, unix.ENOTDIR), errors.Is(err, unix.EPERM), errors.Is(err, unix.EINVAL):
		default:
			return fmt.Errorf("start a process as a jailed worker is started: %w", err)
		}
	}
	return makeStartCalls(ids != nil)
}

// makeStartCalls makes the calls that a jailed worker is started with, those of an Identity if identity, each failing or
// doing nothing: this process leads its process group, so it cannot make a session; -1 is not an ID, nor a number of
// groups; and it is in / after. It runs in a process of probe(), which ends if a filter ends it for one.
func makeStartCalls(identity bool) error {
	runtime.LockOSThread() // The thread may end, if a filter ends threads; the probe reports that.
	defer runtime.UnlockOSThread()
	unix.RawSyscall(unix.SYS_SETSID, 0, 0, 0)
	if !identity {
		return nil
	}
	none := ^uintptr(0)
	unix.RawSyscall(sysSetgroups, none, 0, 0)
	unix.RawSyscall(sysSetgid, none, 0, 0)
	unix.RawSyscall(sysSetuid, none, 0, 0)
	return os.Chdir("/")
}

// checkStartHere starts a process in this one as a jailed worker of an Identity of ids, if not nil, is started, after
// checkStart found that the calls do not end a process, to find a filter that denies one with EPERM, which a process of
// probe() cannot tell from lacking capabilities that this one has. ids must only be given if this process has the
// capabilities of an Identity, and its user namespace maps them.
func checkStartHere(ids *IDs) error {
	cmd := startAsWorker(ids, false)
	switch err := startError(cmd.Start()); {
	case err == nil:
		// A process that a filter ended before exec looks started.
		if err := cmd.Wait(); endedBySIGSYS(err) {
			return errors.Permanent(fmt.Errorf("jails require setsid, and an Identity setgroups, setgid, setuid and "+
				"chdir, for calling which a process is ended before exec (a seccomp profile may deny it): %w", err))
		}
		return nil
	case errors.Is(err, unix.ENOTDIR):
		return nil
	case temporary(err):
		return fmt.Errorf("start a process as a jailed worker is started: %w", err)
	default:
		return errors.Permanent(fmt.Errorf("jails require setsid, and an Identity setgroups, setgid, setuid and chdir, "+
			"before exec, one of which failed (a seccomp profile may deny it): %w", err))
	}
}

// startAsWorker returns a command that makes the calls that a jailed worker makes before exec, and those of an
// Identity of ids if not nil, without setgroups if noSetGroups. It ends when exec fails, as there is no program at its
// path.
func startAsWorker(ids *IDs, noSetGroups bool) *exec.Cmd {
	cmd := exec.Command("/dev/null/goproc-probe")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if ids != nil {
		// As a worker's: setgroups clears the supplementary groups.
		cmd.SysProcAttr.Credential = &syscall.Credential{Uid: ids.UID, Gid: ids.GID, NoSetGroups: noSetGroups}
		cmd.Dir = "/"
	}
	return cmd
}

// endedBySIGSYS reports if err is of a process that SIGSYS ended, as a seccomp filter does.
func endedBySIGSYS(err error) bool {
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		return false
	}
	ws, ok := exit.Sys().(syscall.WaitStatus)
	return ok && ws.Signaled() && ws.Signal() == syscall.SIGSYS
}

// checkNetNamespaceHere does in this process what it does for every worker of a network policy, after
// checkNetNamespace found that the calls do not end a process: it starts a process in a network namespace of its own,
// enters that and brings up its loopback interface. A seccomp filter may deny them with EPERM, as systemd's
// RestrictNamespaces= does, which a process of probe() cannot tell from lacking capabilities that this one has.
func checkNetNamespaceHere() error {
	r, w, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("check network namespace calls: %w", err)
	}
	defer w.Close()
	cmd := exec.Command(probeExe)
	cmd.Args = []string{os.Args[0]} // The name that Spawner.launch gives a worker.
	cmd.Env = append(os.Environ(), envHold+"=1")
	cmd.Stdin = r // It ends with this process, when stdin does.
	cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: unix.CLONE_NEWNET, Setpgid: true}
	err = startError(cmd.Start())
	r.Close()
	if err != nil {
		return fmt.Errorf("start a process in a network namespace: %w", err)
	}
	defer func() {
		unix.Kill(-cmd.Process.Pid, unix.SIGKILL) // With what the inits of the program started.
		cmd.Wait()
	}()
	ns, err := os.Open(fmt.Sprintf("/proc/%d/ns/net", cmd.Process.Pid))
	if err != nil {
		return fmt.Errorf("open network namespace of a process: %w", err)
	}
	defer ns.Close()
	return loopbackUp(ns)
}

// readFlags reads the flags of the interface name, with the calls that bringing it up makes.
func readFlags(name string) error {
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("read flags of %s: %w", name, err)
	}
	defer unix.Close(fd)
	ifr, err := unix.NewIfreq(name)
	if err != nil {
		return fmt.Errorf("read flags of %s: %w", name, err)
	}
	if err := unix.IoctlIfreq(fd, unix.SIOCGIFFLAGS, ifr); err != nil {
		return fmt.Errorf("read flags of %s: %w", name, err)
	}
	return nil
}

// enterOwnNetNamespace enters the network namespace of the calling thread, which it is in already.
func enterOwnNetNamespace() error {
	// A thread that a filter ended stays with this goroutine; one that is in another namespace, as it would be if a
	// test let the call do something else, is not used for others.
	runtime.LockOSThread()
	self, err := os.Open("/proc/thread-self/ns/net")
	if err != nil {
		runtime.UnlockOSThread()
		return err
	}
	defer self.Close()
	if err := unix.Setns(int(self.Fd()), unix.CLONE_NEWNET); err != nil {
		runtime.UnlockOSThread()
		return fmt.Errorf("enter a network namespace: %w", err)
	}
	runtime.UnlockOSThread()
	return nil
}

// startInNetNamespace starts a process in a network namespace of its own, as a worker of a network policy is, which
// ends when exec fails, as there is no program at the path.
func startInNetNamespace() error {
	cmd := exec.Command("/dev/null/goproc-probe")
	cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: unix.CLONE_NEWNET}
	switch err := startError(cmd.Start()); {
	case err == nil:
		cmd.Wait()
	case errors.Is(err, unix.ENOTDIR):
	default:
		return fmt.Errorf("start a process in a network namespace: %w", err)
	}
	return nil
}

// probeHost returns what probe "host" finds, see checkHost.
func probeHost(startTimeout time.Duration) error {
	var r *reportedError
	if err := probe("host", &r, startTimeout); err != nil {
		return err
	}
	return r.decode()
}

// checkHost makes the calls that detecting what the host supports, and checking a policy, make in this process, other
// than reading files: of its capabilities, of the ACL of its executable, and if it may write to a file, as for the
// cgroup of a Resources policy, or execute it, as for the helpers of egress rules in $PATH. Only running out of memory
// or descriptors is reported, as what they find is found by this process.
func checkHost() error {
	header := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var caps [2]unix.CapUserData
	errs := []error{unix.Capget(&header, &caps[0])}
	_, err := unix.Getxattr("/proc/self/exe", "system.posix_acl_access", nil)
	errs = append(errs, err)
	errs = append(errs, unix.Faccessat(unix.AT_FDCWD, "/", unix.W_OK, unix.AT_EACCESS))
	_, err = exec.LookPath("sh")
	errs = append(errs, err)
	for _, err := range errs {
		if err != nil && Exhausted(err) {
			return err
		}
	}
	return nil
}

// checkSeccomp checks that the kernel can filter system calls, and kill a process from a filter.
func checkSeccomp() error {
	action := uint32(unix.SECCOMP_RET_KILL_PROCESS)
	_, _, errno := unix.Syscall(unix.SYS_SECCOMP, unix.SECCOMP_GET_ACTION_AVAIL, 0, uintptr(unsafe.Pointer(&action)))
	if errno != 0 {
		return fmt.Errorf("jails require seccomp filters that can kill a process: %w", errno)
	}
	return nil
}

// checkClone3 reports why this process cannot start a process directly in a cgroup with clone3(CLONE_INTO_CGROUP)
// (Linux 5.7), as a seccomp profile of a container may deny clone3.
func checkClone3() error {
	return clone3Error(clone3Errno())
}

// clone3Errno returns why clone3(CLONE_INTO_CGROUP) fails, 0 if it does not. It names a descriptor that cannot be open,
// so that clone3 fails with EBADF where it is supported, without starting anything.
func clone3Errno() unix.Errno {
	// struct clone_args: flags, pidfd, child_tid, parent_tid, exit_signal, stack, stack_size, tls, set_tid, set_tid_size
	// and cgroup.
	var args [11]uint64
	args[0] = unix.CLONE_INTO_CGROUP
	args[10] = 1<<31 - 1 // More than the most descriptors a process can have.
	r, _, errno := unix.RawSyscall(unix.SYS_CLONE3, uintptr(unsafe.Pointer(&args)), unsafe.Sizeof(args), 0)
	switch {
	case errno == unix.EBADF:
		return 0
	case errno == 0 && r == 0:
		unix.RawSyscall(unix.SYS_EXIT_GROUP, 1, 0, 0) // Cannot happen; a child must not run on.
	}
	return errno
}

// clone3Error returns the error for errno from clone3Errno().
func clone3Error(errno unix.Errno) error {
	switch errno {
	case 0:
		return nil
	case unix.ENOSYS, unix.EPERM:
		return fmt.Errorf("cgroups need clone3, which this process may not call (a seccomp profile may deny it): %w", errno)
	}
	return fmt.Errorf("cgroups need clone3 with CLONE_INTO_CGROUP, which needs Linux 5.7 or later: %w", errno)
}
