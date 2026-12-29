package goproc

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/gostdlib/base/context"
	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/jail"
	"golang.org/x/sys/unix"
)

func jailedRead(_ context.Context, path string) (string, error) {
	// Force concurrent work onto different OS threads; restricting only Main's thread is not sufficient.
	const workers = 8
	errs := make(chan error, workers)
	locked := make(chan struct{})
	start := make(chan struct{})
	for range workers {
		go func() {
			runtime.LockOSThread()
			defer runtime.UnlockOSThread()
			locked <- struct{}{}
			<-start
			_, err := os.ReadFile(path)
			errs <- err
		}()
	}
	for range workers {
		<-locked
	}
	close(start)
	granted := 0
	for range workers {
		switch err := <-errs; {
		case errors.Is(err, os.ErrPermission):
		case err != nil:
			return "", err
		default:
			granted++
		}
	}
	switch granted {
	case 0:
		return "denied", nil
	case workers:
		return "granted", nil
	default:
		return "", fmt.Errorf("inconsistent file policy across worker threads: %d permitted, %d denied", granted, workers-granted)
	}
}

func jailedNested(ctx context.Context, path string) (string, error) {
	r := <-Go(ctx, jailedRead, path)
	return r.V, r.Err
}

type swapRequest struct {
	Dir    string // Writable; its "input" is readable.
	Secret string // Outside the policy.
}

// jailedSwap replaces the readable directory with a symlink to the directory of a secret, which it may as it can write
// in the directory above, and reports if a new worker under the same policy can then read the secret.
func jailedSwap(ctx context.Context, req swapRequest) (string, error) {
	input := filepath.Join(req.Dir, "input")
	if err := os.Rename(input, filepath.Join(req.Dir, "moved")); err != nil {
		return "", fmt.Errorf("rename the readable directory: %w", err)
	}
	if err := os.Symlink(filepath.Dir(req.Secret), input); err != nil {
		return "", fmt.Errorf("replace the readable directory with a symlink: %w", err)
	}
	r := <-Go(ctx, jailedRead, req.Secret)
	return r.V, r.Err
}

func jailedSwitch(ctx context.Context, name string) (bool, error) {
	r := <-Go(ctx, pidFn, struct{}{}, InJail(name))
	return errors.IsType(r.Err, errors.TypeBadArgs), nil
}

func spawnNamedJailActor(ctx context.Context, name string) (Pid[command], error) {
	return Spawn(ctx, workerFn, "", WithProcName(name))
}

func lookupJailActor(ctx context.Context, name string) (Pid[command], error) {
	return Lookup[command](ctx, name)
}

func stopJailActor(ctx context.Context, pid Pid[command]) (bool, error) {
	err := pid.Stop(ctx)
	return errors.IsType(err, errors.TypeBadArgs), nil
}

func TestJailRejectsZeroPolicy(t *testing.T) {
	ctx := context.Attach(t.Context())
	r, err := New(ctx, WithJails("empty", map[string]jail.Policy{"empty": {}}))
	if err == nil {
		r.Close(ctx)
		t.Fatal("New accepted a jail with no restrictions")
	}
	if !errors.IsType(err, errors.TypeBadArgs) {
		t.Fatalf("got %v, want bad arguments for an empty jail", err)
	}
}

func TestJailFilesystem(t *testing.T) {
	abi, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, 0, 0, unix.LANDLOCK_CREATE_RULESET_VERSION)
	if errno != 0 || abi < 6 {
		if os.Getenv("WORKER_JAIL_TEST_PRIVILEGED") != "" {
			t.Fatalf("Landlock ABI 6 is required, got %d: %v", abi, errno)
		}
		t.Skipf("Landlock ABI 6 is required, got %d: %v", abi, errno)
	}
	if abi < 8 {
		if _, _, errno := syscall.AllThreadsSyscall(unix.SYS_GETPID, 0, 0, 0); errno == unix.ENOTSUP {
			if os.Getenv("WORKER_JAIL_TEST_PRIVILEGED") != "" {
				t.Fatal("cgo-linked tests require Landlock ABI 8 or later; alternatively run with CGO_ENABLED=0")
			}
			t.Skip("cgo-linked tests require Landlock ABI 8 or later")
		}
	}
	file := filepath.Join(t.TempDir(), "readable")
	if err := os.WriteFile(file, []byte("hello"), 0600); err != nil {
		t.Fatal(err)
	}
	policies := map[string]jail.Policy{
		"deny":  {Linux: jail.Linux{Filesystem: []jail.PathRule{}}},
		"allow": {Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: file, Access: jail.Read}}}},
	}

	// The paths of rules are opened by New(), so a missing one fails it rather than every worker.
	invalid := map[string]jail.Policy{"invalid": {Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: file + "-missing", Access: jail.Read}}}}}
	if r, err := New(context.Attach(t.Context()), WithJails("", invalid)); !errors.IsType(err, errors.TypeBadArgs) || !strings.Contains(fmt.Sprint(err), "readable-missing") {
		if r != nil {
			r.Close(context.Background())
		}
		t.Fatalf("New() with a missing rule path: got err == %v, want errors.TypeBadArgs naming the path", err)
	}

	for _, mode := range []struct {
		name string
		opts []Option
	}{
		{"dedicated", []Option{WithPrewarm(1)}},
		{"shared", []Option{WithShared(1), WithMaxConcurrent(1)}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			ctx, _ := newRuntime(t, append(mode.opts, WithJails("deny", policies))...)
			want := func(name string, got string, err error, expected string) {
				t.Helper()
				if err != nil || got != expected {
					t.Fatalf("%s: got (%q, %v), want (%q, nil)", name, got, err, expected)
				}
			}
			d := <-Go(ctx, jailedRead, file)
			want("default", d.V, d.Err, "denied")
			a := <-Go(ctx, jailedRead, file, InJail("allow"))
			want("selected", a.V, a.Err, "granted")
			n := <-Go(ctx, jailedNested, file)
			want("nested", n.V, n.Err, "denied")
			n = <-Go(ctx, jailedNested, file, InJail("allow"))
			want("nested override", n.V, n.Err, "granted")
			if r := <-Go(ctx, jailedSwitch, "allow"); r.Err != nil || !r.V {
				t.Fatalf("nested policy change: got (%t, %v), want rejection", r.V, r.Err)
			}

			p1 := <-Go(ctx, pidFn, struct{}{})
			p2 := <-Go(ctx, pidFn, struct{}{}, InJail("allow"))
			p3 := <-Go(ctx, pidFn, struct{}{})
			if p1.Err != nil || p2.Err != nil || p3.Err != nil || p1.V == p2.V || (p1.V == p3.V) != (mode.name == "shared") {
				t.Fatalf("unexpected worker reuse: %+v, %+v, %+v", p1, p2, p3)
			}
			in := make(chan struct{}, 2)
			in <- struct{}{}
			in <- struct{}{}
			close(in)
			out := Stream(ctx, pidFn, in, InJail("allow"))
			first, second := <-out, <-out
			if _, more := <-out; more || first.Err != nil || second.Err != nil || first.V == 0 || first.V != second.V {
				t.Fatalf("stream did not stay on one worker: %+v, %+v", first, second)
			}

			if r := <-Go(ctx, pidFn, struct{}{}, InJail("unknown")); !errors.IsType(r.Err, errors.TypeBadArgs) {
				t.Fatalf("unknown policy: got %v, want bad arguments", r.Err)
			}
		})
	}
}

// TestJailPathsArePinned checks that a worker cannot widen the policy of the workers after it by replacing a path of a
// rule, here with a symlink to a directory that the policy does not allow.
func TestJailPathsArePinned(t *testing.T) {
	requirePrivilegedJailTest(t)
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "input"), 0755); err != nil {
		t.Fatal(err)
	}
	secret := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(secret, []byte("secret"), 0644); err != nil {
		t.Fatal(err)
	}
	policy := jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{
		{Path: dir, Access: jail.Write},
		{Path: filepath.Join(dir, "input"), Access: jail.Read},
	}}}
	ctx, _ := newRuntime(t, WithJails("swap", map[string]jail.Policy{"swap": policy}))
	if r := <-Go(ctx, jailedRead, secret); r.Err != nil || r.V != "denied" {
		t.Fatalf("read the secret: got (%q, %v), want denied", r.V, r.Err)
	}
	if r := <-Go(ctx, jailedSwap, swapRequest{Dir: dir, Secret: secret}); r.Err != nil || r.V != "denied" {
		t.Fatalf("read the secret after replacing a rule's path: got (%q, %v), want denied", r.V, r.Err)
	}
}

func TestJailPathnameUnixSocket(t *testing.T) {
	abi, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, 0, 0, unix.LANDLOCK_CREATE_RULESET_VERSION)
	if errno != 0 || abi < 9 {
		t.Skip("pathname Unix socket restrictions require Landlock ABI 9 or later")
	}
	path := filepath.Join(t.TempDir(), "peer.sock")
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	policies := map[string]jail.Policy{
		"deny": {Linux: jail.Linux{Filesystem: []jail.PathRule{}, RestrictUnixSockets: true}},
		"allow": {Linux: jail.Linux{
			Filesystem: []jail.PathRule{{Path: path, Access: jail.ConnectUnix}}, RestrictUnixSockets: true,
		}},
	}
	ctx, _ := newRuntime(t, WithJails("deny", policies))
	for _, name := range []string{"deny", "allow"} {
		r := <-Go(ctx, jailDial, jailDialRequest{"unix", path}, InJail(name))
		if r.Err != nil || r.V != (name == "allow") {
			t.Fatalf("%s Unix socket: got (%t, %v)", name, r.V, r.Err)
		}
	}
}

func TestJailActorNamesArePolicyScoped(t *testing.T) {
	// Test the actor namespace independently of Landlock availability; identity still applies a Linux jail.
	identity := requirePrivilegedJailTest(t)
	policies := map[string]jail.Policy{
		"a": {Linux: jail.Linux{Identity: identity}},
		"b": {Linux: jail.Linux{Identity: identity}},
	}
	ctx, _ := newRuntime(t, WithJails("a", policies))

	a := <-Go(ctx, spawnNamedJailActor, "shared-name", InJail("a"))
	if a.Err != nil {
		t.Fatal(a.Err)
	}
	b, err := Spawn(ctx, workerFn, "", WithProcName("shared-name"), WithSpawnJail("b"))
	if err != nil {
		t.Fatal(err)
	}
	if found, err := LookupInJail[command](ctx, "b", "shared-name"); err != nil || found != b {
		t.Fatalf("parent lookup in jail b: got (%v, %v), want (%v, nil)", found, err, b)
	}
	onlyB := <-Go(ctx, spawnNamedJailActor, "b-only", InJail("b"))
	if onlyB.Err != nil {
		t.Fatal(onlyB.Err)
	}
	t.Cleanup(func() {
		for _, pid := range []Pid[command]{a.V, b, onlyB.V} {
			if err := pid.Stop(context.WithoutCancel(ctx)); err != nil {
				t.Errorf("stop %s: %v", pid, err)
			}
		}
	})

	for _, test := range []struct {
		policy  string
		name    string
		want    Pid[command]
		missing bool
	}{
		{policy: "a", name: "shared-name", want: a.V},
		{policy: "b", name: "shared-name", want: b},
		{policy: "a", name: "b-only", missing: true},
		{policy: "b", name: "b-only", want: onlyB.V},
	} {
		r := <-Go(ctx, lookupJailActor, test.name, InJail(test.policy))
		switch {
		case test.missing && !errors.IsType(r.Err, errors.TypeNoProc):
			t.Errorf("Lookup(%q) in jail %q: got (%v, %v), want no process", test.name, test.policy, r.V, r.Err)
		case !test.missing && (r.Err != nil || r.V != test.want):
			t.Errorf("Lookup(%q) in jail %q: got (%v, %v), want (%v, nil)", test.name, test.policy, r.V, r.Err, test.want)
		}
	}
	stopped := <-Go(ctx, stopJailActor, b, InJail("a"))
	if stopped.Err != nil || !stopped.V || !isRunning(ctx, b) {
		t.Fatalf("cross-policy Stop: got (%t, %v), want a policy error and a running actor", stopped.V, stopped.Err)
	}
	if err := b.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	aLookup := <-Go(ctx, lookupJailActor, "shared-name", InJail("a"))
	bLookup := <-Go(ctx, lookupJailActor, "shared-name", InJail("b"))
	if aLookup.Err != nil || aLookup.V != a.V || !errors.IsType(bLookup.Err, errors.TypeNoProc) {
		t.Fatalf("ending jail b actor affected policy-scoped names: A=(%v, %v), B=(%v, %v)", aLookup.V, aLookup.Err, bLookup.V, bLookup.Err)
	}
}

func jailCredentials(ctx context.Context, marker string) (string, error) {
	groups, err := os.Getgroups()
	if err != nil {
		return "", err
	}
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	n := <-Go(ctx, doubleFn, 21)
	if n.Err != nil {
		return "", n.Err
	}
	return fmt.Sprintf("%d:%d %v %s %t %d", os.Geteuid(), os.Getegid(), groups, dir, os.Getenv(marker) != "", n.V), nil
}

func requirePrivilegedJailTest(t *testing.T) jail.Identity {
	t.Helper()
	if os.Getenv("WORKER_JAIL_TEST_PRIVILEGED") == "" {
		t.Skip("set WORKER_JAIL_TEST_PRIVILEGED=1 and run as root in a disposable Linux environment")
	}
	if os.Geteuid() != 0 && os.Getenv("WORKER_JAIL_TEST_NONROOT") == "" {
		t.Fatal("privileged jail tests require root, or WORKER_JAIL_TEST_NONROOT=1 with capabilities")
	}
	return jail.Identity{UID: 65534, GID: 65534}
}

func TestJailIdentity(t *testing.T) {
	identity := requirePrivilegedJailTest(t)
	const marker = "GOPROC_TEST_JAIL_ENV_MARKER"
	t.Setenv(marker, "present in parent")
	ctx, _ := newRuntime(t, WithJails("user", map[string]jail.Policy{"user": {Linux: jail.Linux{Identity: identity}}}))
	r := <-Go(ctx, jailCredentials, marker)
	if want := "65534:65534 [] / false 42"; r.Err != nil || r.V != want {
		t.Fatalf("jailed identity: got (%q, %v), want %q", r.V, r.Err, want)
	}
}

// envJailedParent makes the test binary act as a program whose jailed worker starts a process, and that then dies. See
// TestJailedParentDeath.
const envJailedParent = "GOPROC_TEST_JAILED_PARENT"

func init() { testPrograms[envJailedParent] = dyingJailedParent }

// dyingJailedParent runs jailStartSleeper in a jailed worker, and waits to be killed.
func dyingJailedParent() {
	ctx := context.Background()
	policy := jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: "/", Access: jail.Read | jail.Write | jail.Execute}}}}
	r, err := New(ctx, WithJails("own", map[string]jail.Policy{"own": policy}))
	if err != nil {
		panic(err)
	}
	Go(Attach(ctx, r), jailStartSleeper, os.Getenv(envJailedParent))
	select {}
}

// jailStartSleeper starts a process that outlasts the test, and writes the PIDs of the worker and of that process to
// file. It does not return.
func jailStartSleeper(ctx context.Context, file string) (struct{}, error) {
	cmd := exec.Command("sleep", "300")
	if err := cmd.Start(); err != nil {
		return struct{}{}, err
	}
	if err := os.WriteFile(file, fmt.Appendf(nil, "%d %d", os.Getpid(), cmd.Process.Pid), 0o600); err != nil {
		return struct{}{}, err
	}
	select {}
}

// TestJailedParentDeath checks that a jailed worker whose parent died ends, and with it what it started, which would
// otherwise run on with nobody to stop it.
func TestJailedParentDeath(t *testing.T) {
	requirePrivilegedJailTest(t)
	file := filepath.Join(t.TempDir(), "pids")
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), envJailedParent+"="+file)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
	})
	var worker, sleeper int
	eventually(t, "the worker to start a process", func() bool {
		b, err := os.ReadFile(file)
		if err != nil {
			return false
		}
		_, err = fmt.Sscan(string(b), &worker, &sleeper)
		return err == nil
	})
	if !alive(worker) || !alive(sleeper) {
		t.Fatalf("TestJailedParentDeath: worker %d or its process %d is not running before the parent dies", worker, sleeper)
	}
	cmd.Process.Kill()
	cmd.Wait()
	eventually(t, "the worker to end", func() bool { return !alive(worker) })
	eventually(t, "what the worker started to end", func() bool { return !alive(sleeper) })
}

// jailReopenOutputs opens /dev/stdout and /dev/stderr for writing, as programs that are given a path to write to do,
// and reports why it could not, "" if it could.
func jailReopenOutputs(context.Context, struct{}) (string, error) {
	var failed []string
	for _, path := range []string{"/dev/stdout", "/dev/stderr"} {
		f, err := os.OpenFile(path, os.O_WRONLY, 0)
		if err != nil {
			failed = append(failed, err.Error())
			continue
		}
		f.Close()
	}
	return strings.Join(failed, "; "), nil
}

// TestJailIdentityReopensOutputs checks that a worker of another user can open its stdout and stderr again by path: they
// are pipes that the parent made, which only their owner could open otherwise.
func TestJailIdentityReopensOutputs(t *testing.T) {
	identity := requirePrivilegedJailTest(t)
	ctx, _ := newRuntime(t, WithJails("user", map[string]jail.Policy{"user": {Linux: jail.Linux{Identity: identity}}}))
	r := <-Go(ctx, jailReopenOutputs, struct{}{})
	if r.Err != nil || r.V != "" {
		t.Errorf("Go(jailReopenOutputs): got (%q, %v), want both opened", r.V, r.Err)
	}
}

// jailCapabilities returns the capability lines of every thread of the worker, as capabilities belong to a thread.
func jailCapabilities(context.Context, struct{}) ([]string, error) {
	tasks, err := os.ReadDir("/proc/self/task")
	if err != nil {
		return nil, err
	}
	var caps []string
	for _, task := range tasks {
		b, err := os.ReadFile("/proc/self/task/" + task.Name() + "/status")
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		for line := range strings.Lines(string(b)) {
			if strings.HasPrefix(line, "Cap") && !strings.HasPrefix(line, "CapBnd") {
				caps = append(caps, "task "+task.Name()+" "+strings.TrimSpace(line))
			}
		}
	}
	return caps, nil
}

// TestJailIdentityDropsCapabilities checks that a worker with an identity has no capabilities, also when it was
// started by a process that is not root and has ambient ones, which the kernel would let it keep. Run the test binary
// that way too, for example with setpriv --reuid 1000 --ambient-caps +setuid,+setgid,+kill.
func TestJailIdentityDropsCapabilities(t *testing.T) {
	identity := requirePrivilegedJailTest(t)
	ctx, _ := newRuntime(t, WithJails("user", map[string]jail.Policy{"user": {Linux: jail.Linux{Identity: identity}}}))
	r := <-Go(ctx, jailCapabilities, struct{}{})
	if r.Err != nil {
		t.Fatalf("Go(jailCapabilities): got err == %s, want err == nil", r.Err)
	}
	for _, line := range r.V {
		if _, value, _ := strings.Cut(line, ":"); strings.Trim(strings.TrimSpace(value), "0") != "" {
			t.Errorf("jailed worker has capabilities: %s", line)
		}
	}
}

// jailExecCapabilities returns the capability lines of a program that the worker starts, which the kernel gives every
// capability if it runs as root, unless the worker locked that off.
func jailExecCapabilities(context.Context, struct{}) ([]string, error) {
	out, err := exec.Command("/bin/cat", "/proc/self/status").Output()
	if err != nil {
		return nil, err
	}
	var caps []string
	for line := range strings.Lines(string(out)) {
		if strings.HasPrefix(line, "Cap") && !strings.HasPrefix(line, "CapBnd") {
			caps = append(caps, strings.TrimSpace(line))
		}
	}
	return caps, nil
}

// TestRootJailWithoutIdentityDropsCapabilities checks that a jailed worker of a root parent without an Identity, which
// runs as root, has no capabilities, such as CAP_SYS_MODULE, that no Landlock rule or seccomp filter stops, and that a
// program it starts does not get them back.
func TestRootJailWithoutIdentityDropsCapabilities(t *testing.T) {
	requirePrivilegedJailTest(t)
	if os.Geteuid() != 0 {
		t.Skip("run as root")
	}
	policy := jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: "/", Access: jail.Read | jail.Execute}}}}
	ctx, _ := newRuntime(t, WithJails("root", map[string]jail.Policy{"root": policy}))
	for name, fn := range map[string]func(context.Context, struct{}) ([]string, error){"worker": jailCapabilities, "exec": jailExecCapabilities} {
		r := <-Go(ctx, fn, struct{}{})
		if r.Err != nil {
			t.Fatalf("Go(%s): got err == %s, want err == nil", name, r.Err)
		}
		for _, line := range r.V {
			if _, value, _ := strings.Cut(line, ":"); strings.Trim(strings.TrimSpace(value), "0") != "" {
				t.Errorf("%s of a root jailed worker has capabilities: %s", name, line)
			}
		}
	}
}

// jailSession returns the session of the worker and its process ID, and whether it can open its controlling terminal.
func jailSession(context.Context, struct{}) ([3]int, error) {
	sid, err := unix.Getsid(0)
	if err != nil {
		return [3]int{}, err
	}
	tty := 0
	if f, err := os.Open("/dev/tty"); err == nil {
		f.Close()
		tty = 1
	}
	return [3]int{sid, os.Getpid(), tty}, nil
}

// TestJailedWorkerHasNoTerminal checks that a jailed worker is in a session of its own, without the controlling terminal
// of the parent, into which it could otherwise push input with TIOCSTI for the parent's shell to run.
func TestJailedWorkerHasNoTerminal(t *testing.T) {
	requirePrivilegedJailTest(t)
	policy := jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: "/", Access: jail.Read | jail.Write}}}}
	ctx, _ := newRuntime(t, WithJails("own", map[string]jail.Policy{"own": policy}))
	r := <-Go(ctx, jailSession, struct{}{})
	if r.Err != nil {
		t.Fatalf("Go(jailSession): got err == %s, want err == nil", r.Err)
	}
	if r.V[0] != r.V[1] || r.V[2] != 0 {
		t.Errorf("jailed worker: got session %d, pid %d, terminal %v, want a session of its own and no terminal", r.V[0], r.V[1], r.V[2] == 1)
	}
}

// jailTouchParent tries to change the scheduling and limits of its parent, setting what they are, and of itself. It
// returns what each did, by name: "ok" or the error.
func jailTouchParent(context.Context, struct{}) (map[string]string, error) {
	got := map[string]string{}
	result := func(name string, err error) {
		got[name] = "ok"
		if err != nil {
			got[name] = err.Error()
		}
	}
	for _, pid := range []int{os.Getppid(), 0} {
		who := "parent"
		if pid == 0 {
			who = "self"
		}
		var limit unix.Rlimit
		result("prlimit "+who, unix.Prlimit(pid, unix.RLIMIT_CPU, nil, &limit))
		var set unix.CPUSet
		if err := unix.SchedGetaffinity(pid, &set); err != nil {
			return nil, err
		}
		result("sched_setaffinity "+who, unix.SchedSetaffinity(pid, &set))
		prio, err := unix.Getpriority(unix.PRIO_PROCESS, pid)
		if err != nil {
			return nil, err
		}
		result("setpriority "+who, unix.Setpriority(unix.PRIO_PROCESS, pid, 20-prio))
		_, _, errno := unix.Syscall(unix.SYS_SCHED_SETSCHEDULER, uintptr(pid), 0, uintptr(unsafe.Pointer(&[1]int32{})))
		if errno != 0 {
			result("sched_setscheduler "+who, errno)
		} else {
			result("sched_setscheduler "+who, nil)
		}
	}
	return got, nil
}

// TestJailedWorkerCannotChangeParentScheduling checks that a jailed worker, which may run as the user of the parent,
// cannot change the limits or the scheduling of other processes, such as lowering the CPU limit of the parent to end
// it. It still can its own.
func TestJailedWorkerCannotChangeParentScheduling(t *testing.T) {
	requirePrivilegedJailTest(t)
	policy := jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: "/", Access: jail.Read | jail.Write}}}}
	ctx, _ := newRuntime(t, WithJails("own", map[string]jail.Policy{"own": policy}))
	r := <-Go(ctx, jailTouchParent, struct{}{})
	if r.Err != nil {
		t.Fatalf("Go(jailTouchParent): got err == %s, want err == nil", r.Err)
	}
	for name, got := range r.V {
		want := "ok"
		if strings.HasSuffix(name, "parent") {
			want = unix.EPERM.Error()
		}
		if got != want {
			t.Errorf("jailed worker: %s: got %s, want %s", name, got, want)
		}
	}
}

// jailOpenFiles returns what the descriptors of the worker lead to.
func jailOpenFiles(context.Context, struct{}) ([]string, error) {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, e := range entries {
		if path, err := os.Readlink(filepath.Join("/proc/self/fd", e.Name())); err == nil {
			paths = append(paths, path)
		}
	}
	return paths, nil
}

// TestJailedWorkerDoesNotKeepInheritedFiles checks that a jailed worker closes the descriptors that it inherited by
// mistake, such as one that a C library of the parent opened without O_CLOEXEC, before it accepts work.
func TestJailedWorkerDoesNotKeepInheritedFiles(t *testing.T) {
	requirePrivilegedJailTest(t)
	path := filepath.Join(t.TempDir(), "leaked")
	fd, err := unix.Open(path, unix.O_CREAT|unix.O_RDWR, 0o600) // Without O_CLOEXEC.
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	// Out of the way of the descriptors that the worker is given, which would replace it.
	const leaked = 100
	if err := unix.Dup2(fd, leaked); err != nil {
		t.Fatal(err)
	}
	defer unix.Close(leaked)
	policy := jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: "/", Access: jail.Read | jail.Write}}}}
	ctx, _ := newRuntime(t, WithJails("own", map[string]jail.Policy{"own": policy}))
	r := <-Go(ctx, jailOpenFiles, struct{}{})
	if r.Err != nil {
		t.Fatalf("Go(jailOpenFiles): got err == %s, want err == nil", r.Err)
	}
	for _, p := range r.V {
		if p == path {
			t.Errorf("jailed worker kept the descriptor of %s that it inherited", path)
		}
	}
}

// jailNonblockingOutput makes the stdout and stderr of the worker non-blocking.
func jailNonblockingOutput(context.Context, struct{}) (bool, error) {
	for _, fd := range []int{1, 2} {
		if err := unix.SetNonblock(fd, true); err != nil {
			return false, err
		}
	}
	return true, nil
}

// TestJailedWorkerDoesNotShareOutput checks that a jailed worker does not write to the stdout and stderr of the parent
// directly. It would share their file descriptions, so it could, for example, make them non-blocking, and the writes of
// the parent fail.
func TestJailedWorkerDoesNotShareOutput(t *testing.T) {
	requirePrivilegedJailTest(t)
	flags := func(fd int) int {
		f, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	before := [2]int{flags(1), flags(2)}
	policy := jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: "/", Access: jail.Read | jail.Write}}}}
	ctx, _ := newRuntime(t, WithJails("own", map[string]jail.Policy{"own": policy}))
	if r := <-Go(ctx, jailNonblockingOutput, struct{}{}); r.Err != nil {
		t.Fatalf("Go(jailNonblockingOutput): got err == %s, want err == nil", r.Err)
	}
	for i, fd := range []int{1, 2} {
		if after := flags(fd); after != before[i] {
			t.Errorf("a jailed worker changed the flags of fd %d of the parent from %#x to %#x", fd, before[i], after)
			unix.FcntlInt(uintptr(fd), unix.F_SETFL, before[i])
		}
	}
}

// jailLeaveGroup starts processes that leave the process group of the worker, one in a session of its own and one in a
// group of its own, and returns the errors of starting them, "" for none.
func jailLeaveGroup(context.Context, struct{}) ([2]string, error) {
	var got [2]string
	for i, attr := range []*syscall.SysProcAttr{{Setsid: true}, {Setpgid: true}} {
		cmd := exec.Command("/bin/true")
		cmd.SysProcAttr = attr
		if err := cmd.Run(); err != nil {
			got[i] = err.Error()
		}
	}
	return got, nil
}

// TestJailedWorkerProcessesStayInItsGroup checks that what a jailed worker starts cannot leave its process group, as
// killing the group is how the parent ends all of it.
func TestJailedWorkerProcessesStayInItsGroup(t *testing.T) {
	requirePrivilegedJailTest(t)
	policy := jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: "/", Access: jail.Read | jail.Write | jail.Execute}}}}
	ctx, _ := newRuntime(t, WithJails("own", map[string]jail.Policy{"own": policy}))
	r := <-Go(ctx, jailLeaveGroup, struct{}{})
	if r.Err != nil {
		t.Fatalf("Go(jailLeaveGroup): got err == %s, want err == nil", r.Err)
	}
	for i, how := range []string{"session", "process group"} {
		if !strings.Contains(r.V[i], unix.EPERM.Error()) {
			t.Errorf("jailed worker started a process in a %s of its own: got %q, want %v", how, r.V[i], unix.EPERM)
		}
	}
}

// jailTimeout runs coreutils timeout with the arguments before a command that outlasts it, and returns its exit code.
func jailTimeout(_ context.Context, args []string) (int, error) {
	err := exec.Command("timeout", append(args, "0.2", "sleep", "5")...).Run()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return exit.ExitCode(), nil
	}
	return 0, err
}

// TestJailedWorkerSurvivesTimeoutCommand checks that a jailed worker survives running coreutils timeout, which signals
// its process group, with any signal, when the command outlasts it: as a worker cannot start a group of its own, that
// group would be the worker's.
func TestJailedWorkerSurvivesTimeoutCommand(t *testing.T) {
	requirePrivilegedJailTest(t)
	if _, err := exec.LookPath("timeout"); err != nil {
		t.Skip("no timeout command")
	}
	policy := jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: "/", Access: jail.Read | jail.Write | jail.Execute}}}}
	ctx, _ := newRuntime(t, WithJails("own", map[string]jail.Policy{"own": policy}))
	tests := [][]string{
		nil,
		{"-s", "KILL"},
		{"-s", "QUIT"},
		{"-k", "0.1", "-s", "0"}, // Signal 0 is ignored, so it kills after 0.1s.
	}
	for _, args := range tests {
		start := time.Now()
		r := <-Go(ctx, jailTimeout, args)
		// GNU timeout exits with 137 after SIGKILL, uutils with 124.
		if r.Err != nil || (r.V != 124 && r.V != 137) {
			t.Errorf("Go(jailTimeout, %q): got (%d, %v), want exit code 124 or 137", args, r.V, r.Err)
		}
		if d := time.Since(start); d > 3*time.Second {
			t.Errorf("Go(jailTimeout, %q): took %v, want timeout to have stopped its command", args, d)
		}
	}
}

// jailKillOwnGroup does what a worker does to end itself and what it started when its parent is gone.
func jailKillOwnGroup(_ context.Context, _ struct{}) (string, error) {
	err := syscall.Kill(-os.Getpid(), syscall.SIGKILL)
	return fmt.Sprintf("survived: %v", err), nil
}

// TestJailedWorkerCanEndItsGroup checks that a jailed worker, which may not signal its process group for what it runs,
// can still end it with SIGKILL, as it does when its parent is gone.
func TestJailedWorkerCanEndItsGroup(t *testing.T) {
	requirePrivilegedJailTest(t)
	policy := jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: "/", Access: jail.Read | jail.Write | jail.Execute}}}}
	ctx, _ := newRuntime(t, WithJails("own", map[string]jail.Policy{"own": policy}))
	r := <-Go(ctx, jailKillOwnGroup, struct{}{})
	if r.Err == nil {
		t.Errorf("Go(jailKillOwnGroup): got %q, want the worker to have died", r.V)
	}
}

// jailChangeMetadata changes the mode, times and an extended attribute of the file at path, and returns the errors, ""
// for none.
func jailChangeMetadata(_ context.Context, path string) ([3]string, error) {
	var got [3]string
	for i, err := range []error{
		os.Chmod(path, 0o777),
		os.Chtimes(path, time.Unix(1, 0), time.Unix(1, 0)),
		unix.Setxattr(path, "user.goproc", []byte("x"), 0),
	} {
		if err != nil {
			got[i] = err.Error()
		}
	}
	return got, nil
}

// TestJailedWorkerCannotChangeMetadataOutsideRules checks that a worker with filesystem rules cannot change the mode,
// times or extended attributes of a file that the rules do not let it write, which Landlock does not cover.
func TestJailedWorkerCannotChangeMetadataOutsideRules(t *testing.T) {
	requirePrivilegedJailTest(t)
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	policy := jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: "/", Access: jail.Read}}}}
	ctx, _ := newRuntime(t, WithJails("read", map[string]jail.Policy{"read": policy}))
	r := <-Go(ctx, jailChangeMetadata, path)
	if r.Err != nil {
		t.Fatalf("Go(jailChangeMetadata): got err == %s, want err == nil", r.Err)
	}
	for i, what := range []string{"mode", "times", "extended attribute"} {
		if !strings.Contains(r.V[i], unix.EPERM.Error()) {
			t.Errorf("jailed worker changing the %s of a file it may only read: got %q, want %v", what, r.V[i], unix.EPERM)
		}
	}
	if info, err := os.Stat(path); err == nil && info.Mode().Perm() != 0o600 {
		t.Errorf("jailed worker changed the mode of a file it may only read to %v", info.Mode().Perm())
	}
}

// jailProbeCalls makes calls that a jailed worker with filesystem rules must not be able to make, and one that it must,
// on the file at path, and returns what each did, by name: "ok" or the error.
func jailProbeCalls(_ context.Context, path string) (map[string]string, error) {
	got := map[string]string{}
	result := func(name string, errno syscall.Errno) {
		got[name] = "ok"
		if errno != 0 {
			got[name] = errno.Error()
		}
	}
	var params [120]byte // struct io_uring_params
	fd, _, errno := unix.Syscall(unix.SYS_IO_URING_SETUP, 1, uintptr(unsafe.Pointer(&params)), 0)
	if errno == 0 {
		unix.Close(int(fd))
	}
	result("io_uring_setup", errno)

	p, err := unix.BytePtrFromString(path)
	if err != nil {
		return nil, err
	}
	var attr [32]byte // struct file_attr
	atFDCWD := unix.AT_FDCWD
	_, _, errno = unix.Syscall6(unix.SYS_FILE_SETATTR, uintptr(atFDCWD), uintptr(unsafe.Pointer(p)), uintptr(unsafe.Pointer(&attr)), uintptr(len(attr)), 0, 0)
	result("file_setattr", errno)

	cmd := exec.Command("/bin/true")
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard // The policy does not let it write /dev/null.
	cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: unix.CLONE_PARENT}
	errno = 0
	if err := cmd.Run(); err != nil && !errors.As(err, &errno) {
		return nil, err
	}
	result("clone CLONE_PARENT", errno)

	buf := make([]byte, 8)
	local := []unix.Iovec{{Base: &buf[0], Len: 8}}
	remote := []unix.RemoteIovec{{Base: uintptr(unsafe.Pointer(&params[0])), Len: 8}}
	_, err = unix.ProcessVMReadv(os.Getpid(), local, remote, 0)
	errno = 0
	if err != nil && !errors.As(err, &errno) {
		return nil, err
	}
	result("process_vm_readv", errno)

	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	_, _, errno = unix.Syscall6(unix.SYS_UTIMENSAT, f.Fd(), 0, 0, 0, 0, 0) // futimens(fd, NULL)
	result("futimens", errno)
	return got, nil
}

// TestJailedWorkerCallsAreLimited checks calls that a jailed worker with filesystem rules must not be able to make: ones
// that change files by path that Landlock does not check, and ones that reach other processes. futimens(), which only
// changes a file that the worker opened, works.
func TestJailedWorkerCallsAreLimited(t *testing.T) {
	requirePrivilegedJailTest(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "file")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	policy := jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{
		{Path: "/", Access: jail.Read | jail.Execute},
		{Path: dir, Access: jail.Read | jail.Write},
	}}}
	ctx, _ := newRuntime(t, WithJails("probe", map[string]jail.Policy{"probe": policy}))
	r := <-Go(ctx, jailProbeCalls, path)
	if r.Err != nil {
		t.Fatalf("Go(jailProbeCalls): got err == %s, want err == nil", r.Err)
	}
	want := map[string]string{
		"io_uring_setup":     unix.EPERM.Error(),
		"file_setattr":       unix.EPERM.Error(),
		"clone CLONE_PARENT": unix.EPERM.Error(),
		"process_vm_readv":   unix.EPERM.Error(),
		"futimens":           "ok",
	}
	for name, w := range want {
		if got := r.V[name]; got != w {
			t.Errorf("jailed worker: %s: got %s, want %s", name, got, w)
		}
	}
}

// TestJailNetworkWorkerDropsAmbientCapabilities checks that a network-jailed worker of a parent that is not root, and has
// the ambient CAP_SYS_ADMIN and CAP_NET_ADMIN to make its network namespace, runs without the capabilities it inherits.
// Run the test binary that way, for example with setpriv --reuid 1000 --ambient-caps +sys_admin,+net_admin; as root it
// is skipped.
func TestJailNetworkWorkerDropsAmbientCapabilities(t *testing.T) {
	requirePrivilegedJailTest(t)
	if os.Geteuid() == 0 {
		t.Skip("run as a user that is not root, with ambient CAP_SYS_ADMIN and CAP_NET_ADMIN")
	}
	policy := jail.Policy{Linux: jail.Linux{Network: jail.Network{Egress: []jail.NetworkRule{}}}}
	ctx, _ := newRuntime(t, WithJails("offline", map[string]jail.Policy{"offline": policy}))
	r := <-Go(ctx, jailCapabilities, struct{}{})
	if r.Err != nil {
		t.Fatalf("Go(jailCapabilities): got err == %s, want err == nil", r.Err)
	}
	for _, line := range r.V {
		if _, value, _ := strings.Cut(line, ":"); strings.Trim(strings.TrimSpace(value), "0") != "" {
			t.Errorf("network-jailed worker has capabilities: %s", line)
		}
	}
}

// TestUnjailedWorkerKeepsCapabilities checks that a worker without a jail policy keeps the capabilities that it
// inherits, also when the Runtime has jail policies. Run the test binary as a user that is not root with an ambient
// capability, for example with setpriv --reuid 1000 --ambient-caps +sys_admin; as root it is skipped.
func TestUnjailedWorkerKeepsCapabilities(t *testing.T) {
	requirePrivilegedJailTest(t)
	if os.Geteuid() == 0 {
		t.Skip("run as a user that is not root, with an ambient capability")
	}
	policy := jail.Policy{Linux: jail.Linux{Network: jail.Network{Egress: []jail.NetworkRule{}}}}
	ctx, _ := newRuntime(t, WithJails("", map[string]jail.Policy{"offline": policy}))
	r := <-Go(ctx, jailCapabilities, struct{}{})
	if r.Err != nil {
		t.Fatalf("Go(jailCapabilities): got err == %s, want err == nil", r.Err)
	}
	for _, line := range r.V {
		if strings.Contains(line, "CapAmb:") {
			if _, value, _ := strings.Cut(line, "CapAmb:"); strings.Trim(strings.TrimSpace(value), "0") == "" {
				t.Errorf("unjailed worker lost its ambient capabilities: %s", line)
			}
		}
	}
}

func jailSleep(_ context.Context, d time.Duration) (struct{}, error) {
	time.Sleep(d)
	return struct{}{}, nil
}

// TestJailNetworkHelperIsNotInterrupted checks that slirp4netns, which connects a worker with egress rules, is not in
// the process group of the parent: Ctrl-C in a terminal would end it, and with it the worker, while the parent shuts
// down gracefully, as workers are not in that group either.
func TestJailNetworkHelperIsNotInterrupted(t *testing.T) {
	identity := requirePrivilegedJailTest(t)
	if os.Geteuid() != 0 {
		t.Skip("egress rules require root")
	}
	cidr := netip.MustParsePrefix("192.0.2.0/24")
	policy := jail.Policy{Linux: jail.Linux{Identity: identity, Network: jail.Network{Egress: []jail.NetworkRule{{CIDR: cidr, Protocol: jail.TCP, Port: 80}}}}}
	ctx, _ := newRuntime(t, WithJails("egress", map[string]jail.Policy{"egress": policy}))
	done := Go(ctx, jailSleep, 3*time.Second)

	found := false
	for start := time.Now(); !found && time.Since(start) < 2*time.Second; time.Sleep(50 * time.Millisecond) {
		procs, _ := os.ReadDir("/proc")
		for _, p := range procs {
			comm, err := os.ReadFile("/proc/" + p.Name() + "/comm")
			if err != nil || strings.TrimSpace(string(comm)) != "slirp4netns" {
				continue
			}
			pid, _ := strconv.Atoi(p.Name())
			if ppid := parentPID(t, pid); ppid != os.Getpid() {
				continue
			}
			found = true
			if pgid, err := syscall.Getpgid(pid); err != nil || pgid == syscall.Getpgrp() {
				t.Errorf("slirp4netns %d: process group %d, %v, want one other than the parent's %d", pid, pgid, err, syscall.Getpgrp())
			}
		}
	}
	if !found {
		t.Error("found no slirp4netns of this process while a worker with egress rules ran")
	}
	if r := <-done; r.Err != nil {
		t.Errorf("Go(jailSleep): got err == %s, want err == nil", r.Err)
	}
}

// parentPID returns the parent of process pid, or 0 if it is gone.
func parentPID(t *testing.T, pid int) int {
	t.Helper()
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0
	}
	// The command, in parentheses, can contain spaces.
	fields := strings.Fields(string(b[bytes.LastIndexByte(b, ')')+1:]))
	ppid, _ := strconv.Atoi(fields[1])
	return ppid
}

type jailDialRequest struct {
	Network string
	Address string
}

func jailDial(_ context.Context, req jailDialRequest) (bool, error) {
	c, err := net.DialTimeout(req.Network, req.Address, 400*time.Millisecond)
	if err != nil {
		return false, nil
	}
	defer c.Close()
	if req.Network == "udp4" {
		if err := c.SetDeadline(time.Now().Add(400 * time.Millisecond)); err != nil {
			return false, err
		}
		if _, err := c.Write([]byte{1}); err != nil {
			return false, nil
		}
		var reply [1]byte
		_, err := c.Read(reply[:])
		return err == nil && reply[0] == 1, nil
	}
	return true, nil
}

func jailDialIPv6(_ context.Context, addr string) (string, error) {
	// The first neighbor solicitation or SYN can be lost while slirp4netns starts, and the kernel tries again after 1s.
	c, err := net.DialTimeout("tcp6", addr, 5*time.Second)
	if err != nil {
		routes, _ := os.ReadFile("/proc/net/ipv6_route")
		addresses, _ := os.ReadFile("/proc/net/if_inet6")
		return "", fmt.Errorf("%w; IPv6 routes:\n%s\naddresses:\n%s", err, routes, addresses)
	}
	defer c.Close()
	return c.RemoteAddr().String(), nil
}

// jailUDPToClosedPort sends a datagram to addr, where nothing listens, and returns the error of reading the reply.
func jailUDPToClosedPort(_ context.Context, addr string) (string, error) {
	c, err := net.Dial("udp4", addr)
	if err != nil {
		return "", err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(2 * time.Second))
	var b [1]byte
	// The first datagram can be sent before slirp4netns learned where to, so try a few.
	for range 3 {
		if _, err := c.Write([]byte{1}); err != nil {
			return err.Error(), nil
		}
		if _, err := c.Read(b[:]); err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
			return err.Error(), nil
		}
	}
	return "no error", nil
}

// TestJailNetworkRelatedICMP checks that ICMP errors about an allowed connection reach the worker, such as that nothing
// listens on a UDP port, which a client would otherwise only learn of by timing out.
func TestJailNetworkRelatedICMP(t *testing.T) {
	identity := requirePrivilegedJailTest(t)
	if os.Geteuid() != 0 {
		t.Skip("egress rules require root")
	}
	local, err := netip.ParseAddr(os.Getenv("WORKER_JAIL_TEST_IPV4"))
	if err != nil || !local.Is4() || local.IsLoopback() {
		t.Fatal("set WORKER_JAIL_TEST_IPV4 to a non-loopback IPv4 address on the Linux test host")
	}
	closed, err := net.ListenUDP("udp4", net.UDPAddrFromAddrPort(netip.AddrPortFrom(local, 0)))
	if err != nil {
		t.Fatal(err)
	}
	port := closed.LocalAddr().(*net.UDPAddr).AddrPort().Port()
	closed.Close()
	rule := jail.NetworkRule{CIDR: netip.PrefixFrom(local, 32), Protocol: jail.UDP, Port: port}
	policy := jail.Policy{Linux: jail.Linux{Identity: identity, Network: jail.Network{Egress: []jail.NetworkRule{rule}}}}
	ctx, _ := newRuntime(t, WithJails("udp", map[string]jail.Policy{"udp": policy}))
	r := <-Go(ctx, jailUDPToClosedPort, netip.AddrPortFrom(local, port).String())
	if r.Err != nil || !strings.Contains(r.V, "connection refused") {
		t.Errorf("Go(jailUDPToClosedPort): got (%q, %v), want connection refused", r.V, r.Err)
	}
}

// jailLoopback reports why a worker cannot connect to itself over the loopback interface, "" if it can.
func jailLoopback(context.Context, struct{}) (string, error) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return fmt.Sprintf("listen: %v", err), nil
	}
	defer l.Close()
	go func() {
		if c, err := l.Accept(); err == nil {
			c.Write([]byte{1})
			c.Close()
		}
	}()
	c, err := net.DialTimeout("tcp4", l.Addr().String(), 2*time.Second)
	if err != nil {
		return fmt.Sprintf("dial: %v", err), nil
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(2 * time.Second))
	var b [1]byte
	if _, err := c.Read(b[:]); err != nil {
		return fmt.Sprintf("read: %v", err), nil
	}
	return "", nil
}

// TestJailNetworkLoopback checks that a worker in a network jail can use its own loopback interface, as programs that
// talk to a server they start do.
func TestJailNetworkLoopback(t *testing.T) {
	identity := requirePrivilegedJailTest(t)
	if os.Geteuid() != 0 {
		identity = jail.Identity{} // Root needs one for a network jail, others may not have the capabilities to use it.
	}
	policies := map[string]jail.Policy{
		"none": {Linux: jail.Linux{Identity: identity, Network: jail.Network{Egress: []jail.NetworkRule{}}}},
	}
	if os.Geteuid() == 0 {
		policies["egress"] = jail.Policy{Linux: jail.Linux{Identity: identity, Network: jail.Network{Egress: []jail.NetworkRule{
			{CIDR: netip.MustParsePrefix("192.0.2.0/24"), Protocol: jail.TCP, Port: 80},
		}}}}
	}
	ctx, _ := newRuntime(t, WithJails("none", policies))
	for name := range policies {
		r := <-Go(ctx, jailLoopback, struct{}{}, InJail(name))
		if r.Err != nil || r.V != "" {
			t.Errorf("TestJailNetworkLoopback(%s): got (%q, %v), want the worker to reach itself", name, r.V, r.Err)
		}
	}
}

func TestJailNetwork(t *testing.T) {
	identity := requirePrivilegedJailTest(t)
	local, err := netip.ParseAddr(os.Getenv("WORKER_JAIL_TEST_IPV4"))
	if err != nil || !local.Is4() || local.IsLoopback() {
		t.Fatal("set WORKER_JAIL_TEST_IPV4 to a non-loopback IPv4 address on the Linux test host")
	}
	listen := func() *net.TCPListener {
		t.Helper()
		l, err := net.ListenTCP("tcp4", net.TCPAddrFromAddrPort(netip.AddrPortFrom(local, 0)))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		return l
	}
	tcp, denied := listen(), listen()
	port := tcp.Addr().(*net.TCPAddr).AddrPort().Port()
	udp, err := net.ListenUDP("udp4", net.UDPAddrFromAddrPort(netip.AddrPortFrom(local, port)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { udp.Close() })
	go func() {
		var b [1]byte
		for {
			n, addr, err := udp.ReadFromUDP(b[:])
			if err != nil {
				return
			}
			udp.WriteToUDP(b[:n], addr)
		}
	}()
	cidr := netip.PrefixFrom(local, 32)
	policies := map[string]jail.Policy{
		"inherited": {Linux: jail.Linux{Identity: identity}},
		"none":      {Linux: jail.Linux{Identity: identity, Network: jail.Network{Egress: []jail.NetworkRule{}}}},
		"tcp-only":  {Linux: jail.Linux{Identity: identity, Network: jail.Network{Egress: []jail.NetworkRule{{CIDR: cidr, Protocol: jail.TCP, Port: port}}}}},
		"udp-only":  {Linux: jail.Linux{Identity: identity, Network: jail.Network{Egress: []jail.NetworkRule{{CIDR: cidr, Protocol: jail.UDP, Port: port}}}}},
		"wrong-ip": {Linux: jail.Linux{Identity: identity, Network: jail.Network{Egress: []jail.NetworkRule{
			{CIDR: netip.MustParsePrefix("192.0.2.0/24"), Protocol: jail.TCP, Port: port},
			{CIDR: netip.MustParsePrefix("2001:db8::/32"), Protocol: jail.UDP, Port: 53, LastPort: 54},
		}}}},
	}
	ctx, _ := newRuntime(t, WithShared(1), WithJails("none", policies))
	for _, test := range []struct {
		policy, network string
		addr            net.Addr
		want            bool
	}{
		{"inherited", "tcp4", tcp.Addr(), true},
		{"none", "tcp4", tcp.Addr(), false},
		{"tcp-only", "tcp4", tcp.Addr(), true},
		{"tcp-only", "tcp4", denied.Addr(), false},
		{"tcp-only", "udp4", udp.LocalAddr(), false},
		{"udp-only", "udp4", udp.LocalAddr(), true},
		{"udp-only", "tcp4", tcp.Addr(), false},
		{"wrong-ip", "tcp4", tcp.Addr(), false},
	} {
		r := <-Go(ctx, jailDial, jailDialRequest{test.network, test.addr.String()}, InJail(test.policy))
		if r.Err != nil || r.V != test.want {
			t.Errorf("%s to %s %s: got (%t, %v), want %t", test.policy, test.network, test.addr, r.V, r.Err, test.want)
		}
	}
}

func TestJailNetworkIPv6(t *testing.T) {
	identity := requirePrivilegedJailTest(t)
	ip := os.Getenv("WORKER_JAIL_TEST_IPV6")
	if ip == "" {
		t.Skip("set WORKER_JAIL_TEST_IPV6 to a non-loopback IPv6 address on the Linux test host")
	}
	local, err := netip.ParseAddr(ip)
	if err != nil || !local.Is6() || local.Is4In6() || local.IsLoopback() {
		t.Fatal("WORKER_JAIL_TEST_IPV6 is not a non-loopback IPv6 address")
	}
	l, err := net.ListenTCP("tcp6", net.TCPAddrFromAddrPort(netip.AddrPortFrom(local, 0)))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	port := l.Addr().(*net.TCPAddr).AddrPort().Port()
	ctx, _ := newRuntime(t, WithJails("v6", map[string]jail.Policy{
		"v6": {Linux: jail.Linux{Identity: identity, Network: jail.Network{Egress: []jail.NetworkRule{
			{CIDR: netip.PrefixFrom(local, 128), Protocol: jail.TCP, Port: port},
		}}}},
	}))
	r := <-Go(ctx, jailDialIPv6, l.Addr().String())
	if r.Err != nil || r.V != l.Addr().String() {
		t.Fatalf("allowed IPv6 egress: got (%q, %v)", r.V, r.Err)
	}
}

func TestJailResources(t *testing.T) {
	requirePrivilegedJailTest(t)
	parent := os.Getenv("WORKER_JAIL_TEST_CGROUP")
	if parent == "" {
		t.Fatal("set WORKER_JAIL_TEST_CGROUP to a delegated cgroup v2 with cpu, memory and pids controllers enabled")
	}
	policy := jail.Policy{Linux: jail.Linux{Resources: jail.Resources{
		Parent: parent, CPUQuota: 50 * time.Millisecond, MemoryMaxBytes: 128 << 20, Processes: 64,
	}}}
	ctx, _ := newRuntime(t, WithJails("limited", map[string]jail.Policy{"limited": policy}))
	in := make(chan struct{}, 1)
	in <- struct{}{}
	out := Stream(ctx, pidFn, in)
	r := <-out
	if r.Err != nil || r.V == 0 {
		close(in)
		t.Fatalf("start limited worker: %+v", r)
	}
	defer func() {
		close(in)
		for range out {
		}
	}()
	// The worker's cgroup is found under the parent rather than from its path, which is relative to the cgroup namespace
	// and the mount of the hierarchy, either of which can show only part of it.
	children, _ := filepath.Glob(filepath.Join(parent, "goproc-*"))
	dir := ""
	for _, c := range children {
		if b, err := os.ReadFile(filepath.Join(c, "cgroup.procs")); err == nil && slices.Contains(strings.Fields(string(b)), strconv.Itoa(r.V)) {
			dir = c
		}
	}
	if dir == "" {
		b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", r.V))
		t.Fatalf("worker is not in a cgroup under the delegated cgroup: %q", b)
	}
	for name, want := range map[string]string{"cpu.max": "50000 100000", "memory.max": "134217728", "pids.max": "64"} {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || strings.TrimSpace(string(b)) != want {
			t.Errorf("%s: got (%q, %v), want %q", name, b, err, want)
		}
	}
	t.Cleanup(func() {
		deadline := time.Now().Add(5 * time.Second)
		for {
			_, err := os.Stat(dir)
			if errors.Is(err, os.ErrNotExist) {
				break
			}
			if err != nil || time.Now().After(deadline) {
				t.Errorf("worker cgroup was not removed: %v", err)
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
}

func jailSessionKeyring(context.Context, struct{}) (string, error) {
	_, err := unix.KeyctlGetKeyringID(unix.KEY_SPEC_SESSION_KEYRING, false)
	return fmt.Sprint(err), nil
}

// TestJailedWorkerCannotUseKeyrings checks that a jailed worker cannot use the keys of the parent's session, which it
// inherits, or of its user.
func TestJailedWorkerCannotUseKeyrings(t *testing.T) {
	requirePrivilegedJailTest(t)
	if _, err := unix.KeyctlGetKeyringID(unix.KEY_SPEC_SESSION_KEYRING, true); err != nil {
		t.Skipf("no session keyring: %v", err)
	}
	ctx, _ := newRuntime(t, WithJails("keys", map[string]jail.Policy{
		"keys": {Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: "/", Access: jail.Read | jail.Execute}}}},
	}))
	r := <-Go(ctx, jailSessionKeyring, struct{}{})
	if r.Err != nil {
		t.Fatalf("Go(jailSessionKeyring): got err == %s, want err == nil", r.Err)
	}
	if r.V != unix.EPERM.Error() {
		t.Errorf("jailed worker: keyctl(KEYCTL_GET_KEYRING_ID): got %s, want %s", r.V, unix.EPERM)
	}
}

// envSIGSYSParent makes the test binary act as a program that a seccomp filter of its host ends for capset, which only
// a worker calls, to apply a jail. See TestJailedWorkerEndedByHostFilter.
const envSIGSYSParent = "GOPROC_TEST_SIGSYS_PARENT"

func init() { testPrograms[envSIGSYSParent] = sigsysParent }

func sigsysParent() {
	filter := []unix.SockFilter{
		{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, K: 0}, // seccomp_data.nr
		{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, K: unix.SYS_CAPSET, Jt: 0, Jf: 1},
		{Code: unix.BPF_RET | unix.BPF_K, K: unix.SECCOMP_RET_KILL_PROCESS},
		{Code: unix.BPF_RET | unix.BPF_K, K: unix.SECCOMP_RET_ALLOW},
	}
	prog := unix.SockFprog{Len: uint16(len(filter)), Filter: &filter[0]}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		panic(err)
	}
	if _, _, errno := unix.Syscall(unix.SYS_SECCOMP, unix.SECCOMP_SET_MODE_FILTER, unix.SECCOMP_FILTER_FLAG_TSYNC, uintptr(unsafe.Pointer(&prog))); errno != 0 {
		panic(errno)
	}
	ctx := context.Attach(context.Background())
	r, err := New(ctx, WithJails("deny", map[string]jail.Policy{"deny": {Linux: jail.Linux{Filesystem: []jail.PathRule{}}}}))
	if err != nil {
		fmt.Println("new:", err)
		os.Exit(0)
	}
	res := <-Go(Attach(ctx, r), pidFn, struct{}{})
	fmt.Println("go:", res.Err)
	r.Close(ctx)
	os.Exit(0)
}

// TestJailedWorkerEndedByHostFilter checks that a worker that a seccomp filter of the host ends while it applies its
// jail, for a call that New() does not probe, fails the call with an error that says so, and leaves the parent running.
func TestJailedWorkerEndedByHostFilter(t *testing.T) {
	abi, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, 0, 0, unix.LANDLOCK_CREATE_RULESET_VERSION)
	if errno != 0 || abi < 6 {
		t.Skipf("Landlock ABI 6 is required, got %d: %v", abi, errno)
	}
	if _, _, errno := syscall.AllThreadsSyscall(unix.SYS_GETPID, 0, 0, 0); abi < 8 && errno == unix.ENOTSUP {
		t.Skip("cgo-linked tests require Landlock ABI 8 or later")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), envSIGSYSParent+"=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("program under a filter that ends capset: %v: %s", err, out)
	}
	if !strings.Contains(string(out), "go: ") || !strings.Contains(string(out), "seccomp filter ended it") {
		t.Fatalf("program under a filter that ends capset: got %s, want the call to fail naming a seccomp filter", out)
	}
}
