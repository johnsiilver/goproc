package spawner

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	gosync "sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/call"
	"github.com/johnsiilver/goproc/internal/jailsetup"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
	"github.com/johnsiilver/goproc/jail"
	"golang.org/x/sys/unix"
)

func TestJailErrorIsRetryable(t *testing.T) {
	for _, test := range []struct {
		cause     error
		permanent bool
	}{{syscall.EMFILE, false}, {syscall.EAGAIN, false}, {syscall.EPERM, true}, {syscall.ENOSYS, true}, {syscall.E2BIG, true}} {
		err := jailError(t.Context(), jailsetup.LaunchError(test.cause))
		if !errors.IsType(err, errors.TypeSpawn) || !errors.Is(err, test.cause) || errors.Is(err, errors.ErrPermanent) != test.permanent {
			t.Errorf("jail setup: %v (cause %v), want Spawn with permanent=%v", err, test.cause, test.permanent)
		}
	}
}

func TestAbandonedSharedLeaseOnlyCountsWhileRunning(t *testing.T) {
	p := &process{sessions: 2, actors: 1, reservations: 1, calls: map[uint64]*lease{}}
	s := &Spawner{args: Args{Shared: 1, MaxConcurrent: 1}}
	l := &lease{s: s, p: p, id: 1, limited: true, reserved: true}
	p.calls[l.id] = l
	if _, err := s.beginCall(t.Context(), p, l.id); err != nil {
		t.Fatal(err)
	}
	l.Release(wire.OutcomeAbandoned)
	(&lease{s: s, p: p}).Release(wire.OutcomeAbandoned) // An unused lease does not count.
	if p.load() != 2 || p.unreservedLimited != 1 || p.retiring {
		t.Fatalf("abandoned running call: load=%d, limited=%d, retiring=%v", p.load(), p.unreservedLimited, p.retiring)
	}
	l.finishCall()
	if got := p.load(); got != 1 {
		t.Fatalf("load after the abandoned call returns = %d, want 1", got)
	}
	if p.unreservedLimited != 0 {
		t.Fatalf("limited executions after the abandoned call returns = %d, want 0", p.unreservedLimited)
	}
}

func TestSharedLeasesPreferWorkerWithoutAbandonedCalls(t *testing.T) {
	t.Parallel()

	impaired := &process{id: 1, orphaned: 1, orphanedLimited: 1, unreservedLimited: 1}
	healthy := &process{id: 2, actors: 2}
	pool := &sharedPool{procs: []*process{impaired, healthy}, changed: make(chan struct{})}
	s := &Spawner{args: Args{Shared: 2, MaxConcurrent: 1}, ctx: t.Context(), shared: map[string]*sharedPool{"": pool}}

	l, err := s.leaseShared(t.Context(), "", wire.Hello{Function: true, Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Release(wire.OutcomeDone)
	if l.Node() != healthy.id {
		t.Errorf("stream leased worker %d, want healthy worker %d", l.Node(), healthy.id)
	}
}

func TestSharedCapacityWaitDoesNotSpendReplacementTimeout(t *testing.T) {
	synctest.Test(t, testSharedCapacityWait)
}

func TestWaitEndedConfirmsActorAndDedicatedWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, shared := range []int{0, 1} {
			p := &process{id: 1, done: make(chan struct{})}
			addr := wire.Addr{Runtime: "runtime", Node: p.id, ID: 1}
			key := actorName{name: "actor"}
			s := &Spawner{
				runtimeID: addr.Runtime,
				args:      Args{Shared: shared},
				actors:    map[wire.Addr]actorRegistration{addr: {name: key.name}},
				names:     map[actorName]wire.Addr{key: addr},
				trees:     map[wire.Addr]*actorLifetime{addr: {removed: make(chan struct{}), done: make(chan struct{})}},
			}

			s.procs.Set(p.id, p)
			waited := make(chan error, 1)
			go func() { waited <- s.WaitEnded(t.Context(), addr) }()
			synctest.Wait()
			if len(waited) != 0 {
				t.Fatal("WaitEnded completed while the actor still had a name")
			}

			s.mu.Lock()
			s.removeActor(addr, s.actors[addr])
			s.mu.Unlock()
			if shared == 0 {
				synctest.Wait()
				if len(waited) != 0 {
					t.Fatal("WaitEnded completed before the dedicated worker exited")
				}
				close(p.done)
			}
			if err := <-waited; err != nil {
				t.Fatal(err)
			}
			if _, ok, err := s.lookup(t.Context(), "", key.name); ok || err != nil {
				t.Fatalf("name lookup after WaitEnded: present=%v, error=%v", ok, err)
			}
		}
	})
}

func TestWaitEndedAfterRegistrationRemovalStillWaitsForDedicatedWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &process{id: 1, done: make(chan struct{})}
		addr := wire.Addr{Runtime: "runtime", Node: p.id, ID: 1}
		s := &Spawner{runtimeID: addr.Runtime}
		s.procs.Set(p.id, p)
		waited := make(chan error, 1)
		go func() { waited <- s.WaitEnded(t.Context(), addr) }()
		synctest.Wait()
		if len(waited) != 0 {
			t.Fatal("WaitEnded completed before the dedicated worker exited")
		}
		close(p.done)
		if err := <-waited; err != nil {
			t.Fatal(err)
		}
	})
}

func testSharedCapacityWait(t *testing.T) {
	first := &process{id: 1, reservations: 1}
	pool := &sharedPool{procs: []*process{first}, changed: make(chan struct{})}
	s := &Spawner{
		args:   Args{Shared: 1, MaxConcurrent: 1, StartTimeout: 200 * time.Millisecond},
		ctx:    t.Context(),
		shared: map[string]*sharedPool{"": pool},
	}
	next := make(chan call.Lease, 1)
	failed := make(chan error, 1)
	go func() {
		l, err := s.LeaseCall(t.Context(), "", false, false)
		if err != nil {
			failed <- err
			return
		}
		next <- l
	}()
	synctest.Wait()
	time.Sleep(2 * s.args.StartTimeout)
	s.change(pool, func() { first.retiring = true })
	synctest.Wait()
	time.Sleep(20 * time.Millisecond)
	s.change(pool, func() { pool.procs = append(pool.procs, &process{id: 2}) })
	select {
	case l := <-next:
		defer l.Release(wire.OutcomeDone)
		if l.Node() != 2 {
			t.Fatalf("leased retired worker %d, want replacement worker 2", l.Node())
		}
	case err := <-failed:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("lease never returned")
	}
}

func TestEndedBeforeRegisterCannotResurrectActor(t *testing.T) {
	const runtimeID = "runtime"
	p := &process{id: 1, holders: map[uint64]int{1: 1}}
	s := &Spawner{
		runtimeID: runtimeID,
		trees:     map[wire.Addr]*actorLifetime{},
		actors:    map[wire.Addr]actorRegistration{},
		names:     map[actorName]wire.Addr{},
	}
	s.procs.Set(p.id, p)
	addr := wire.Addr{Runtime: runtimeID, Func: "actor", Msg: target.TypeFor[int](), Node: p.id, ID: 1}
	if err := s.register(t.Context(), p, wire.Registration{Addr: addr, Pending: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.ended(t.Context(), p, addr); err != nil {
		t.Fatal(err)
	}
	err := s.register(t.Context(), p, wire.Registration{Addr: addr, Name: "late"})
	if !errors.IsType(err, errors.TypeNoProc) {
		t.Fatalf("register after Ended = %v, want NoProc", err)
	}
	if len(s.actors) != 0 || len(s.trees) != 0 || len(p.pendingActors) != 0 {
		t.Fatal("late Register retained state for an actor that had ended")
	}
}

func TestRegistrationConflictConsumesReservation(t *testing.T) {
	p := &process{id: 1}
	s := &Spawner{
		runtimeID: "runtime",
		trees:     map[wire.Addr]*actorLifetime{},
		actors:    map[wire.Addr]actorRegistration{},
		names:     map[actorName]wire.Addr{},
	}
	s.procs.Set(p.id, p)
	ctx := t.Context()
	register := func(id uint64, name string) (wire.Registration, error) {
		a := wire.Addr{Runtime: s.runtimeID, Func: "actor", Msg: target.TypeFor[int](), Node: p.id, ID: id}
		if err := s.register(ctx, p, wire.Registration{Addr: a, Pending: true}); err != nil {
			t.Fatal(err)
		}
		reg := wire.Registration{Addr: a, Name: name}
		return reg, s.Register(ctx, reg)
	}
	first, err := register(1, "same")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register(ctx, first); err != nil {
		t.Fatalf("duplicate registration: %v", err)
	}
	rejected, err := register(2, "same")
	if !errors.IsType(err, errors.TypeNameTaken) {
		t.Fatalf("conflicting registration: %v", err)
	}
	if err := s.ended(ctx, p, rejected.Addr); err != nil {
		t.Fatal(err)
	}
	if len(p.pendingActors) != 0 || len(s.trees) != 1 {
		t.Fatal("failed registration left pending or lifetime state")
	}
	if err := s.Ended(ctx, first.Addr); err != nil {
		t.Fatal(err)
	}
	third, err := register(3, "same")
	if err != nil {
		t.Fatal(err)
	}
	if addr, ok, err := s.Lookup(ctx, "same", ""); err != nil || !ok || addr != third.Addr {
		t.Fatalf("lookup after reusing name = (%v, %v, %v)", addr, ok, err)
	}
}

func TestCloseWaitsAfterTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	s := &Spawner{ctx: ctx, cancel: cancel, dir: t.TempDir(), closeDone: make(chan struct{})}
	p := &process{launched: make(chan struct{}), done: make(chan struct{})}
	close(p.launched)
	p.reaped.Store(true)
	s.procs.Set(1, p)
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			close(p.done)
		}
		<-s.closeDone
	})
	for range 2 {
		wait, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		err := s.Close(wait)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close before worker cleanup: got %v, want DeadlineExceeded", err)
		}
	}
	close(p.done)
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(s.dir); !os.IsNotExist(err) {
		t.Fatalf("worker directory after Close: %v", err)
	}
}

// TestNewRejectsPolicyTooLargeForWorkers checks that New() refuses a policy that cannot be passed to a worker, rather than
// failing every launch with it.
func TestNewRejectsPolicyTooLargeForWorkers(t *testing.T) {
	rules := make([]jail.PathRule, 0, 10000)
	for i := range cap(rules) {
		rules = append(rules, jail.PathRule{Path: fmt.Sprintf("/srv/data/%08d", i), Access: jail.Read})
	}
	args := Args{
		Exe: target.Exe{Path: "exe", ID: "id"}, Codec: target.Type{Name: "codec"}, CancelGrace: time.Second, StartTimeout: time.Second,
		Jails: map[string]jail.Policy{"big": {Linux: jail.Linux{Filesystem: rules}}},
	}
	_, err := New(context.Background(), args)
	if !errors.IsType(err, errors.TypeBadArgs) || !strings.Contains(err.Error(), "too large") {
		t.Fatalf("New() with a policy of %d rules: got err == %v, want errors.TypeBadArgs saying it is too large", len(rules), err)
	}
}

// TestDetachedReleaseNeedsCommittedActor checks that a lease released as detached only leaves its process running for
// an actor that was committed. Otherwise nothing would ever end the process.
func TestDetachedReleaseNeedsCommittedActor(t *testing.T) {
	for _, committed := range []bool{false, true} {
		s := &Spawner{ctx: t.Context(), args: Args{CancelGrace: time.Millisecond, StartTimeout: time.Millisecond}}
		p := &process{launched: make(chan struct{}), done: make(chan struct{})}
		close(p.launched)
		close(p.done)
		p.reaped.Store(true)
		if committed {
			p.actorStart.Store(actorCommitted)
		}
		(&lease{s: s, p: p}).Release(wire.OutcomeDetached)
		want := uint32(actorAbandoned)
		if committed {
			want = actorCommitted
		}
		for deadline := time.Now().Add(time.Second); p.actorStart.Load() != want && time.Now().Before(deadline); {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(10 * time.Millisecond)
		if got := p.actorStart.Load(); got != want {
			t.Errorf("Release(OutcomeDetached) with committed %t: actor start is %d, want %d", committed, got, want)
		}
	}
}

// TestZombieGroupSignalIsNotAFailure checks that signaling the process group of a worker that exited, but was not reaped
// yet, is not reported as a failure. macOS answers that with EPERM, which used to be logged for every worker on Close.
func TestZombieGroupSignalIsNotAFailure(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Wait()
	if err := waitForExit(cmd.Process.Pid); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); groupSignalFailed(err) {
		t.Errorf("signaling the group of a worker that exited: got failure %v, want none", err)
	}
}

// TestJailedWorkersCannotStartUnboundedWorkers checks that a jailed worker cannot have the parent start any number of
// workers, as each costs the parent descriptors, memory and a thread, which no jail limits.
func TestJailedWorkersCannotStartUnboundedWorkers(t *testing.T) {
	s := &Spawner{ctx: t.Context(), args: Args{Jails: map[string]jail.Policy{"locked": {}}, StartTimeout: time.Second}}
	s.workers = map[string]int{"locked": maxJailedWorkers}
	from := &process{id: 1, jail: "locked"}
	_, err := s.lease(t.Context(), from, "locked", wire.Hello{})
	if !errors.IsType(err, errors.TypeSpawn) || errors.Is(err, errors.ErrPermanent) {
		t.Fatalf("lease() from a jailed worker with %d workers in its policy: got err == %v, want a temporary errors.TypeSpawn", maxJailedWorkers, err)
	}
	if s.workers["locked"] != maxJailedWorkers {
		t.Errorf("lease() that was refused: %d workers counted, want %d", s.workers["locked"], maxJailedWorkers)
	}
}

// TestJailedWorkersCannotDrainPrewarmed checks that a jailed worker cannot take prewarmed processes past the cap of its
// policy: each one it takes is replaced with a new process.
func TestJailedWorkersCannotDrainPrewarmed(t *testing.T) {
	s := &Spawner{
		ctx:  t.Context(),
		args: Args{Jails: map[string]jail.Policy{"locked": {}}, DefaultJail: "locked", StartTimeout: time.Second},
		idle: make(chan *process, 1),
	}
	s.workers = map[string]int{"locked": maxJailedWorkers}
	idle := &process{id: 2, jail: "locked"}
	s.idle <- idle
	from := &process{id: 1, jail: "locked"}
	if _, err := s.lease(t.Context(), from, "locked", wire.Hello{}); !errors.IsType(err, errors.TypeSpawn) {
		t.Fatalf("lease() of a prewarmed process from a jailed worker at the cap: got err == %v, want errors.TypeSpawn", err)
	}
	if len(s.idle) != 1 {
		t.Errorf("lease() that was refused took the prewarmed process")
	}
}

// TestJailedWorkersCannotStartUnboundedWorkersAcrossPolicies checks that jailed workers of all policies together cannot
// have the parent start more processes than it has threads for.
func TestJailedWorkersCannotStartUnboundedWorkersAcrossPolicies(t *testing.T) {
	jails := map[string]jail.Policy{}
	s := &Spawner{ctx: t.Context(), args: Args{Jails: jails, StartTimeout: time.Second}, workers: map[string]int{}}
	// Every policy is under its own cap.
	for left, i := maxAllJailedWorkers, 0; left > 0; i++ {
		name := fmt.Sprintf("p%d", i)
		jails[name] = jail.Policy{}
		s.workers[name] = min(left, maxJailedWorkers-1)
		left -= s.workers[name]
	}
	jails["last"] = jail.Policy{}
	from := &process{id: 1, jail: "last"}
	if _, err := s.lease(t.Context(), from, "last", wire.Hello{}); !errors.IsType(err, errors.TypeSpawn) {
		t.Fatalf("lease() from a jailed worker with %d workers in all policies: got err == %v, want errors.TypeSpawn", maxAllJailedWorkers, err)
	}
}

// TestLeasesFromWorkersAreNested checks that a worker cannot take the places that MaxConcurrent gives calls of this
// process: every call that a worker makes is made from a call or actor that it runs.
func TestLeasesFromWorkersAreNested(t *testing.T) {
	for _, jailName := range []string{"", "locked"} {
		got, err := workerLeaseRequest(&process{jail: jailName}, wire.Hello{Role: wire.RoleLease, Function: true})
		if err != nil {
			t.Fatal(err)
		}
		if !got.Nested || got.Jail != jailName {
			t.Errorf("workerLeaseRequest(jail %q): got %+v, want Nested and Jail %q", jailName, got, jailName)
		}
	}
	if _, err := workerLeaseRequest(&process{jail: "locked"}, wire.Hello{Role: wire.RoleLease, Jail: "other"}); err == nil {
		t.Errorf("workerLeaseRequest(another policy): got err == nil, want err != nil")
	}
}

// TestCallLeaseIDsAreNotGuessable checks that a caller of a shared worker cannot work out the lease of another caller
// of it from its own, and so start its call on the other's lease.
func TestCallLeaseIDsAreNotGuessable(t *testing.T) {
	p := &process{id: 1}
	pool := &sharedPool{procs: []*process{p}, changed: make(chan struct{})}
	s := &Spawner{args: Args{Shared: 1}, ctx: t.Context(), shared: map[string]*sharedPool{"": pool}}
	var ids []uint64
	for range 2 {
		l, err := s.leaseShared(t.Context(), "", wire.Hello{Function: true})
		if err != nil {
			t.Fatal(err)
		}
		defer l.Release(wire.OutcomeDone)
		ids = append(ids, l.ID())
	}
	if d := max(ids[0], ids[1]) - min(ids[0], ids[1]); d < 1<<32 {
		t.Errorf("leaseShared(): lease IDs %d and %d are close enough to guess one from the other", ids[0], ids[1])
	}
}

// stalledWriter blocks every write until the test ends, as a stdout that nobody reads does.
type stalledWriter struct{ t *testing.T }

func (w stalledWriter) Write(b []byte) (int, error) {
	<-w.t.Context().Done()
	return 0, io.ErrClosedPipe
}

// TestOutputDoesNotHoldReaping checks that a process whose output cannot be written where it goes is still reaped once it
// exits: cleanup after a worker, such as of its cgroup and actors, waits for that.
func TestOutputDoesNotHoldReaping(t *testing.T) {
	cmd := exec.Command("sh", "-c", "echo out; echo err >&2")
	out, err := pipeOutput(cmd, newPump(stalledWriter{t}), newPump(stalledWriter{t}))
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	out.started()
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	select {
	case err := <-waited:
		if err != nil {
			t.Errorf("Wait(): got err == %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Wait() of a process whose output is stalled did not return")
	}
	out.stop(0)
}

// failingWriter fails every write, as a stdout on a full disk does.
type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, syscall.ENOSPC }

// TestOutputKeepsDrainingAfterWriteErrors checks that a process can keep writing its output when where it goes fails:
// it would otherwise block once the pipe is full.
func TestOutputKeepsDrainingAfterWriteErrors(t *testing.T) {
	cmd := exec.Command("sh", "-c", "head -c 1000000 /dev/zero; head -c 1000000 /dev/zero >&2")
	out, err := pipeOutput(cmd, newPump(failingWriter{}), newPump(failingWriter{}))
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	out.started()
	defer out.stop(0)
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	select {
	case err := <-waited:
		if err != nil {
			t.Errorf("Wait(): got err == %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		cmd.Process.Kill()
		t.Fatal("a process whose output fails to be written blocked writing it")
	}
}

// TestOutputForwardingEndsWhenStopped checks that forwarding the output of a process ends once stopped, also while where
// it goes takes no more: what forwards it would otherwise stay for every process that ever wrote.
func TestOutputForwardingEndsWhenStopped(t *testing.T) {
	stalled := newPump(stalledWriter{t})
	cmd := exec.Command("sh", "-c", "head -c 4000000 /dev/zero")
	out, err := pipeOutput(cmd, stalled, stalled)
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	out.started()
	time.Sleep(100 * time.Millisecond) // Until the pump and the pipe are full.
	out.stop(0)
	ended := make(chan struct{})
	go func() {
		out.forwarding.Wait()
		close(ended)
	}()
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("forwarding output to a stalled destination did not end when stopped")
	}
	cmd.Wait()
}

// stdoutSet returns the pumps to the current stdout and stderr, if any.
func stdoutSet() *pumpSet {
	sharedPumps.mu.Lock()
	defer sharedPumps.mu.Unlock()
	return sharedPumps.sets[[2]*os.File{os.Stdout, os.Stderr}]
}

// waitNoSet waits until no pumps to the current stdout and stderr are kept.
func waitNoSet(t *testing.T) {
	t.Helper()
	for start := time.Now(); stdoutSet() != nil; time.Sleep(10 * time.Millisecond) {
		if time.Since(start) > 5*time.Second {
			t.Fatal("the pumps to stdout were kept after the processes writing to them ended")
		}
	}
}

// runForwarded runs sh -c script with its output forwarded by o, and waits for it to exit and for what it wrote to be
// handed to the pumps.
func runForwarded(t *testing.T, o *outputs, script string) {
	t.Helper()
	cmd := exec.Command("sh", "-c", script)
	p, err := o.pipe(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p.started()
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	p.forwarding.Wait()
}

// TestOutputsForwardAndClose checks that what workers write is forwarded to duplicates of stdout and stderr above
// descriptor 2, as Go ends the program with SIGPIPE for a write to a closed pipe on 1 and 2, such as when what reads
// stdout is gone, and that those are closed once the workers that wrote to them ended, before the Spawner closes: what
// reads stdout, such as the test of an example, would otherwise never see its end.
func TestOutputsForwardAndClose(t *testing.T) {
	var o outputs
	cmd := exec.Command("sleep", "0.2")
	p, err := o.pipe(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p.started()
	set := stdoutSet()
	if set == nil {
		t.Fatal("no pumps to stdout while a process forwards to them")
	}
	sharedPumps.mu.Lock() // Orders reading the descriptors before closing them.
	var files []*os.File
	for _, out := range set.outs {
		files = append(files, out.(*follower).file())
	}
	for i, f := range files {
		if f.Fd() <= 2 {
			t.Errorf("output %d is forwarded to descriptor %d, want one above 2", i, f.Fd())
		}
	}
	sharedPumps.mu.Unlock()
	cmd.Wait()
	waitNoSet(t)
	for i, f := range files {
		if f.Fd() != ^uintptr(0) {
			t.Errorf("output %d: descriptor %d is open after the process ended, want it closed", i, f.Fd())
		}
	}
	o.close(time.Second)
	if _, err := o.pipe(exec.Command("true")); err == nil {
		t.Errorf("pipe() after close(): got err == nil, want an error")
	}
}

// TestOutputsOfNilOrClosedStdout checks that workers start when stdout is nil or closed, with what they write discarded:
// it would otherwise fail every launch of a jailed worker, or end the program.
func TestOutputsOfNilOrClosedStdout(t *testing.T) {
	orig := os.Stdout
	t.Cleanup(func() { os.Stdout = orig })

	closed, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	w.Close()
	closed.Close()
	for _, stdout := range []*os.File{nil, closed} {
		os.Stdout = stdout
		var o outputs
		runForwarded(t, &o, "echo out; echo err >&2")
		waitNoSet(t)
		o.close(time.Second)
	}
}

// TestOutputsFollowStdout checks that what workers write goes to stdout as it was when they started, as it does for a
// process that inherits it.
func TestOutputsFollowStdout(t *testing.T) {
	orig := os.Stdout
	t.Cleanup(func() { os.Stdout = orig })

	for _, want := range []string{"first", "second"} {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		os.Stdout = w
		var o outputs
		runForwarded(t, &o, "echo "+want)
		waitNoSet(t)
		o.close(time.Second)
		w.Close()
		got, err := io.ReadAll(r) // Ends once the pumps closed their duplicates.
		r.Close()
		if err != nil || string(got) != want+"\n" {
			t.Errorf("stdout %s: got %q, %v, want %q", want, got, err, want+"\n")
		}
	}
}

// TestOutputsFollowRedirectedStdout checks that what workers write goes where the descriptor of stdout leads when it is
// written, also after it was made to lead elsewhere, as by dup2 onto it, while the pumps are kept by a worker that runs
// on: it goes there for processes that inherit it.
func TestOutputsFollowRedirectedStdout(t *testing.T) {
	orig := os.Stdout
	t.Cleanup(func() { os.Stdout = orig })
	first, firstW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, secondW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	os.Stdout = firstW

	var o outputs
	held, err := holdPumps()
	if err != nil {
		t.Fatal(err)
	}
	runForwarded(t, &o, "echo first")
	held.pumps[0].flush(time.Time{}) // Written before stdout is made to lead elsewhere.
	rc, err := firstW.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	rc.Control(func(fd uintptr) { err = unix.Dup2(int(secondW.Fd()), int(fd)) })
	if err != nil {
		t.Fatal(err)
	}
	secondW.Close()
	runForwarded(t, &o, "echo second")
	releasePumps(held)
	waitNoSet(t)
	o.close(time.Second)
	firstW.Close() // Leads to the second pipe now.

	for _, test := range []struct {
		r    *os.File
		want string
	}{{first, "first\n"}, {second, "second\n"}} {
		got, err := io.ReadAll(test.r) // Ends once the pumps closed their duplicates.
		if err != nil || string(got) != test.want {
			t.Errorf("pipe of %q: got %q, %v, want %q", strings.TrimSpace(test.want), got, err, test.want)
		}
	}
}

// pipeOutputs makes stdout and stderr, as what workers write is forwarded to, blocking pipes, as stdout usually is: closing
// one does not end a write that waits. It returns the reading end of each, in the order they were opened. opened, if not
// nil, is called each time.
func pipeOutputs(t *testing.T, opened func()) func() []*os.File {
	var (
		mu      gosync.Mutex
		readers []*os.File
	)
	orig := openOutputs
	openOutputs = func([2]*os.File) ([]*os.File, error) {
		if opened != nil {
			opened()
		}
		var files []*os.File
		for range 2 {
			var fds [2]int
			if err := syscall.Pipe(fds[:]); err != nil {
				return nil, err
			}
			mu.Lock()
			readers = append(readers, os.NewFile(uintptr(fds[0]), "r"))
			mu.Unlock()
			files = append(files, os.NewFile(uintptr(fds[1]), "w"))
		}
		return files, nil
	}
	t.Cleanup(func() {
		openOutputs = orig
		mu.Lock()
		for _, r := range readers {
			r.Close() // Unblocks the pumps.
		}
		mu.Unlock()
		sp := &sharedPumps
		sp.mu.Lock()
		defer sp.mu.Unlock()
		for key, set := range sp.sets {
			for _, p := range set.pumps {
				p.stop()
				<-p.done
			}
			for _, out := range set.outs {
				out.Close()
			}
			delete(sp.sets, key)
		}
	})
	return func() []*os.File {
		mu.Lock()
		defer mu.Unlock()
		return append([]*os.File(nil), readers...)
	}
}

// TestPumpsAreNotClosedWithOutputQueued checks that pumps that were held again while waiting to be closed are closed only
// once they wrote what they were sent then: it would otherwise be lost.
func TestPumpsAreNotClosedWithOutputQueued(t *testing.T) {
	readers := pipeOutputs(t, nil)
	never := make(chan struct{})

	a, err := holdPumps()
	if err != nil {
		t.Fatal(err)
	}
	a.pumps[1].send(make([]byte, 1<<20), never) // Holds up stderr until it is read.
	releasePumps(a)                             // What closes the pumps waits for stderr.
	time.Sleep(50 * time.Millisecond)

	b, err := holdPumps()
	if err != nil {
		t.Fatal(err)
	}
	if b != a {
		t.Fatal("the pumps were made again while still held up")
	}
	const want = 4 * pumpChunk
	for range want / pumpChunk {
		b.pumps[0].send(make([]byte, pumpChunk), never) // More than a pipe holds, so stdout is held up too.
	}
	releasePumps(b)

	stdout, stderr := readers()[0], readers()[1]
	go io.Copy(io.Discard, stderr)
	time.Sleep(200 * time.Millisecond) // What closes the pumps does so now, unless it waits for stdout too.
	n, _ := io.Copy(io.Discard, stdout)
	if n != want {
		t.Errorf("stdout got %d bytes, want %d", n, want)
	}
}

// TestOutputsDoNotKeepClosedPumps checks that a Spawner does not keep the pumps of every worker that ran one after
// another: each gets new ones once the previous ones closed, and a long-lived Runtime would grow without end.
func TestOutputsDoNotKeepClosedPumps(t *testing.T) {
	var o outputs
	defer o.close(time.Second)
	for range 20 {
		runForwarded(t, &o, "true")
		waitNoSet(t)
		// The pumps end after their set is let go of; pipe() keeps a set until then.
		o.mu.Lock()
		for set := range o.used {
			for _, p := range set.pumps {
				<-p.done
			}
		}
		o.mu.Unlock()
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if n := len(o.used); n > 1 {
		t.Errorf("outputs kept %d sets of pumps after 20 workers ran one after another, want at most 1", n)
	}
}

// TestFlushOfStoppedPumpReturns checks that flushing a pump that stopped does not wait for its deadline: closing would
// otherwise take the whole grace period for nothing.
func TestFlushOfStoppedPumpReturns(t *testing.T) {
	for range 200 {
		p := newPump(io.Discard)
		p.stop()
		<-p.done
		start := time.Now()
		p.flush(start.Add(5 * time.Second))
		if d := time.Since(start); d > time.Second {
			t.Fatalf("flush() of a stopped pump took %v", d)
		}
	}
}

// TestOutputsCloseWaitsForQueuedOutput checks that closing waits for what workers that already ended wrote to be
// written, up to the grace given: it would be lost when the program exits.
func TestOutputsCloseWaitsForQueuedOutput(t *testing.T) {
	readers := pipeOutputs(t, nil)
	var o outputs
	cmd := exec.Command("echo", "hello")
	p, err := o.pipe(cmd)
	if err != nil {
		t.Fatal(err)
	}
	stdoutSet().pumps[0].send(make([]byte, 1<<20), make(chan struct{})) // Holds up stdout until it is read.
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p.started()
	cmd.Wait()
	p.forwarding.Wait()

	var (
		mu  gosync.Mutex
		got []byte
	)
	go func() {
		time.Sleep(300 * time.Millisecond)
		b := make([]byte, 64<<10)
		for {
			n, err := readers()[0].Read(b)
			mu.Lock()
			got = append(got, b[:n]...)
			mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	start := time.Now()
	o.close(5 * time.Second)
	// What it wrote was written once in the pipe, which can be before it was read from there.
	if d := time.Since(start); d < 250*time.Millisecond {
		t.Errorf("close() returned after %v, before stdout took what an ended worker wrote", d)
	}
	for start := time.Now(); ; time.Sleep(10 * time.Millisecond) {
		mu.Lock()
		ok := bytes.HasSuffix(got, []byte("hello\n"))
		mu.Unlock()
		if ok {
			break
		}
		if time.Since(start) > 5*time.Second {
			t.Fatal("what an ended worker wrote was not written")
		}
	}
}

// TestDrainKeepsForwardingToSlowReader checks that what a worker that ended wrote is still forwarded after the time given
// to drain it, while where it goes keeps taking it, if slowly: it would be lost otherwise.
func TestDrainKeepsForwardingToSlowReader(t *testing.T) {
	readers := pipeOutputs(t, nil)
	var o outputs
	defer o.close(time.Second)
	const want = 1 << 20
	cmd := exec.Command("head", "-c", strconv.Itoa(want), "/dev/zero")
	p, err := o.pipe(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p.started()
	var got atomic.Int64
	go func() {
		b := make([]byte, 16<<10)
		for got.Load() < want {
			n, err := readers()[0].Read(b)
			got.Add(int64(n))
			if err != nil {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	p.drain(200 * time.Millisecond)
	for start := time.Now(); got.Load() < want && time.Since(start) < 10*time.Second; time.Sleep(50 * time.Millisecond) {
	}
	if n := got.Load(); n != want {
		t.Errorf("a slow reader got %d bytes of what an ended worker wrote, want %d", n, want)
	}
}

// TestStalledOutputsDoNotAccumulate checks that closing what forwards the output of workers, while where it goes takes
// no more, does not leave a goroutine and descriptors behind each time: a program would leak them for every Runtime it
// closes while nobody reads its stdout.
func TestStalledOutputsDoNotAccumulate(t *testing.T) {
	opened := 0
	pipeOutputs(t, func() { opened++ })

	before := runtime.NumGoroutine()
	for i := range 4 {
		var o outputs
		// Ended by the timeout, as writing blocks once the destination stalled. The first must write enough to stall it
		// before then, also on a busy host: else its destination is closed once it wrote everything, and another opened.
		timeout := 4 * time.Second
		if i == 0 {
			timeout = 20 * time.Second
		}
		ctx, cancel := context.WithTimeout(t.Context(), timeout)
		defer cancel()
		cmd := exec.CommandContext(ctx, "sh", "-c", "head -c 300000 /dev/zero")
		p, err := o.pipe(cmd)
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		p.started()
		cmd.Wait()
		start := time.Now()
		o.close(50 * time.Millisecond)
		if d := time.Since(start); d > 5*time.Second {
			t.Fatalf("close() %d: took %v with a stalled destination", i, d)
		}
	}
	time.Sleep(100 * time.Millisecond)
	if opened > 1 {
		t.Errorf("destinations were opened %d times, want once while the first ones are stalled", opened)
	}
	// The pumps of the stalled destination, and what waits for them to close them.
	if n := runtime.NumGoroutine() - before; n > 3 {
		t.Errorf("%d goroutines more after closing 4 outputs with a stalled destination, want at most 3", n)
	}
}

// TestStaleDrainTimerDoesNothing checks that a timer of drain() that fired while stop() set another, and so ran after,
// does not end forwarding before the time that stop() was given.
func TestStaleDrainTimerDoesNothing(t *testing.T) {
	cmd := exec.Command("sleep", "5")
	p, err := pipeOutput(cmd, newPump(io.Discard), newPump(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Process.Kill()
	p.started()
	p.drain(time.Hour)
	p.mu.Lock()
	stale := p.gen
	p.mu.Unlock()
	p.stop(time.Hour)
	p.expire(stale) // As the timer of drain() would, had it fired just before stop() stopped it.
	select {
	case <-p.done:
		t.Fatal("forwarding ended at a timer that stop() replaced")
	default:
	}
	p.stop(0)
	p.forwarding.Wait()
}
