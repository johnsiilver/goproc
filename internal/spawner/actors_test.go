package spawner

import (
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
)

// newRegistry returns a Spawner with only what actor registration uses, and a process in jail policy "locked".
func newRegistry(t *testing.T) (*Spawner, *process) {
	t.Helper()
	s := &Spawner{
		ctx:       t.Context(),
		runtimeID: "runtime",
		names:     map[actorName]wire.Addr{},
		actors:    map[wire.Addr]actorRegistration{},
		trees:     map[wire.Addr]*actorLifetime{},
		exits:     map[uint64]processExit{},
	}
	p := &process{id: 1, jail: "locked", done: make(chan struct{})}
	s.procs.Set(p.id, p)
	return s, p
}

// TestJailedRegistrationsAreBounded checks that a jailed worker cannot make the parent remember any number of actors,
// as it is the parent's memory.
func TestJailedRegistrationsAreBounded(t *testing.T) {
	s, p := newRegistry(t)
	p.holders = map[uint64]int{p.id: 1} // A shared worker that starts its own actors holds a lease of itself.
	ctx := t.Context()
	limited := false
	for id := uint64(1); id <= maxJailedActors+1; id++ {
		a := wire.Addr{Runtime: "runtime", Node: p.id, ID: id}
		if err := s.register(ctx, p, wire.Registration{Addr: a, Pending: true}); err != nil {
			limited = errors.IsType(err, errors.TypeSpawn) && !errors.Is(err, errors.ErrPermanent)
			break
		}
		if err := s.register(ctx, p, wire.Registration{Addr: a}); err != nil {
			t.Fatalf("register(%d): got err == %s, want err == nil", id, err)
		}
	}
	if !limited {
		t.Fatalf("a jailed worker registered more than %d actors", maxJailedActors)
	}

	// Forgetting the process removes all of them.
	s.forget(p)
	if len(s.actors) != 0 || len(s.trees) != 0 || len(p.registered) != 0 {
		t.Errorf("forget(): %d actors and %d lifetimes remain", len(s.actors), len(s.trees))
	}
}

// TestJailPolicyRegistrationsAreBounded checks that the workers of a jail policy together cannot make the parent
// remember any number of actors, as each can have maxJailedActors and a policy can have many workers.
func TestJailPolicyRegistrationsAreBounded(t *testing.T) {
	s, _ := newRegistry(t)
	ctx := t.Context()
	limited := false
	id := uint64(0)
	for node := uint64(10); !limited && id <= maxPolicyActors; node++ {
		p := &process{id: node, jail: "locked", done: make(chan struct{})}
		p.holders = map[uint64]int{p.id: 1}
		s.procs.Set(p.id, p)
		for range maxJailedActors {
			id++
			a := wire.Addr{Runtime: "runtime", Node: p.id, ID: id}
			if err := s.register(ctx, p, wire.Registration{Addr: a, Pending: true}); err != nil {
				limited = errors.IsType(err, errors.TypeSpawn) && !errors.Is(err, errors.ErrPermanent)
				break
			}
			if err := s.register(ctx, p, wire.Registration{Addr: a}); err != nil {
				t.Fatalf("register(%d): got err == %s, want err == nil", id, err)
			}
		}
	}
	if !limited {
		t.Fatalf("the workers of a jail policy registered more than %d actors", maxPolicyActors)
	}

	// Ending them frees the policy's count.
	for node := uint64(10); ; node++ {
		p, ok := s.procs.Get(node)
		if !ok {
			break
		}
		s.forget(p)
	}
	p := &process{id: 2, jail: "locked", done: make(chan struct{})}
	s.procs.Set(p.id, p)
	a := wire.Addr{Runtime: "runtime", Node: p.id, ID: id + 1}
	if err := s.register(ctx, p, wire.Registration{Addr: a, Pending: true}); err != nil {
		t.Errorf("register() after the policy's actors ended: got err == %s, want err == nil", err)
	}
}

// TestJailedOwnershipChainsAreBounded checks that a jailed worker cannot make the parent remember any number of actors
// that ended, but are kept as the owner of one that did not.
func TestJailedOwnershipChainsAreBounded(t *testing.T) {
	s, p := newRegistry(t)
	p.holders = map[uint64]int{p.id: 1} // A shared worker that starts its own actors holds a lease of itself.
	ctx := t.Context()
	var owner wire.Addr
	limited := false
	for id := uint64(1); id <= 3*maxJailedActors; id++ {
		a := wire.Addr{Runtime: "runtime", Node: p.id, ID: id}
		if err := s.register(ctx, p, wire.Registration{Addr: a, Pending: true}); err != nil {
			t.Fatalf("register(%d, pending): got err == %s, want err == nil", id, err)
		}
		if err := s.register(ctx, p, wire.Registration{Addr: a, Owner: owner}); err != nil {
			limited = errors.IsType(err, errors.TypeSpawn) && !errors.Is(err, errors.ErrPermanent)
			break
		}
		if owner != (wire.Addr{}) {
			if _, err := s.unregister(ctx, p, owner); err != nil {
				t.Fatalf("unregister(%d): got err == %s, want err == nil", id-1, err)
			}
		}
		owner = a
	}
	if !limited || len(s.trees) > maxJailedActors+1 {
		t.Fatalf("a jailed worker made the parent keep %d actor lifetimes, want at most %d", len(s.trees), maxJailedActors+1)
	}

	// Ending the last one releases all of them.
	if _, err := s.unregister(ctx, p, owner); err != nil {
		t.Fatalf("unregister(): got err == %s, want err == nil", err)
	}
	if len(s.trees) != 0 || s.owners["locked"] != 0 {
		t.Errorf("unregister() of the last actor: %d lifetimes and a count of %d remain", len(s.trees), s.owners["locked"])
	}
}

// TestJailedOwnersThatEndLaterAreBounded checks that jailed workers cannot make the parent keep more ended actors than
// the limit by giving live actors children first and ending them afterwards.
func TestJailedOwnersThatEndLaterAreBounded(t *testing.T) {
	s, first := newRegistry(t)
	ctx := t.Context()
	const perProcess = maxJailedActors / 2
	var owners []struct {
		p *process
		a wire.Addr
	}
	for n := uint64(1); len(owners) <= maxJailedActors; n++ {
		p := first
		if n > 1 {
			p = &process{id: n, jail: "locked", done: make(chan struct{})}
			s.procs.Set(p.id, p)
		}
		p.holders = map[uint64]int{p.id: 1}
		for i := uint64(0); i < perProcess; i++ {
			owner := wire.Addr{Runtime: "runtime", Node: p.id, ID: 2*i + 1}
			child := wire.Addr{Runtime: "runtime", Node: p.id, ID: 2*i + 2}
			if err := s.register(ctx, p, wire.Registration{Addr: owner, Pending: true}); err != nil {
				t.Fatalf("register(owner, pending): %s", err)
			}
			if err := s.register(ctx, p, wire.Registration{Addr: owner}); err != nil {
				t.Fatalf("register(owner): %s", err)
			}
			if err := s.register(ctx, p, wire.Registration{Addr: child, Pending: true}); err != nil {
				t.Fatalf("register(child, pending): %s", err)
			}
			if err := s.register(ctx, p, wire.Registration{Addr: child, Owner: owner}); err != nil {
				if !errors.IsType(err, errors.TypeSpawn) {
					t.Fatalf("register(child): got err == %s, want errors.TypeSpawn", err)
				}
				break
			}
			owners = append(owners, struct {
				p *process
				a wire.Addr
			}{p, owner})
		}
		if n > 4 {
			break
		}
	}
	for _, o := range owners {
		if _, err := s.unregister(ctx, o.p, o.a); err != nil {
			t.Fatalf("unregister(owner): %s", err)
		}
	}
	ended := 0
	for _, life := range s.trees {
		if life.ended {
			ended++
		}
	}
	if ended > maxJailedActors {
		t.Errorf("jailed workers made the parent keep %d actors that ended, want at most %d", ended, maxJailedActors)
	}
}

func TestRegistrationNamesAreBounded(t *testing.T) {
	s, p := newRegistry(t)
	ctx := t.Context()
	a := wire.Addr{Runtime: "runtime", Node: p.id, ID: 1}
	if err := s.register(ctx, p, wire.Registration{Addr: a, Pending: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.register(ctx, p, wire.Registration{Addr: a, Name: strings.Repeat("n", maxNameLen+1)}); !errors.IsType(err, errors.TypeBadArgs) {
		t.Fatalf("register() with a name of %d bytes: got err == %v, want errors.TypeBadArgs", maxNameLen+1, err)
	}
}

// TestRegistrationAddressesAreBounded checks that a worker cannot make the parent keep addresses of any size, as the
// strings in them are kept along with the registration.
func TestRegistrationAddressesAreBounded(t *testing.T) {
	long := strings.Repeat("x", maxSymbolLen+1)
	tests := []struct {
		name string
		addr wire.Addr
	}{
		{name: "function", addr: wire.Addr{Func: long}},
		{name: "message type", addr: wire.Addr{Msg: target.Type{Name: long}}},
	}
	for _, test := range tests {
		s, p := newRegistry(t)
		a := test.addr
		a.Runtime, a.Node, a.ID = "runtime", p.id, 1
		if err := s.register(t.Context(), p, wire.Registration{Addr: a, Pending: true}); !errors.IsType(err, errors.TypeBadArgs) {
			t.Errorf("register() with a %s name of %d bytes: got err == %v, want errors.TypeBadArgs", test.name, len(long), err)
		}
		if len(p.pendingActors) != 0 {
			t.Errorf("register() with a %s name of %d bytes: it is pending", test.name, len(long))
		}
	}
}

// TestKillActorIsLimitedToPolicy checks that a jailed worker can only have the process of an actor of its own policy
// killed.
func TestKillActorIsLimitedToPolicy(t *testing.T) {
	s, p := newRegistry(t)
	p.holders = map[uint64]int{p.id: 1} // A shared worker that starts its own actors holds a lease of itself.
	ctx := t.Context()
	a := wire.Addr{Runtime: "runtime", Node: p.id, ID: 1}
	if err := s.register(ctx, p, wire.Registration{Addr: a, Pending: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.register(ctx, p, wire.Registration{Addr: a}); err != nil {
		t.Fatal(err)
	}
	other := &process{id: 2, jail: "other"}
	if err := s.killActor(ctx, other, a); !errors.IsType(err, errors.TypeBadArgs) {
		t.Errorf("killActor() from another policy: got err == %v, want errors.TypeBadArgs", err)
	}
	if err := s.killActor(ctx, other, wire.Addr{Runtime: "runtime", Node: p.id, ID: 2}); err != nil {
		t.Errorf("killActor() of an actor that is not registered: got err == %v, want nil", err)
	}
}

// TestRegistrationRequiresLease checks that only a worker that leased the process of an actor can register the actor.
// Otherwise one could take over the actor that another caller is starting.
func TestRegistrationRequiresLease(t *testing.T) {
	s, p := newRegistry(t)
	ctx := t.Context()
	holder := &process{id: 2, jail: "locked"}
	other := &process{id: 3, jail: "locked"}
	p.holders = map[uint64]int{holder.id: 1}
	a := wire.Addr{Runtime: "runtime", Node: p.id, ID: 1}
	if err := s.register(ctx, p, wire.Registration{Addr: a, Pending: true}); err != nil {
		t.Fatal(err)
	}
	for _, caller := range []*process{other, p} {
		if err := s.register(ctx, caller, wire.Registration{Addr: a}); !errors.IsType(err, errors.TypeBadArgs) {
			t.Errorf("register() by worker %d without a lease: got err == %v, want errors.TypeBadArgs", caller.id, err)
		}
	}
	if err := s.register(ctx, holder, wire.Registration{Addr: a}); err != nil {
		t.Errorf("register() by the lease holder: got err == %v, want nil", err)
	}
}

// TestFunctionProcessCannotCommitActor checks that a process leased to run a function cannot turn itself into an actor,
// which would keep it from being killed when the call is canceled.
func TestFunctionProcessCannotCommitActor(t *testing.T) {
	s, p := newRegistry(t)
	ctx := t.Context()
	p.function = true
	a := wire.Addr{Runtime: "runtime", Node: p.id, ID: 1}
	if err := s.register(ctx, p, wire.Registration{Addr: a, Pending: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.register(ctx, nil, wire.Registration{Addr: a}); err != nil {
		t.Fatal(err)
	}
	if err := s.commitActor(ctx, p, a); err == nil {
		t.Error("commitActor() on a process leased for a function: got err == nil, want an error")
	}
}

// TestKillActorThatUnregisteredItself checks that an actor cannot escape Stop by removing its own registration: the
// process that it was committed to is still killed.
func TestKillActorThatUnregisteredItself(t *testing.T) {
	s, p := newRegistry(t)
	ctx := t.Context()
	cmd := exec.Command("sleep", "30")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	t.Cleanup(func() { cmd.Process.Kill() })
	p.cmd, p.launched = cmd, make(chan struct{})
	close(p.launched)

	a := wire.Addr{Runtime: "runtime", Node: p.id, ID: 1}
	if err := s.register(ctx, p, wire.Registration{Addr: a, Pending: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.register(ctx, nil, wire.Registration{Addr: a}); err != nil {
		t.Fatal(err)
	}
	if err := s.commitActor(ctx, p, a); err != nil {
		t.Fatal(err)
	}
	if _, err := s.unregister(ctx, p, a); err != nil {
		t.Fatal(err)
	}
	if err := s.killActor(ctx, nil, a); err != nil {
		t.Fatalf("killActor(): got err == %v, want nil", err)
	}
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		t.Fatal("killActor() of an actor that unregistered itself: its process is still running")
	}
}

// TestRouteRequiresLeaseToClaimWorker checks that a worker can only make another worker of its policy run a session or
// an actor through the parent if it holds a lease of that worker. Otherwise it could take over a worker that was leased
// by somebody else, before they claim it.
func TestRouteRequiresLeaseToClaimWorker(t *testing.T) {
	s, target := newRegistry(t)
	ctx := t.Context()
	holder := &process{id: 2, jail: "locked"}
	other := &process{id: 3, jail: "locked"}
	s.mu.Lock()
	target.holders = map[uint64]int{holder.id: 1}
	s.mu.Unlock()

	for _, role := range []wire.Role{wire.RoleSession, wire.RoleStart} {
		if err := s.routeAllowed(ctx, holder, target, role); err != nil {
			t.Errorf("routeAllowed(%v) from the lease holder: got err == %v, want nil", role, err)
		}
		if err := s.routeAllowed(ctx, other, target, role); !errors.IsType(err, errors.TypeBadArgs) {
			t.Errorf("routeAllowed(%v) from a worker without a lease: got err == %v, want errors.TypeBadArgs", role, err)
		}
	}
	// Streams to actors and replies need no lease.
	for _, role := range []wire.Role{wire.RoleDeliver, wire.RoleMonitor, wire.RoleLink, wire.RoleReply} {
		if err := s.routeAllowed(ctx, other, target, role); err != nil {
			t.Errorf("routeAllowed(%v): got err == %v, want nil", role, err)
		}
	}
	if err := s.routeAllowed(ctx, other, target, wire.Role(250)); err == nil {
		t.Errorf("routeAllowed() of an unknown role: got err == nil, want an error")
	}
}

// TestPendingRegistrationIsBoundToLease checks that an actor that a shared process is starting can only be registered
// with the lease that it is started with: another holder of the process could otherwise take it over.
func TestPendingRegistrationIsBoundToLease(t *testing.T) {
	s, p := newRegistry(t)
	ctx := t.Context()
	starter := &process{id: 2, jail: "locked"}
	other := &process{id: 3, jail: "locked"}
	p.holders = map[uint64]int{starter.id: 1, other.id: 1}
	a := wire.Addr{Runtime: "runtime", Node: p.id, ID: 1}
	if err := s.register(ctx, p, wire.Registration{Addr: a, Pending: true, Lease: 7}); err != nil {
		t.Fatal(err)
	}
	for _, lease := range []uint64{0, 8} {
		if err := s.register(ctx, other, wire.Registration{Addr: a, Lease: lease}); !errors.IsType(err, errors.TypeBadArgs) {
			t.Errorf("register() with lease %d instead of the one of the start: got err == %v, want errors.TypeBadArgs", lease, err)
		}
	}
	if err := s.register(ctx, starter, wire.Registration{Addr: a, Lease: 7}); err != nil {
		t.Errorf("register() with the lease of the start: got err == %v, want nil", err)
	}
}

// TestOwnedActorIsKilledAfterOwnerEnds checks that the dedicated process of an actor whose owner ended is killed if the
// actor does not end by itself in time: one that ignores the end of its owner would otherwise keep WaitTree() of the
// owner, and a supervisor that waits for it, waiting forever.
func TestOwnedActorIsKilledAfterOwnerEnds(t *testing.T) {
	s, p := newRegistry(t)
	ctx := t.Context()
	s.ctx = ctx
	s.args = Args{CancelGrace: 50 * time.Millisecond, StartTimeout: 50 * time.Millisecond}
	q := &process{id: 2, jail: "locked", done: make(chan struct{}), holders: map[uint64]int{p.id: 1}}
	s.procs.Set(q.id, q)
	cmd := exec.Command("sleep", "30")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	t.Cleanup(func() { cmd.Process.Kill() })
	q.cmd, q.launched = cmd, make(chan struct{})
	close(q.launched)

	owner := wire.Addr{Runtime: "runtime", Node: p.id, ID: 1}
	child := wire.Addr{Runtime: "runtime", Node: q.id, ID: 2}
	if err := s.register(ctx, p, wire.Registration{Addr: owner, Pending: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.register(ctx, nil, wire.Registration{Addr: owner}); err != nil {
		t.Fatal(err)
	}
	if err := s.register(ctx, q, wire.Registration{Addr: child, Pending: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.register(ctx, p, wire.Registration{Addr: child, Owner: owner}); err != nil {
		t.Fatal(err)
	}
	if err := s.commitActor(ctx, q, child); err != nil {
		t.Fatal(err)
	}
	if err := s.ended(ctx, p, owner); err != nil {
		t.Fatal(err)
	}
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		t.Fatal("the process of an owned actor that ignores the end of its owner is still running")
	}
}

// TestExitsAreRememberedPerPolicy checks that the processes of one jail policy cannot make the parent forget how those
// of another exited, by ending many.
func TestExitsAreRememberedPerPolicy(t *testing.T) {
	s, p := newRegistry(t)
	p.jail, p.exit = "other", "exit status 3"
	s.forget(p)
	for id := uint64(2); id < 2+2*maxExits; id++ {
		q := &process{id: id, jail: "locked", done: make(chan struct{})}
		s.procs.Set(id, q)
		s.forget(q)
	}
	if exit, err := s.exitOf(t.Context(), nil, p.id); err != nil || exit != "exit status 3" {
		t.Errorf("exitOf() after another policy's processes ended: got (%q, %v), want the exit", exit, err)
	}
	if len(s.exits) > 2*maxExits {
		t.Errorf("the parent remembers %d exits, want at most %d per policy", len(s.exits), maxExits)
	}
}

// sleeper gives p a process that runs until it is killed, and returns what receives once it exits.
func sleeper(t *testing.T, p *process) <-chan error {
	t.Helper()
	cmd := exec.Command("sleep", "30")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	t.Cleanup(func() { cmd.Process.Kill() })
	p.cmd, p.launched = cmd, make(chan struct{})
	close(p.launched)
	return exited
}

// TestDedicatedProcessOfUnregisteredActorIsKilled checks that the dedicated process of an actor that removed its own
// registration is killed if it does not exit: as nothing owns or names it any more, it could otherwise keep running
// after an owner ended, or after the caller stopped it.
func TestDedicatedProcessOfUnregisteredActorIsKilled(t *testing.T) {
	s, p := newRegistry(t)
	ctx := t.Context()
	s.args = Args{CancelGrace: 50 * time.Millisecond, StartTimeout: 50 * time.Millisecond}
	exited := sleeper(t, p)

	a := wire.Addr{Runtime: "runtime", Node: p.id, ID: 1}
	if err := s.register(ctx, p, wire.Registration{Addr: a, Pending: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.register(ctx, nil, wire.Registration{Addr: a}); err != nil {
		t.Fatal(err)
	}
	if err := s.commitActor(ctx, p, a); err != nil {
		t.Fatal(err)
	}
	if err := s.ended(ctx, p, a); err != nil {
		t.Fatal(err)
	}
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		t.Fatal("the dedicated process of an actor that unregistered itself is still running")
	}
}

// TestOwnedTreeIsKilledAtOnce checks that when an owner ends, the processes of all the actors under it that do not end
// are killed after one grace period, rather than one level of the tree after another.
func TestOwnedTreeIsKilledAtOnce(t *testing.T) {
	s, p := newRegistry(t)
	ctx := t.Context()
	s.args = Args{CancelGrace: 50 * time.Millisecond, StartTimeout: 50 * time.Millisecond}
	child := &process{id: 2, jail: "locked", done: make(chan struct{}), holders: map[uint64]int{p.id: 1}}
	grandchild := &process{id: 3, jail: "locked", done: make(chan struct{}), holders: map[uint64]int{child.id: 1}}
	s.procs.Set(child.id, child)
	s.procs.Set(grandchild.id, grandchild)
	childExited, grandchildExited := sleeper(t, child), sleeper(t, grandchild)

	owner := wire.Addr{Runtime: "runtime", Node: p.id, ID: 1}
	if err := s.register(ctx, p, wire.Registration{Addr: owner, Pending: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.register(ctx, nil, wire.Registration{Addr: owner}); err != nil {
		t.Fatal(err)
	}
	prev, prevProc := owner, p
	for i, q := range []*process{child, grandchild} {
		a := wire.Addr{Runtime: "runtime", Node: q.id, ID: uint64(i + 2)}
		if err := s.register(ctx, q, wire.Registration{Addr: a, Pending: true}); err != nil {
			t.Fatal(err)
		}
		if err := s.register(ctx, prevProc, wire.Registration{Addr: a, Owner: prev}); err != nil {
			t.Fatal(err)
		}
		if err := s.commitActor(ctx, q, a); err != nil {
			t.Fatal(err)
		}
		prev, prevProc = a, q
	}
	if err := s.ended(ctx, p, owner); err != nil {
		t.Fatal(err)
	}
	// Nothing tells the Spawner that the child's process ended, as forget() would: only the owner's end can.
	for name, exited := range map[string]<-chan error{"child": childExited, "grandchild": grandchildExited} {
		select {
		case <-exited:
		case <-time.After(5 * time.Second):
			t.Fatalf("the process of the %s of an owner that ended is still running", name)
		}
	}
}

// TestOwnedTreeIsSweptOnce checks that a tree of owners that end, one after another from the top, has its processes
// killed by one sweep of the tree from the top, rather than one for each owner, which would take time and memory
// quadratic in the depth of the tree. In shared mode nothing is killed this way, so nothing is swept.
func TestOwnedTreeIsSweptOnce(t *testing.T) {
	for _, test := range []struct {
		name   string
		shared int
		want   int
	}{
		{name: "dedicated", want: 1},
		{name: "shared", shared: 1, want: 0},
	} {
		s, _ := newRegistry(t)
		ctx := t.Context()
		s.args = Args{CancelGrace: time.Hour, Shared: test.shared}
		const depth = 50
		var chain []wire.Addr
		var procs []*process
		for i := range depth {
			q := &process{id: uint64(10 + i), jail: "locked", done: make(chan struct{})}
			q.reaped.Store(true)
			s.procs.Set(q.id, q)
			a := wire.Addr{Runtime: "runtime", Node: q.id, ID: uint64(i + 1)}
			if err := s.register(ctx, q, wire.Registration{Addr: a, Pending: true}); err != nil {
				t.Fatal(err)
			}
			r := wire.Registration{Addr: a}
			caller := (*process)(nil)
			if i > 0 {
				prev := procs[i-1]
				q.holders = map[uint64]int{prev.id: 1}
				r.Owner, caller = chain[i-1], prev
			}
			if err := s.register(ctx, caller, r); err != nil {
				t.Fatal(err)
			}
			chain, procs = append(chain, a), append(procs, q)
		}
		for i, a := range chain[:depth-1] {
			if err := s.ended(ctx, procs[i], a); err != nil {
				t.Fatal(err)
			}
		}
		s.mu.Lock()
		got := s.sweeps
		s.mu.Unlock()
		if got != test.want {
			t.Errorf("TestOwnedTreeIsSweptOnce(%s): %d sweeps of the tree, want %d", test.name, got, test.want)
		}
	}
}
