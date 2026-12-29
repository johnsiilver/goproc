package spawner

import (
	"fmt"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/call"
	"github.com/johnsiilver/goproc/internal/wire"
)

// maxExits is how many exited processes of each jail policy the Spawner remembers the exit of. A process asks for that
// when the stream to an actor broke, which is right after the process died, so only the latest ones matter. It is per
// policy, so that the processes of one cannot make the parent forget those of another.
const maxExits = 1024

const (
	// maxJailedActors is how many actors a jailed process can have registered or pending at once. Registrations are
	// held in the parent's memory, which the jail's limits do not cover.
	maxJailedActors = 1 << 14
	// maxPolicyActors is how many actors the processes of a jail policy can have registered or pending at once, all
	// together.
	maxPolicyActors = 1 << 16
	// maxNameLen is the longest name an actor can be registered under, in bytes.
	maxNameLen = 1024
	// maxJailedWorkers is how many processes a jail policy can have for its workers to start more. Each costs the
	// parent descriptors, memory and a thread, which the jail's limits do not cover.
	maxJailedWorkers = 1024
	// maxAllJailedWorkers is how many processes all policies together can have for jailed workers to start more. Go
	// ends a program that has 10,000 threads.
	maxAllJailedWorkers = 4096
	// maxSymbolLen is the longest name, in bytes, of the function of an actor or the type of its messages.
	maxSymbolLen = 1024
)

type actorName struct {
	jail string
	name string
}

type actorRegistration struct {
	name      string
	jail      string
	registrar uint64
}

type actorLifetime struct {
	owner    wire.Addr
	jail     string
	children int
	owned    map[wire.Addr]struct{} // The actors that it owns whose lifetimes are kept.
	ended    bool
	removed  chan struct{} // Closed when the public registration and name are removed.
	done     chan struct{}
}

// exitRing holds the IDs of the processes of a policy whose exits are remembered, oldest first from next once it is full.
type exitRing struct {
	ids  []uint64
	next int
}

type processExit struct {
	exit string
	jail string
}

// Register implements call.Spawner.
func (s *Spawner) Register(ctx context.Context, r wire.Registration) error {
	return s.register(ctx, nil, r)
}

func (s *Spawner) register(ctx context.Context, caller *process, r wire.Registration) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if r.Addr.Runtime != s.runtimeID || r.Addr.Node == 0 || r.Addr.ID == 0 {
		return actorPolicyError(ctx)
	}
	p, ok := s.procs.Get(r.Addr.Node)
	if !ok {
		return errNoNode(ctx, r.Addr.Node)
	}
	if caller != nil && caller.jail != "" && caller.jail != p.jail {
		return actorPolicyError(ctx)
	}
	if len(r.Name) > maxNameLen {
		err := fmt.Errorf("actor name of %d bytes is longer than %d bytes", len(r.Name), maxNameLen)
		return errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}
	// The registration keeps the address, and the owner's is that of a registered actor.
	if len(r.Addr.Func) > maxSymbolLen || len(r.Addr.Msg.Name) > maxSymbolLen {
		err := fmt.Errorf("actor function or message type name is longer than %d bytes", maxSymbolLen)
		return errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}
	if r.Pending {
		if caller != p || p.retiring || r.Name != "" || r.Owner != (wire.Addr{}) || s.trees[r.Addr] != nil {
			return actorPolicyError(ctx)
		}
		_, ok := p.pendingActors[r.Addr]
		if !ok && p.jail != "" && len(p.registered)+len(p.pendingActors) >= maxJailedActors {
			err := fmt.Errorf("a jailed process cannot have more than %d actors", maxJailedActors)
			return errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
		}
		if !ok && p.jail != "" && s.held[p.jail] >= maxPolicyActors {
			err := fmt.Errorf("the processes of jail policy %q cannot have more than %d actors", p.jail, maxPolicyActors)
			return errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
		}
		if p.pendingActors == nil {
			p.pendingActors = make(map[wire.Addr]uint64)
		}
		if !ok {
			s.hold(p.jail, 1)
		}
		p.pendingActors[r.Addr] = r.Lease
		return nil
	}
	if existing, ok := s.actors[r.Addr]; ok {
		if existing.name == r.Name && (caller == nil || existing.registrar == caller.id) {
			return nil
		}
		return actorPolicyError(ctx)
	}
	// Only the caller that leased the process may register its actor, so nobody can take over another's.
	if caller != nil && p.holders[caller.id] == 0 {
		return actorPolicyError(ctx)
	}
	lease, pending := p.pendingActors[r.Addr]
	if !pending {
		return errors.E(ctx, errors.CatProcess, errors.TypeNoProc, fmt.Errorf("actor %s has ended", r.Addr))
	}
	// A shared process can be leased by several workers at once: only the one whose lease started it registers it.
	if lease != r.Lease {
		return actorPolicyError(ctx)
	}
	s.dropPending(p, r.Addr)
	var ownerLife *actorLifetime
	if r.Owner != (wire.Addr{}) {
		if caller == nil || r.Owner.Runtime != s.runtimeID || r.Owner.Node != caller.id || r.Owner == r.Addr {
			return actorPolicyError(ctx)
		}
		ownerLife = s.trees[r.Owner]
		if ownerLife == nil || ownerLife.ended {
			return errors.E(ctx, errors.CatProcess, errors.TypeNoProc, fmt.Errorf("owner %s has ended", r.Owner))
		}
		// An owner that ends is kept until its children do, so a chain of owners, or many that end after they got
		// children, could otherwise fill the parent's memory with ones that ended. So the owners are limited, whether
		// they ended or not.
		if ownerLife.children == 0 && ownerLife.jail != "" && s.owners[ownerLife.jail] >= maxJailedActors {
			err := fmt.Errorf("jail policy %q has %d actors that own others", ownerLife.jail, maxJailedActors)
			return errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
		}
	}
	key := actorName{jail: p.jail, name: r.Name}
	if r.Name != "" {
		if other, ok := s.names[key]; ok {
			return errors.E(ctx, errors.CatProcess, errors.TypeNameTaken, fmt.Errorf("the name %q in jail %q is taken by %s", r.Name, p.jail, other))
		}
		s.names[key] = r.Addr
	}
	owner := uint64(0)
	if caller != nil {
		owner = caller.id
	}
	s.actors[r.Addr] = actorRegistration{name: r.Name, jail: p.jail, registrar: owner}
	s.hold(p.jail, 1)
	if p.registered == nil {
		p.registered = make(map[wire.Addr]struct{})
	}
	p.registered[r.Addr] = struct{}{}
	s.trees[r.Addr] = &actorLifetime{owner: r.Owner, jail: p.jail, removed: make(chan struct{}), done: make(chan struct{})}
	if ownerLife != nil {
		if ownerLife.children == 0 {
			if s.owners == nil {
				s.owners = map[string]int{}
			}
			s.owners[ownerLife.jail]++
		}
		ownerLife.children++
		if ownerLife.owned == nil {
			ownerLife.owned = map[wire.Addr]struct{}{}
		}
		ownerLife.owned[r.Addr] = struct{}{}
	}
	p.actors++
	return nil
}

func (s *Spawner) commitActor(ctx context.Context, p *process, a wire.Addr) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// A process that runs a function must not outlive the call as an actor.
	if _, ok := s.actors[a]; !ok || p.function || s.args.Shared == 0 && !p.actorStart.CompareAndSwap(0, actorCommitted) {
		return errors.E(ctx, errors.CatProcess, errors.TypeNoProc, fmt.Errorf("actor %s is no longer available to start", a))
	}
	if s.args.Shared == 0 {
		p.actor = a
	}
	return nil
}

// Ended implements call.Spawner.
func (s *Spawner) Ended(ctx context.Context, a wire.Addr) error {
	return s.ended(ctx, nil, a)
}

func (s *Spawner) ended(ctx context.Context, caller *process, a wire.Addr) error {
	finish, err := s.unregister(ctx, caller, a)
	if finish != nil {
		finish()
	}
	return err
}

// unregister removes the public registration. The worker remains busy until finish releases its exit notifications.
func (s *Spawner) unregister(ctx context.Context, caller *process, a wire.Addr) (finish func(), err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	registration, ok := s.actors[a]
	if !ok {
		if caller != nil && caller.id == a.Node {
			s.dropPending(caller, a)
		}
		return nil, nil
	}
	if caller != nil && (caller.jail != "" && caller.jail != registration.jail ||
		caller.id != registration.registrar && caller.id != a.Node) {
		return nil, actorPolicyError(ctx)
	}
	s.removeActor(a, registration)
	p, ok := s.procs.Get(a.Node)
	if !ok {
		return nil, nil
	}
	if s.args.Shared == 0 && p.actor == a {
		// A dedicated process ends with its actor; the actor is not removed before that unless it did not run after
		// all. One that keeps running could no longer be stopped as an actor, nor killed with the tree of its owner.
		time.AfterFunc(s.args.CancelGrace+s.args.StartTimeout, func() { p.kill(s.ctx) })
	}
	return func() {
		s.mu.Lock()
		p.actors--
		recycle := p.retireIfIdle()
		s.wakePool(p.jail)
		s.mu.Unlock()
		if recycle {
			p.kill(s.ctx)
		}
	}, nil
}

// Kill implements call.Spawner.
func (s *Spawner) Kill(ctx context.Context, a wire.Addr) error {
	return s.killActor(ctx, nil, a)
}

// killActor kills the dedicated process of an actor, for a caller that could stop it. That is the process the actor is
// registered on, or was committed to: an actor that removed its own registration still runs there.
func (s *Spawner) killActor(ctx context.Context, caller *process, a wire.Addr) error {
	s.mu.Lock()
	_, registered := s.actors[a]
	p, live := s.procs.Get(a.Node)
	committed := live && p.actor == a
	s.mu.Unlock()
	if a.Runtime != s.runtimeID {
		return actorPolicyError(ctx)
	}
	if !live || s.args.Shared != 0 || !registered && !committed {
		return nil
	}
	if caller != nil && caller.jail != "" && caller.jail != p.jail {
		return actorPolicyError(ctx)
	}
	context.Log(ctx).Info("goproc: killing the process of an actor that did not stop in time", "actor", a.String())
	p.kill(s.ctx)
	return nil
}

// Lookup implements call.Spawner.
func (s *Spawner) Lookup(ctx context.Context, name, jail string) (wire.Addr, bool, error) {
	if jail == "" {
		jail = s.args.DefaultJail
	} else if _, ok := s.args.Jails[jail]; !ok {
		err := fmt.Errorf("unknown jail policy %q", jail)
		return wire.Addr{}, false, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}
	return s.lookup(ctx, jail, name)
}

func (s *Spawner) lookup(_ context.Context, jail, name string) (wire.Addr, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	a, ok := s.names[actorName{jail: jail, name: name}]
	return a, ok, nil
}

// Exited implements call.Spawner.
func (s *Spawner) Exited(ctx context.Context, node uint64) (string, error) {
	return s.exitOf(ctx, nil, node)
}

func (s *Spawner) exitOf(ctx context.Context, caller *process, node uint64) (string, error) {
	p, ok := s.procs.Get(node)
	if !ok {
		// forget() removed it after recording how it exited, if it was ours.
		s.mu.Lock()
		defer s.mu.Unlock()
		exit, ok := s.exits[node]
		if caller != nil {
			if ok && caller.jail != "" && caller.jail != exit.jail {
				return "", actorPolicyError(ctx)
			}
		}
		return exit.exit, nil
	}
	if caller != nil && caller.jail != "" && caller.jail != p.jail {
		return "", actorPolicyError(ctx)
	}
	if _, r := chans.Get(ctx, p.done); !r.Closed() {
		return "", call.Canceled(ctx)
	}
	return p.exit, nil
}

// forget removes a process and all of its actors, and records how it exited.
func (s *Spawner) forget(p *process) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.exited == nil {
		s.exited = map[string]*exitRing{}
	}
	ring := s.exited[p.jail]
	if ring == nil {
		ring = &exitRing{}
		s.exited[p.jail] = ring
	}
	if len(ring.ids) < maxExits {
		ring.ids = append(ring.ids, p.id)
	} else {
		delete(s.exits, ring.ids[ring.next])
		ring.ids[ring.next] = p.id
		ring.next = (ring.next + 1) % maxExits
	}
	s.exits[p.id] = processExit{exit: p.exit, jail: p.jail}

	s.procs.Del(p.id)
	if n := s.workers[p.jail]; n > 0 {
		s.workers[p.jail] = n - 1
	}
	for a := range p.registered {
		s.removeActor(a, s.actors[a])
	}
	p.registered = nil
	for a := range p.pendingActors {
		s.dropPending(p, a)
	}
}

// hold adds n to the actors that jail holds. s.mu is held.
func (s *Spawner) hold(jail string, n int) {
	if s.held == nil {
		s.held = map[string]int{}
	}
	if s.held[jail] += n; s.held[jail] <= 0 {
		delete(s.held, jail)
	}
}

// dropPending removes a pending actor of p, if it is there. s.mu is held.
func (s *Spawner) dropPending(p *process, a wire.Addr) {
	if _, ok := p.pendingActors[a]; ok {
		delete(p.pendingActors, a)
		s.hold(p.jail, -1)
	}
}

// removeActor removes the name immediately, but retains the lifetime until every descendant is gone. s.mu is held.
func (s *Spawner) removeActor(a wire.Addr, registration actorRegistration) {
	if _, ok := s.actors[a]; ok {
		s.hold(registration.jail, -1)
	}
	delete(s.actors, a)
	if p, ok := s.procs.Get(a.Node); ok {
		delete(p.registered, a)
	}
	if registration.name != "" {
		delete(s.names, actorName{jail: registration.jail, name: registration.name})
	}
	life := s.trees[a]
	life.ended = true
	close(life.removed)
	if life.children > 0 {
		// Only dedicated processes can be killed, see killActor(). An owner whose own owner ended is in the tree that
		// the sweep for that one kills.
		if up := s.trees[life.owner]; s.args.Shared == 0 && (up == nil || !up.ended) {
			s.endOwnedLater(a)
		}
		return
	}
	for {
		close(life.done)
		delete(s.trees, a)
		child := a
		a = life.owner
		life = s.trees[a]
		if life == nil {
			return
		}
		delete(life.owned, child)
		if life.children--; life.children == 0 {
			if s.owners[life.jail]--; s.owners[life.jail] == 0 {
				delete(s.owners, life.jail)
			}
		}
		if !life.ended || life.children > 0 {
			return
		}
	}
}

// endOwnedLater kills the dedicated processes of all the actors under owner, if they are still there once they had the
// time to notice that owner ended and stop. One that ignores that would otherwise keep waiting for the tree of owner,
// such as a supervisor does before a restart, waiting forever. The whole tree is killed at once, so that it does not take
// a grace period for each level of it. Actors in shared processes cannot be killed this way, see killActor().
func (s *Spawner) endOwnedLater(owner wire.Addr) {
	s.sweeps++
	time.AfterFunc(s.args.CancelGrace+s.args.StartTimeout, func() {
		var owned []wire.Addr
		s.mu.Lock()
		next := []wire.Addr{owner}
		for len(next) > 0 {
			life := s.trees[next[len(next)-1]]
			next = next[:len(next)-1]
			if life == nil {
				continue
			}
			for a := range life.owned {
				owned = append(owned, a)
				next = append(next, a)
			}
		}
		s.mu.Unlock()
		for _, a := range owned {
			s.killActor(s.ctx, nil, a)
		}
	})
}

func (s *Spawner) WaitOwned(ctx context.Context, a wire.Addr) error {
	return s.waitActor(ctx, nil, a, false)
}

func (s *Spawner) WaitEnded(ctx context.Context, a wire.Addr) error {
	return s.waitActor(ctx, nil, a, true)
}

func (s *Spawner) waitActor(ctx context.Context, caller *process, a wire.Addr, actorOnly bool) error {
	s.mu.Lock()
	life := s.trees[a]
	p, _ := s.procs.Get(a.Node)
	s.mu.Unlock()
	if a.Runtime != s.runtimeID || caller != nil && caller.jail != "" && p != nil && caller.jail != p.jail {
		return actorPolicyError(ctx)
	}
	if actorOnly && s.args.Shared == 0 && p != nil {
		if _, r := chans.Get(ctx, p.done); !r.Closed() {
			return call.Canceled(ctx)
		}
		return nil
	}
	if life == nil {
		return nil
	}
	if caller != nil && caller.jail != "" && caller.jail != life.jail {
		return actorPolicyError(ctx)
	}
	done := life.done
	if actorOnly {
		done = life.removed
	}
	if _, r := chans.Get(ctx, done); !r.Closed() {
		return call.Canceled(ctx)
	}
	return nil
}

func (s *Spawner) serveWaitOwned(caller *process, conn *wire.Conn, actorOnly bool) {
	conn.SetReadDeadline(time.Now().Add(s.args.StartTimeout))
	addr, err := conn.Recv[wire.Addr]()
	if err != nil || conn.SetReadDeadline(time.Time{}) != nil {
		return
	}
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	s.submit(func() {
		defer cancel()
		conn.Recv[wire.Ack]()
	})
	if err := s.waitActor(ctx, caller, addr, actorOnly); ctx.Err() == nil {
		conn.Send(wire.NewAck(err))
	}
}

// serveWatch reports when a process is gone, and how it exited.
func (s *Spawner) serveWatch(caller *process, conn *wire.Conn, id uint64) {
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	s.submit(
		func() {
			defer cancel()
			conn.Recv[wire.Ack]() // Nothing is ever sent, so this returns when the watcher is gone.
		},
	)
	if exit, err := s.exitOf(ctx, caller, id); err == nil {
		conn.Send(wire.Released{Exit: exit})
	} else if ctx.Err() == nil {
		conn.Send(wire.Released{Failed: true, Err: errors.ToRemote(err)})
	}
}

func actorPolicyError(ctx context.Context) error {
	err := fmt.Errorf("actor operation is outside the calling worker's policy")
	return errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
}
