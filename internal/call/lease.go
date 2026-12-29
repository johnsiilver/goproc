// Package call runs functions on nodes. It is the calling side and is used by the parent and by nodes alike.
package call

import (
	"fmt"
	"time"

	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/sock"
	"github.com/johnsiilver/goproc/internal/wire"
)

// Lease is the right to use a node.
type Lease interface {
	// Node is the ID of the node.
	Node() uint64
	// ID identifies a shared function lease, or returns zero for other leases.
	ID() uint64
	// Release ends the lease and must be called exactly once. If the outcome is OutcomeLost, it waits for the process of
	// the node to exit and returns how it did, or "" if that is not known. OutcomeAbandoned on a dedicated node kills it
	// and waits up to the cancel grace for it to exit. Otherwise it returns "" without waiting.
	Release(outcome wire.Outcome) (exit string)
}

// Leaser provides nodes.
type Leaser interface {
	// Lease returns a lease on a node that is ready. The error is always an errors.Error.
	Lease(ctx context.Context, jail string) (Lease, error)
	// LeaseCall leases a node for a function or stream.
	LeaseCall(ctx context.Context, jail string, nested, stream bool) (Lease, error)
}

// Spawner is what the spawner in the original process does for every process: it provides nodes, keeps the names of
// actors and knows how the process of a node exited. The spawner implements it itself in the original process, and
// Remote in the others. All errors are an errors.Error.
type Spawner interface {
	Leaser
	// Register consumes an address reserved by the target worker and records the actor and its optional name.
	// The error is of type errors.TypeNameTaken if another actor has the name. Repeating a registration does nothing.
	Register(ctx context.Context, r wire.Registration) error
	// Ended forgets an actor that was registered, and frees its name. Forgetting one that is not registered does nothing.
	Ended(ctx context.Context, a wire.Addr) error
	// Lookup returns the actor with this name. ok is false if there is none.
	Lookup(ctx context.Context, name, jail string) (a wire.Addr, ok bool, err error)
	// Exited waits until the process of a node is gone and returns how it exited, or "" if that is not known, such as
	// for a node that was gone long ago.
	Exited(ctx context.Context, node uint64) (exit string, err error)
	// WaitEnded waits for an actor's registration to be removed and its dedicated worker, if any, to exit.
	WaitEnded(ctx context.Context, addr wire.Addr) error
	// WaitOwned waits for an ended actor's descendants registered with WithOwner.
	WaitOwned(ctx context.Context, addr wire.Addr) error
	// Kill kills the dedicated OS process of an actor, unless processes are shared: the one it is registered on, or was
	// committed to start on, as an actor that removed its own registration still runs there. It does nothing for an actor
	// that is neither.
	Kill(ctx context.Context, addr wire.Addr) error
}

// Remote is the Spawner of a node. It asks the spawner in the original process over streams of the session with it.
type Remote struct {
	// Root is the session with the spawner.
	Root *sock.Session
	// CancelGrace is how long a cancelled function has to return.
	CancelGrace time.Duration
	// Outbox keeps leases whose release is still on its way.
	Outbox *Outbox
}

// open opens a stream to the spawner, queues the hello, and makes the end of ctx close the stream.
func (r Remote) open(ctx context.Context, hello wire.Hello) (*link, error) {
	if ctx.Err() != nil {
		return nil, Canceled(ctx)
	}
	return open(ctx, r.Root, "the runtime", hello)
}

// Lease implements Leaser.
func (r Remote) Lease(ctx context.Context, jail string) (Lease, error) {
	return r.lease(ctx, wire.Hello{Role: wire.RoleLease, Jail: jail})
}

// LeaseCall implements Leaser.
func (r Remote) LeaseCall(ctx context.Context, jail string, nested, stream bool) (Lease, error) {
	return r.lease(ctx, wire.Hello{Role: wire.RoleLease, Jail: jail, Function: true, Nested: nested, Stream: stream})
}

func (r Remote) lease(ctx context.Context, hello wire.Hello) (Lease, error) {
	if ctx.Err() != nil {
		return nil, Canceled(ctx)
	}
	conn, err := r.Root.Open(ctx)
	if err != nil {
		return nil, r.failed(ctx, err)
	}
	// Closing the stream also makes the spawner give up on starting a node for us.
	stop := context.AfterFunc(ctx, func() { conn.Close() })

	grant, err := r.request(conn, hello)
	if !stop() && err == nil {
		err = ctx.Err()
	}
	if err != nil {
		conn.Reset()
		return nil, r.failed(ctx, err)
	}
	if grant.Failed {
		conn.Close()
		return nil, errors.FromRemote(ctx, grant.Err)
	}
	return &remoteLease{conn: conn, node: grant.Node, id: grant.Lease, grace: r.CancelGrace, outbox: r.Outbox}, nil
}

func (r Remote) request(conn *wire.Conn, hello wire.Hello) (wire.Grant, error) {
	if err := conn.Send(hello); err != nil {
		return wire.Grant{}, err
	}
	return conn.Recv[wire.Grant]()
}

func (r Remote) failed(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return Canceled(ctx)
	}
	return errors.E(ctx, errors.CatProcess, errors.TypeSpawn, fmt.Errorf("could not request a process: %w", err))
}

// Register implements Spawner.
func (r Remote) Register(ctx context.Context, reg wire.Registration) error {
	l, err := r.open(ctx, wire.Hello{Role: wire.RoleRegister})
	if err != nil {
		return err
	}
	defer l.Close()
	return ask(l, "the runtime", reg)
}

// PrepareActor reserves an address, then commit hands off the worker's lifetime after registration.
// Call release whether or not the actor is committed.
func (r Remote) PrepareActor(ctx context.Context, a wire.Addr, lease uint64) (commit func() error, release func(), err error) {
	l, err := r.open(ctx, wire.Hello{Role: wire.RoleRegister})
	if err != nil {
		return nil, nil, err
	}
	if err := ask(l, "the runtime", wire.Registration{Addr: a, Pending: true, Lease: lease}); err != nil {
		l.Close()
		return nil, nil, err
	}
	return func() error { return ask(l, "the runtime", wire.Ack{}) }, l.Close, nil
}

// BeginCall records that a shared invocation has acquired its execution slot. Finishing the invocation must
// acknowledge completion before returning a result to the caller.
func (r Remote) BeginCall(ctx context.Context, id uint64) (func(context.Context) error, error) {
	l, err := r.open(ctx, wire.Hello{Role: wire.RoleRunning, Lease: id})
	if err != nil {
		return nil, err
	}
	if err := ask(l, "the runtime", wire.Ack{}); err != nil {
		l.Close()
		return nil, err
	}
	if !l.unbind() {
		return nil, Canceled(ctx)
	}
	return func(ctx context.Context) error {
		l.bind(ctx)
		defer l.Close()
		return ask(l, "the runtime", wire.Ack{})
	}, nil
}

// Ended implements Spawner.
func (r Remote) Ended(ctx context.Context, a wire.Addr) error {
	l, err := r.open(ctx, wire.Hello{Role: wire.RoleEnded})
	if err != nil {
		return err
	}
	defer l.Close()
	return ask(l, "the runtime", a)
}

// Kill implements Spawner.
func (r Remote) Kill(ctx context.Context, a wire.Addr) error {
	l, err := r.open(ctx, wire.Hello{Role: wire.RoleKill})
	if err != nil {
		return err
	}
	defer l.Close()
	return ask(l, "the runtime", a)
}

// EndActor unregisters an actor while keeping its worker alive until the returned function releases it.
func (r Remote) EndActor(ctx context.Context, a wire.Addr) (func(), error) {
	l, err := r.open(ctx, wire.Hello{Role: wire.RoleEnded, Drain: true})
	if err != nil {
		return nil, err
	}
	if err := ask(l, "the runtime", a); err != nil {
		l.Close()
		return nil, err
	}
	if !l.unbind() {
		return nil, Canceled(ctx)
	}
	return l.Close, nil
}

// Lookup implements Spawner.
func (r Remote) Lookup(ctx context.Context, name, jail string) (wire.Addr, bool, error) {
	l, err := r.open(ctx, wire.Hello{Role: wire.RoleLookup})
	if err != nil {
		return wire.Addr{}, false, err
	}
	defer l.Close()
	if err := l.Send(wire.Lookup{Name: name, Jail: jail}); err != nil {
		return wire.Addr{}, false, l.failed("the runtime", err)
	}
	f, err := l.Recv[wire.Found]()
	if err != nil {
		return wire.Addr{}, false, l.failed("the runtime", err)
	}
	return f.Addr, f.OK, f.Ack.Error(ctx)
}

func (r Remote) WaitOwned(ctx context.Context, a wire.Addr) error {
	return r.waitActor(ctx, a, false)
}

func (r Remote) WaitEnded(ctx context.Context, a wire.Addr) error {
	return r.waitActor(ctx, a, true)
}

func (r Remote) waitActor(ctx context.Context, a wire.Addr, actorOnly bool) error {
	l, err := r.open(ctx, wire.Hello{Role: wire.RoleWaitOwned, ActorOnly: actorOnly})
	if err != nil {
		return err
	}
	defer l.Close()
	return ask(l, "the runtime", a)
}

// Exited implements Spawner.
func (r Remote) Exited(ctx context.Context, node uint64) (string, error) {
	l, err := r.open(ctx, wire.Hello{Role: wire.RoleWatch, NodeID: node})
	if err != nil {
		return "", err
	}
	defer l.Close()
	if err := l.Flush(); err != nil {
		return "", l.failed("the runtime", err)
	}
	released, err := l.Recv[wire.Released]()
	if err != nil {
		return "", l.failed("the runtime", err)
	}
	if released.Failed {
		return "", errors.FromRemote(ctx, released.Err)
	}
	return released.Exit, nil
}

type remoteLease struct {
	conn   *wire.Conn
	node   uint64
	id     uint64
	grace  time.Duration
	outbox *Outbox
}

// Node implements Lease.
func (l *remoteLease) Node() uint64 {
	return l.node
}

// ID implements Lease.
func (l *remoteLease) ID() uint64 {
	return l.id
}

// Release implements Lease. Only OutcomeLost waits for an answer, which carries how the process exited. For other
// outcomes, the spawner acts on the release once it arrives and treats a stream without a release as abandoned.
func (l *remoteLease) Release(outcome wire.Outcome) string {
	if outcome != wire.OutcomeLost {
		if err := l.conn.Send(wire.Release{Outcome: outcome}); err != nil {
			l.conn.Close() // The spawner is gone, which also ends this process.
			return ""
		}
		l.outbox.add(l.conn)
		return ""
	}

	defer l.conn.Close()
	// The spawner can wait a grace period for an exit and then another one for a kill to take effect.
	l.conn.SetDeadline(time.Now().Add(2*l.grace + time.Second))
	if err := l.conn.Send(wire.Release{Outcome: outcome}); err != nil {
		return ""
	}
	r, err := l.conn.Recv[wire.Released]()
	if err != nil {
		return ""
	}
	return r.Exit
}

// Canceled returns the error for a call whose ctx has ended. It matches both ctx.Err() and the cause.
func Canceled(ctx context.Context) error {
	err := ctx.Err()
	if cause := context.Cause(ctx); cause != nil && cause != err { // A cause that wraps err tells more.
		err = fmt.Errorf("%w: %w", err, cause)
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
}
