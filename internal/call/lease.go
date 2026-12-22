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
	// Release ends the lease and must be called exactly once. If the outcome is OutcomeLost, it waits for the process of
	// the node to exit and returns how it did, or "" if that is not known. Otherwise it returns "" without waiting.
	Release(outcome wire.Outcome) (exit string)
}

// Leaser provides nodes.
type Leaser interface {
	// Lease returns a lease on a node that is ready. The error is always an errors.Error.
	Lease(ctx context.Context) (Lease, error)
}

// Spawner is what the spawner in the original process does for every process: it provides nodes, keeps the names of
// actors and knows how the process of a node exited. The spawner implements it itself in the original process, and
// Remote in the others. All errors are an errors.Error.
type Spawner interface {
	Leaser
	// Register records an actor, which must not have run yet, and its name if it has one. The error is of type
	// errors.TypeNameTaken if another actor has the name. Registering an actor that is registered already does nothing.
	Register(ctx context.Context, r wire.Registration) error
	// Ended forgets an actor that was registered, and frees its name. Forgetting one that is not registered does nothing.
	Ended(ctx context.Context, a wire.Addr) error
	// Lookup returns the actor with this name. ok is false if there is none.
	Lookup(ctx context.Context, name string) (a wire.Addr, ok bool, err error)
	// Exited waits until the process of a node is gone and returns how it exited, or "" if that is not known, such as
	// for a node that was gone long ago.
	Exited(ctx context.Context, node uint64) (exit string, err error)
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
func (r Remote) Lease(ctx context.Context) (Lease, error) {
	if ctx.Err() != nil {
		return nil, Canceled(ctx)
	}
	conn, err := r.Root.Open(ctx)
	if err != nil {
		return nil, r.failed(ctx, err)
	}
	// Closing the stream also makes the spawner give up on starting a node for us.
	stop := context.AfterFunc(ctx, func() { conn.Close() })

	grant, err := r.request(conn)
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
	return &remoteLease{conn: conn, node: grant.Node, grace: r.CancelGrace, outbox: r.Outbox}, nil
}

func (r Remote) request(conn *wire.Conn) (wire.Grant, error) {
	if err := conn.Send(wire.Hello{Role: wire.RoleLease}); err != nil {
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

// Ended implements Spawner.
func (r Remote) Ended(ctx context.Context, a wire.Addr) error {
	l, err := r.open(ctx, wire.Hello{Role: wire.RoleEnded})
	if err != nil {
		return err
	}
	defer l.Close()
	return ask(l, "the runtime", a)
}

// Lookup implements Spawner.
func (r Remote) Lookup(ctx context.Context, name string) (wire.Addr, bool, error) {
	l, err := r.open(ctx, wire.Hello{Role: wire.RoleLookup})
	if err != nil {
		return wire.Addr{}, false, err
	}
	defer l.Close()
	if err := l.Send(wire.Lookup{Name: name}); err != nil {
		return wire.Addr{}, false, l.failed("the runtime", err)
	}
	f, err := l.Recv[wire.Found]()
	if err != nil {
		return wire.Addr{}, false, l.failed("the runtime", err)
	}
	return f.Addr, f.OK, nil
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
	return released.Exit, nil
}

type remoteLease struct {
	conn   *wire.Conn
	node   uint64
	grace  time.Duration
	outbox *Outbox
}

// Node implements Lease.
func (l *remoteLease) Node() uint64 {
	return l.node
}

// Release implements Lease. Only OutcomeLost waits for an answer, which carries how the process exited. Any other
// outcome is sent without waiting: the spawner acts on it once it arrives, and treats a stream that ends without it as
// OutcomeAbandoned, so nothing is gained by waiting.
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
	if cause := context.Cause(ctx); !errors.Is(cause, err) {
		err = fmt.Errorf("%w: %w", err, cause)
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
}
