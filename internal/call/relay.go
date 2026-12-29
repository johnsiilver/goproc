package call

import (
	"github.com/gostdlib/base/context"
	"github.com/johnsiilver/goproc/internal/sock"
	"github.com/johnsiilver/goproc/internal/wire"
)

// Relay routes each stream over the worker's private parent session.
type Relay struct {
	Root *sock.Session
}

func (r Relay) Route(_ context.Context, id uint64) (NodeSession, error) {
	return relayNode{root: r.Root, id: id}, nil
}

type relayNode struct {
	root *sock.Session
	id   uint64
}

// relayRefusal distinguishes an explicit response from the parent from an error of the transport itself.
type relayRefusal struct{ error }

func (n relayNode) Closed() bool          { return n.root.Closed() }
func (n relayNode) Done() <-chan struct{} { return n.root.Done() }

// Open implements NodeSession. The parent refuses the stream, as it is not told what the stream is for.
func (n relayNode) Open(ctx context.Context) (*wire.Conn, error) {
	return n.OpenRole(ctx, wire.UnknownRole)
}

// OpenRole implements roleOpener. The Hello of the stream must be of role.
func (n relayNode) OpenRole(ctx context.Context, role wire.Role) (*wire.Conn, error) {
	l, err := open(ctx, n.root, "the runtime", wire.Hello{Role: wire.RoleRoute, NodeID: n.id, Routed: role})
	if err != nil {
		return nil, err
	}
	if err := l.Flush(); err != nil {
		l.Reset()
		return nil, l.failed("the runtime", err)
	}
	a, err := l.Recv[wire.Ack]()
	if err != nil {
		l.Reset()
		return nil, l.failed("the runtime", err)
	}
	if err := a.Error(ctx); err != nil {
		l.Reset()
		return nil, relayRefusal{err}
	}
	if !l.unbind() {
		l.Reset()
		return nil, Canceled(ctx)
	}
	return l.Conn, nil
}
