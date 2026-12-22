package call

import (
	"fmt"
	"io/fs"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/sock"
	"github.com/johnsiilver/goproc/internal/wire"
)

// Router provides the sessions with nodes that streams are opened on.
type Router interface {
	// Node returns a session with the node with this ID. The error is an errors.Error, of type errors.TypeNoProc if
	// there is no such node.
	Node(ctx context.Context, id uint64) (*sock.Session, error)
}

// MeshArgs are the arguments to NewMesh().
type MeshArgs struct {
	// Dir is the directory that holds the sockets.
	Dir string
	// Token proves this process belongs to the runtime.
	Token string
	// NodeID is the ID of this node.
	NodeID uint64
	// Exe identifies the executable of this process.
	Exe string
	// Timeout limits how long it takes to set up a session with another node.
	Timeout time.Duration
}

func (a MeshArgs) validate() error {
	switch {
	case a.Dir == "" || a.Token == "" || a.Exe == "":
		return fmt.Errorf("call.MeshArgs.Dir, Token and Exe cannot be empty")
	case a.Timeout <= 0:
		return fmt.Errorf("call.MeshArgs.Timeout must be > 0")
	}
	return nil
}

// Mesh is the Router of a node. It sets up a session with another node the first time that one is needed, and keeps
// it until it ends. It is safe for concurrent use. Create one with NewMesh().
type Mesh struct {
	args MeshArgs
	ctx  context.Context // Supplies values to the sessions it sets up.
	// dials makes concurrent first uses of a node share one dial.
	dials sync.Flight[uint64, *sock.Session]

	mu       sync.Mutex // Protects everything below.
	sessions map[uint64]*sock.Session
}

// NewMesh returns a Mesh without sessions to other nodes. ctx only supplies values.
func NewMesh(ctx context.Context, args MeshArgs) (*Mesh, error) {
	if err := args.validate(); err != nil {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}
	return &Mesh{args: args, ctx: context.WithoutCancel(ctx), sessions: map[uint64]*sock.Session{}}, nil
}

// Node implements Router.
func (m *Mesh) Node(ctx context.Context, id uint64) (*sock.Session, error) {
	if s, ok := m.session(id); ok {
		return s, nil
	}
	if ctx.Err() != nil {
		return nil, Canceled(ctx)
	}
	// The dial is shared, so it must not end with the Context of one of the callers.
	ch := m.dials.DoChan(ctx, id, func() (*sock.Session, error) { return m.dial(id) })
	r, res := chans.Get(ctx, ch)
	switch {
	case !res.OK():
		return nil, Canceled(ctx)
	case r.Err != nil:
		return nil, r.Err
	}
	return r.Val, nil
}

// session returns the session with node id, if there is one that has not ended.
func (m *Mesh) session(id uint64) (*sock.Session, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	s, ok := m.sessions[id]
	if !ok || s.Closed() {
		return nil, false
	}
	return s, true
}

// dial sets up a session with node id and keeps it until it ends.
func (m *Mesh) dial(id uint64) (*sock.Session, error) {
	// A caller that got here just after another one's dial finished does not dial again.
	if s, ok := m.session(id); ok {
		return s, nil
	}

	ctx, cancel := context.WithTimeout(m.ctx, m.args.Timeout)
	defer cancel()
	pre := wire.Preface{Token: m.args.Token, Role: wire.RolePeer, NodeID: m.args.NodeID, Exe: m.args.Exe}
	s, _, err := sock.DialSession(ctx, sock.Node(m.args.Dir, id), pre)
	switch {
	case err == nil:
	case errors.Is(err, fs.ErrNotExist): // The socket of a process is removed when it ends.
		return nil, errors.E(m.ctx, errors.CatProcess, errors.TypeNoProc, fmt.Errorf("node %d does not exist", id))
	default:
		// A refusal is already an errors.Error, which errors.E() keeps as it is.
		return nil, errors.E(m.ctx, errors.CatProcess, errors.TypeNodeDown, fmt.Errorf("could not reach node %d: %w", id, err))
	}

	m.mu.Lock()
	m.sessions[id] = s
	m.mu.Unlock()
	context.Pool(m.ctx).Default().Submit( // Waits for as long as the session lasts.
		m.ctx,
		func() {
			<-s.Done()
			m.mu.Lock()
			defer m.mu.Unlock()
			if m.sessions[id] == s {
				delete(m.sessions, id)
			}
		},
	)
	return s, nil
}
