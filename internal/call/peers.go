package call

import (
	"fmt"
	"time"

	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/sock"
	"github.com/johnsiilver/goproc/internal/wire"
)

// Local is the node of this process. Messages to its actors, and replies to questions asked to them, are passed to it
// directly instead of over a stream. All errors it returns are an errors.Error.
type Local interface {
	// Deliver puts an encoded message in the mailbox of an actor of this node. If the mailbox is full it waits for space
	// until ctx or the actor ends. A nil error means that the message is in the mailbox. msg.Payload is not used once
	// Deliver returns.
	Deliver(ctx context.Context, msg wire.Message) error
	// Ask is Deliver for a message that asks for a reply, and then waits for the reply until ctx ends. The error is of
	// type errors.TypeNoReply if the actor ended without replying. Call Release() on the reply when done with it.
	Ask(ctx context.Context, msg wire.Message) (wire.Reply, error)
	// Answer passes on the reply to a question. The error is of type errors.TypeNoReply if it was already answered, or
	// if nobody waits for the reply anymore. a.Payload is not used once Answer returns.
	Answer(ctx context.Context, a wire.Answer) error
}

// Peers talks to actors, wherever they are. All errors it returns are an errors.Error.
type Peers struct {
	// Router provides the sessions with other nodes.
	Router Router
	// Spawner is the spawner, or what reaches it.
	Spawner Spawner
	// CancelGrace is how long an actor has to return after being stopped.
	CancelGrace time.Duration
	// Pool keeps the streams that Send() uses. Copies of Peers share it.
	Pool *Pool
	// Outbox keeps streams whose last message may still be on its way. nil in the original process.
	Outbox *Outbox
	// Self is the ID of this node. 0 in the original process.
	Self uint64
	// Local is this node. nil in the original process, which has no actors.
	Local Local
}

// local reports if the actor at a is on this node.
func (p Peers) local(a wire.Addr) bool {
	return p.Local != nil && a.Node == p.Self
}

// link is a stream that is closed when a Context ends. Closing, unlike a reset, cannot overtake what was sent before.
type link struct {
	*wire.Conn
	sess *sock.Session   // The session of the stream.
	ctx  context.Context // The Context of the request this stream is for. nil while unbound.
	stop func() bool     // Undoes bind(). nil while unbound.
}

// Close ends the stream normally.
func (l *link) Close() {
	if l.stop != nil {
		l.stop()
	}
	l.Conn.Close()
}

// Reset aborts the stream.
func (l *link) Reset() {
	if l.stop != nil {
		l.stop()
	}
	l.Conn.Reset()
}

// rebind makes the stream close when another Context ends, instead of the one it was made with. It returns false if
// that already ended.
func (l *link) rebind(ctx context.Context) bool {
	if !l.unbind() {
		return false
	}
	l.bind(ctx)
	return true
}

// bind makes the stream close when ctx ends. It must not be bound already.
func (l *link) bind(ctx context.Context) {
	l.ctx = ctx
	l.stop = context.AfterFunc(ctx, func() { l.Conn.Close() })
}

// unbind makes the stream independent of its Context. It returns false if that already ended.
func (l *link) unbind() bool {
	if !l.stop() {
		return false
	}
	l.ctx, l.stop = nil, nil
	return true
}

// detach makes the stream independent of its Context and returns it. If that already ended, the stream was closed
// then, after what was sent before.
func (l *link) detach() *wire.Conn {
	if l.stop != nil {
		l.stop()
	}
	l.ctx, l.stop = nil, nil
	return l.Conn
}

// failed says what a stream error means. what describes the other side.
func (l *link) failed(what string, err error) error {
	return failed(l.ctx, what, err)
}

func failed(ctx context.Context, what string, err error) error {
	switch {
	case ctx.Err() != nil:
		return Canceled(ctx)
	case sock.Ended(err):
		return errors.E(ctx, errors.CatProcess, errors.TypeNodeDown, fmt.Errorf("lost %s, which ended the stream: %w", what, err))
	}
	return errors.E(ctx, errors.CatProcess, errors.TypeNodeDown, fmt.Errorf("lost %s: %w", what, err))
}

func errNoProc(ctx context.Context, what string) error {
	return errors.E(ctx, errors.CatProcess, errors.TypeNoProc, fmt.Errorf("%s does not exist", what))
}

// open opens a stream on sess and queues the hello, which goes out with the first message sent.
func open(ctx context.Context, sess *sock.Session, what string, hello wire.Hello) (*link, error) {
	conn, err := sess.Open(ctx)
	if err != nil {
		return nil, failed(ctx, what, err)
	}
	l := &link{Conn: conn, sess: sess}
	l.bind(ctx)
	if err := l.Queue(hello); err != nil {
		l.Reset()
		return nil, l.failed(what, err)
	}
	return l, nil
}

// dialNode opens a stream to a node and queues the hello.
func (p Peers) dialNode(ctx context.Context, node uint64, what string, role wire.Role) (*link, error) {
	if ctx.Err() != nil {
		return nil, Canceled(ctx)
	}
	sess, err := p.Router.Node(ctx, node)
	if err != nil {
		return nil, err
	}
	return open(ctx, sess, what, wire.Hello{Role: role})
}

// ask sends req and waits for the Ack.
func ask[T any](l *link, what string, req T) error {
	if err := l.Send(req); err != nil {
		return l.failed(what, err)
	}
	return ack(l, what)
}

func ack(l *link, what string) error {
	a, err := l.Recv[wire.Ack]()
	if err != nil {
		return l.failed(what, err)
	}
	return a.Error(l.ctx)
}

// Spawn starts an actor on a node from the Spawner and registers it under name, which can be empty. If it returns an
// error, the function was never called. Once it returns, the end of ctx has no effect. If watchCtx is not nil, the actor
// is watched until that ends. Otherwise the Watch is nil.
func (p Peers) Spawn(ctx, watchCtx context.Context, start wire.Start, name string) (wire.Addr, *Watch, error) {
	start.Monitor = watchCtx != nil
	lease, err := p.Spawner.Lease(ctx)
	if err != nil {
		return wire.Addr{}, nil, err
	}
	// If we die before the actor runs, the spawner cleans up.
	outcome := wire.OutcomeAbandoned
	defer func() { lease.Release(outcome) }()

	what := "the process to run " + start.Func.Name
	l, err := p.dialNode(ctx, lease.Node(), what, wire.RoleStart)
	if err != nil {
		return wire.Addr{}, nil, err
	}
	start.Origin = wire.NewOrigin(ctx)
	if err := l.Send(start); err != nil {
		l.Reset()
		return wire.Addr{}, nil, l.failed(what, err)
	}
	started, err := l.Recv[wire.Started]()
	if err != nil {
		l.Reset()
		return wire.Addr{}, nil, l.failed(what, err)
	}
	if err := started.Ack.Error(ctx); err != nil {
		l.Close()
		return wire.Addr{}, nil, err
	}

	// The actor does not run before the Ack below, so the name is taken before anybody can know about the actor. If
	// this fails, closing the stream calls the actor off.
	reg := wire.Registration{Addr: started.Addr, Name: name}
	if err := p.Spawner.Register(ctx, reg); err != nil {
		l.Close()
		return wire.Addr{}, nil, err
	}
	// unregister is for when the actor does not run after all. The node may have forgotten it before it was registered.
	unregister := func() { p.Spawner.Ended(context.WithoutCancel(ctx), started.Addr) }

	var w *Watch
	if start.Monitor {
		w = &Watch{addr: started.Addr, node: l, spawner: p.Spawner}
		if !l.rebind(watchCtx) {
			unregister()
			return wire.Addr{}, nil, Canceled(ctx)
		}
	}
	// This makes the function run. Until then, ending the stream calls it off.
	if err := l.Send(wire.Ack{}); err != nil {
		l.Reset()
		unregister()
		return wire.Addr{}, nil, failed(ctx, what, err)
	}
	outcome = wire.OutcomeDetached
	if w == nil {
		p.Outbox.add(l.detach())
	}
	return started.Addr, w, nil
}

// Send puts an encoded message in the mailbox of an actor. If the mailbox is full it waits for space. msg is not used
// once Send returns.
func (p Peers) Send(ctx context.Context, to wire.Addr, msg []byte) error {
	m := wire.Message{ID: to.ID, Msg: to.Msg, Payload: msg}
	if p.local(to) {
		if ctx.Err() != nil {
			return Canceled(ctx)
		}
		return p.Local.Deliver(ctx, m)
	}
	l, err := p.deliver(ctx, to, m)
	if err != nil {
		return err
	}
	// From here on the message may be in the mailbox, so it must not be sent again if this fails.
	a, err := l.Recv[wire.Ack]()
	if err != nil {
		// Cancelled or broken: the stream may still carry an Ack, so it is not used again.
		l.Reset()
		return l.failed(to.String(), err)
	}
	// Even if the message was refused, the stream is fine. A stream holds no buffers, so also one that carried a huge
	// message is kept.
	p.Pool.put(to.Node, l)
	return a.Error(ctx)
}

// deliver sends a message on an idle stream, or on a new one if there are none that work. The Ack is next.
func (p Peers) deliver(ctx context.Context, to wire.Addr, msg wire.Message) (*link, error) {
	for ctx.Err() == nil {
		l, ok := p.Pool.take(ctx, to.Node)
		if !ok {
			break
		}
		if err := l.Send(msg); err == nil {
			return l, nil
		}
		// The stream broke just now. The node can't have received all of the message, so it is safe to send it again.
		l.Reset()
	}

	l, err := p.dialNode(ctx, to.Node, to.String(), wire.RoleDeliver)
	if err != nil {
		return nil, err
	}
	if err := l.Send(msg); err != nil {
		l.Reset()
		return nil, l.failed(to.String(), err)
	}
	return l, nil
}

// Ask is like Send, but then waits for the reply. Call Release() on the reply when done with it.
func (p Peers) Ask(ctx context.Context, to wire.Addr, msg []byte, replyID uint64) (wire.Reply, error) {
	m := wire.Message{ID: to.ID, Msg: to.Msg, Payload: msg, ReplyID: replyID}
	if p.local(to) {
		if ctx.Err() != nil {
			return wire.Reply{}, Canceled(ctx)
		}
		return p.Local.Ask(ctx, m)
	}
	l, err := p.dialNode(ctx, to.Node, to.String(), wire.RoleDeliver)
	if err != nil {
		return wire.Reply{}, err
	}
	defer l.Close()
	if err := ask(l, to.String(), m); err != nil {
		return wire.Reply{}, err
	}
	r, err := l.Recv[wire.Reply]()
	switch {
	case err == nil:
		return r, nil
	case ctx.Err() != nil:
		return wire.Reply{}, Canceled(ctx)
	}
	return wire.Reply{}, NoReply(ctx, to)
}

// NoReply returns the error for an Ask whose actor at a ended without replying.
func NoReply(ctx context.Context, a wire.Addr) error {
	return errors.E(ctx, errors.CatProcess, errors.TypeNoReply, fmt.Errorf("%s ended without replying", a))
}

// Reply answers a message that was sent to an actor on node with Ask. If that is this node, the reply is passed on
// directly.
func (p Peers) Reply(ctx context.Context, node uint64, answer wire.Answer) error {
	if p.Local != nil && node == p.Self {
		return p.Local.Answer(ctx, answer)
	}
	what := fmt.Sprintf("node %d, which the question was sent to,", node)
	l, err := p.dialNode(ctx, node, what, wire.RoleReply)
	if err != nil {
		return err
	}
	defer l.Close()
	return ask(l, what, answer)
}

// Link makes the actor at addr depend on peer.
func (p Peers) Link(ctx context.Context, addr, peer wire.Addr) error {
	l, err := p.dialNode(ctx, addr.Node, addr.String(), wire.RoleLink)
	if err != nil {
		return err
	}
	defer l.Close()
	return ask(l, addr.String(), wire.LinkTo{ID: addr.ID, Peer: peer})
}

// Lookup returns the actor with this name.
func (p Peers) Lookup(ctx context.Context, name string) (wire.Addr, error) {
	if ctx.Err() != nil {
		return wire.Addr{}, Canceled(ctx)
	}
	a, ok, err := p.Spawner.Lookup(ctx, name)
	switch {
	case err != nil:
		return wire.Addr{}, err
	case !ok:
		return wire.Addr{}, errNoProc(ctx, fmt.Sprintf("a process named %q", name))
	}
	return a, nil
}

// Ended tells the spawner that an actor on this node ended.
func (p Peers) Ended(ctx context.Context, a wire.Addr) error {
	return p.Spawner.Ended(ctx, a)
}

// Monitor watches an actor until it or ctx ends. If stop is true the actor is also asked to end. How the OS process of
// the actor exited is only asked for once it matters: when the node ends along with the actor, or the stream to it
// breaks.
func (p Peers) Monitor(ctx context.Context, a wire.Addr, stop bool) (*Watch, error) {
	node, err := p.dialNode(ctx, a.Node, a.String(), wire.RoleMonitor)
	if err != nil {
		return nil, err
	}
	if err := ask(node, a.String(), wire.Target{ID: a.ID, Stop: stop}); err != nil {
		node.Close()
		return nil, err
	}
	return &Watch{addr: a, node: node, spawner: p.Spawner}, nil
}

// Stop asks an actor to end and waits until it has. It is not an error if there is no such actor.
func (p Peers) Stop(ctx context.Context, a wire.Addr) error {
	// The node enforces the grace period, so this only triggers if the node itself does not respond.
	limit, cancel := context.WithTimeout(ctx, 2*p.CancelGrace+5*time.Second)
	defer cancel()

	w, err := p.Monitor(limit, a, true)
	switch {
	case isGone(err):
		return nil
	case err != nil:
		return err
	}
	if _, ok := w.Wait(); !ok {
		return Canceled(limit)
	}
	return nil
}

// isGone reports if err means that an actor does not exist, or stopped existing during the request.
func isGone(err error) bool {
	return errors.IsType(err, errors.TypeNoProc) || errors.IsType(err, errors.TypeNodeDown)
}

// Watch waits for an actor to end.
type Watch struct {
	addr    wire.Addr
	node    *link
	spawner Spawner
}

// Wait returns how the actor ended. If its OS process ended with it, that is gone as well. ok is false if the Context
// that the Watch was created with ended first. Wait must be called once, as it also releases resources.
func (w *Watch) Wait() (exit wire.Exit, ok bool) {
	defer w.Close()

	ctx := w.node.ctx
	exit, err := w.node.Recv[wire.Exit]()
	switch {
	case err == nil && !exit.NodeEnds:
		return exit, true
	case err != nil && ctx.Err() != nil:
		return wire.Exit{}, false
	}

	status, statusErr := w.spawner.Exited(ctx, w.addr.Node)
	switch {
	case err == nil:
		return exit, true
	case ctx.Err() != nil:
		return wire.Exit{}, false
	case statusErr != nil || status == "":
		status = "unknown exit status"
	}
	down := errors.E(ctx, errors.CatProcess, errors.TypeNodeDown, fmt.Errorf("the OS process running %s died: %s", w.addr, status))
	return wire.Exit{Kind: wire.ExitNodeDown, Failed: true, Err: errors.ToRemote(down)}, true
}

// Close stops watching.
func (w *Watch) Close() {
	w.node.Close()
}
