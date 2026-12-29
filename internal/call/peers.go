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
	// BeginAsk delivers a message that asks for a reply and returns the function that waits for it.
	BeginAsk(ctx context.Context, msg wire.Message) (func() (wire.Reply, error), error)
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
	// StartTimeout bounds the wait for startup confirmation after committing.
	StartTimeout time.Duration
	// Pool keeps the streams that Send() uses. Copies of Peers share it.
	Pool *Pool
	// Self is the ID of this node. 0 in the original process.
	Self uint64
	// RuntimeID identifies the runtime shared by these peers and their actors.
	RuntimeID string
	// Jail is the policy of this worker. Empty in the original process.
	Jail string
	// Local is this node. nil in the original process, which has no actors.
	Local Local
}

const workerExitConfirmTimeout = 7 * time.Second // notifyTimeout + finishTimeout + one scheduling second.

// local reports if the actor at a is on this node.
func (p Peers) local(a wire.Addr) bool {
	return p.Local != nil && a.Node == p.Self
}

// link is a stream that is closed when a Context ends. Closing, unlike a reset, cannot overtake what was sent before.
type link struct {
	*wire.Conn
	sess NodeSession     // The session of the stream.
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
	l.stop = context.AfterFunc(ctx, func() {
		l.Conn.SetDeadline(time.Now())
		l.Conn.Close()
	})
}

// unbind makes the stream independent of its Context. It returns false if that already ended.
func (l *link) unbind() bool {
	if !l.stop() {
		return false
	}
	l.ctx, l.stop = nil, nil
	return true
}

// failed says what a stream error means. what describes the other side.
func (l *link) failed(what string, err error) error {
	return failed(l.ctx, what, err)
}

func failed(ctx context.Context, what string, err error) error {
	if ctx.Err() != nil {
		return Canceled(ctx)
	}
	if refusal, ok := err.(relayRefusal); ok {
		return refusal.error
	}
	if wire.LocalFrameError(err) {
		return errors.E(ctx, errors.CatRequest, errors.TypeCodec, errors.Permanent(err))
	}
	switch {
	case sock.Ended(err):
		return errors.E(ctx, errors.CatProcess, errors.TypeNodeDown, fmt.Errorf("lost %s, which ended the stream: %w", what, err))
	}
	return errors.E(ctx, errors.CatProcess, errors.TypeNodeDown, fmt.Errorf("lost %s: %w", what, err))
}

func errNoProc(ctx context.Context, what string) error {
	return errors.E(ctx, errors.CatProcess, errors.TypeNoProc, fmt.Errorf("%s does not exist", what))
}

// open opens a stream on sess and queues the hello, which goes out with the first message sent.
func open(ctx context.Context, sess NodeSession, what string, hello wire.Hello) (*link, error) {
	conn, err := openStream(ctx, sess, hello.Role)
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
	sess, err := p.Router.Route(ctx, node)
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

// Spawn starts an actor and registers it under name, which can be empty. Cancellation before the commit calls it off.
// If the commit may have arrived but the worker cannot confirm it, Spawn returns the actor's address and an error. If watchCtx is not nil,
// a successfully started actor is watched until watchCtx ends.
func (p Peers) Spawn(ctx, watchCtx context.Context, start wire.Start, name, jail string) (wire.Addr, *Watch, error) {
	if p.Self != 0 && start.Relation != wire.UnknownRelation && jail != "" && jail != p.Jail {
		err := fmt.Errorf("a worker cannot own or link to a child in a different jail policy")
		return wire.Addr{}, nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}
	start.Monitor = watchCtx != nil
	lease, err := p.Spawner.Lease(ctx, jail)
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
	start.Lease = lease.ID()
	// A node that never reads or answers would otherwise hold the lease for as long as ctx lasts, which may be forever.
	l.SetWriteDeadline(time.Now().Add(max(time.Second, p.StartTimeout)))
	if err := l.Send(start); err != nil {
		l.Reset()
		return wire.Addr{}, nil, l.failed(what, err)
	}
	l.SetWriteDeadline(time.Time{})
	l.SetReadDeadline(time.Now().Add(max(time.Second, p.StartTimeout)))
	started, err := l.Recv[wire.Started]()
	if err != nil {
		l.Reset()
		return wire.Addr{}, nil, l.failed(what, err)
	}
	l.SetReadDeadline(time.Time{})
	if err := started.Ack.Error(ctx); err != nil {
		l.Close()
		return wire.Addr{}, nil, err
	}
	// The node can only start actors of its own. Another address could be of an actor under another jail policy, which
	// would then be registered, or unregistered, as this one.
	if started.Addr.Node != lease.Node() || started.Addr.ID == 0 {
		l.Reset()
		err := fmt.Errorf("%s reported actor %s, which is not one of its own", what, started.Addr)
		return wire.Addr{}, nil, errors.E(ctx, errors.CatProcess, errors.TypeNodeDown, errors.Permanent(err))
	}

	// The actor does not run before the Ack below, so the name is taken before anybody can know about the actor. If
	// this fails, closing the stream calls the actor off.
	reg := wire.Registration{Addr: started.Addr, Name: name, Lease: lease.ID()}
	if start.Relation == wire.RelationOwner {
		reg.Owner = start.Peer
	}
	unregister := func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.CancelGrace+time.Second)
		defer cancel()
		if err := p.Spawner.Ended(cleanup, started.Addr); err != nil {
			context.Log(ctx).Error("goproc: could not undo actor registration", "process", started.Addr.String(), "error", err.Error())
		}
	}
	if err := p.Spawner.Register(ctx, reg); err != nil {
		l.Close()
		unregister()
		return wire.Addr{}, nil, err
	}
	// unregister is for when the actor does not run after all. The node may have forgotten it before it was registered.

	// The Ack commits the start. Only the startup Context can call it off before then; watchCtx is bound afterwards.
	if !l.unbind() {
		unregister()
		return wire.Addr{}, nil, Canceled(ctx)
	}
	if err := sendBefore(ctx, l, wire.Ack{}); err != nil {
		if errors.Is(err, wire.ErrMaybeSent) {
			// The node may have read all of the commit, so the actor may run: it is unconfirmed, not called off.
			outcome = wire.OutcomeDetached
			l.Close()
			return started.Addr, nil, failed(context.WithoutCancel(ctx), what, err)
		}
		l.Reset()
		unregister()
		return wire.Addr{}, nil, failed(ctx, what, err)
	}
	outcome = wire.OutcomeDetached
	// Once the commit is queued, cancellation must not close the stream before the worker can confirm it.
	l.SetReadDeadline(time.Now().Add(max(time.Second, p.StartTimeout)))
	confirmed, err := l.Recv[wire.Ack]()
	if err != nil {
		l.Close()
		return started.Addr, nil, failed(context.WithoutCancel(ctx), what, err)
	}
	if err := confirmed.Error(ctx); err != nil {
		// The actor does not run, so its process is to end. Nobody has its address to stop it if it does not.
		outcome = wire.OutcomeDone
		l.Close()
		unregister()
		return wire.Addr{}, nil, err
	}
	l.SetReadDeadline(time.Time{})
	// The receipt lets a worker run code that might exit its OS process without overtaking the confirmation.
	// It is not a second commit: the worker also runs if this stream closes without the receipt.
	receiptCtx, cancelReceipt := context.WithTimeout(context.WithoutCancel(ctx), max(time.Second, p.StartTimeout))
	err = sendBefore(receiptCtx, l, wire.Ack{})
	cancelReceipt()
	if err != nil {
		context.Log(ctx).Debug("goproc: could not acknowledge startup confirmation", "process", started.Addr.String(), "error", err)
		l.Close()
	}
	if !start.Monitor {
		l.Close()
		return started.Addr, nil, nil
	}
	l.bind(watchCtx) // If that ended already, the Watch reports so.
	return started.Addr, p.watch(started.Addr, l), nil
}

// sendBefore sends msg on a stream that is not bound to a Context, unless ctx ends first. Unlike when the stream is bound
// to ctx, it stays open if ctx ends after msg was sent.
func sendBefore[T any](ctx context.Context, l *link, msg T) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		l.SetWriteDeadline(time.Unix(1, 0))
		close(done)
	})
	err := l.Send(msg)
	if !stop() {
		<-done
	}
	l.SetWriteDeadline(time.Time{})
	return err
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
		err := l.Send(msg)
		if err == nil {
			return l, nil
		}
		if wire.LocalFrameError(err) {
			p.Pool.put(to.Node, l)
			return nil, failed(ctx, to.String(), err)
		}
		l.Reset()
		if errors.Is(err, wire.ErrMaybeSent) {
			// The stream took all of the message before it failed, so the node may have it. Sending it again could
			// put it in the mailbox twice.
			return nil, l.failed(to.String(), err)
		}
		// The stream broke before it took all of the message, so the node does not have it: it is safe to send again.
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

// BeginAsk delivers the message before returning, preserving order with Send. Call wait exactly once on success,
// and Release the reply when done with it.
func (p Peers) BeginAsk(ctx context.Context, to wire.Addr, msg []byte, replyID uint64) (wait func() (wire.Reply, error), err error) {
	m := wire.Message{ID: to.ID, Msg: to.Msg, Payload: msg, ReplyID: replyID}
	if p.local(to) {
		if ctx.Err() != nil {
			return nil, Canceled(ctx)
		}
		return p.Local.BeginAsk(ctx, m)
	}
	l, err := p.dialNode(ctx, to.Node, to.String(), wire.RoleDeliver)
	if err != nil {
		return nil, err
	}
	if err := ask(l, to.String(), m); err != nil {
		l.Close()
		return nil, err
	}
	return func() (wire.Reply, error) {
		defer l.Close()
		r, err := l.Recv[wire.Reply]()
		switch {
		case err == nil:
			return r, nil
		case ctx.Err() != nil:
			return wire.Reply{}, Canceled(ctx)
		}
		err = fmt.Errorf("did not receive a reply to the question sent to %s: %w", to, err)
		return wire.Reply{}, errors.E(ctx, errors.CatProcess, errors.TypeNoReply, err)
	}, nil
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

// Link makes the actor at addr depend on peer, which is in this process. If the commit was sent, peer must install
// its side even if the worker's confirmation is lost.
func (p Peers) Link(ctx context.Context, addr, peer wire.Addr) (committed bool, err error) {
	l, err := p.dialNode(ctx, addr.Node, addr.String(), wire.RoleLink)
	if err != nil {
		return false, err
	}
	defer l.Close()
	if err := ask(l, addr.String(), wire.LinkTo{ID: addr.ID, Peer: peer}); err != nil {
		return false, err
	}
	if err := l.Send(wire.Ack{}); err != nil {
		l.Reset()
		// If the node may have read all of the commit, it may have installed its side.
		return errors.Is(err, wire.ErrMaybeSent), l.failed(addr.String(), err)
	}
	result, err := l.Recv[wire.Ack]()
	if err != nil {
		return true, l.failed(addr.String(), err)
	}
	err = result.Error(ctx)
	return err == nil, err
}

// Lookup returns the actor with this name.
func (p Peers) Lookup(ctx context.Context, name, jail string) (wire.Addr, error) {
	if ctx.Err() != nil {
		return wire.Addr{}, Canceled(ctx)
	}
	a, ok, err := p.Spawner.Lookup(ctx, name, jail)
	switch {
	case err != nil:
		return wire.Addr{}, err
	case !ok:
		return wire.Addr{}, errNoProc(ctx, fmt.Sprintf("a process named %q", name))
	}
	return a, nil
}

// Monitor watches an actor until it or ctx ends. If stop is true the actor is also asked to end. How the OS process of
// the actor exited is only asked for once it matters: when the node ends along with the actor, or the stream to it
// breaks.
func (p Peers) Monitor(ctx context.Context, a wire.Addr, stop bool) (*Watch, error) {
	w, err := p.monitor(ctx, a, stop)
	if errors.IsType(err, errors.TypeNoProc) || errors.IsType(err, errors.TypeNodeDown) {
		// During teardown, the actor may be unreachable before its registration or dedicated worker is gone.
		return &Watch{
			addr: a, spawner: p.Spawner, confirmTimeout: p.CancelGrace + workerExitConfirmTimeout,
			lateCtx: ctx, lateErr: err,
		}, nil
	}
	return w, err
}

func (p Peers) monitor(ctx context.Context, a wire.Addr, stop bool) (*Watch, error) {
	node, err := p.dialNode(ctx, a.Node, a.String(), wire.RoleMonitor)
	if err != nil {
		return nil, err
	}
	if err := ask(node, a.String(), wire.Target{ID: a.ID, Stop: stop}); err != nil {
		node.Close()
		return nil, err
	}
	return p.watch(a, node), nil
}

// MonitorFor is Monitor without stopping the actor, except that ctx only limits how long it takes to set up. The actor
// is watched until it or life ends.
func (p Peers) MonitorFor(ctx, life context.Context, a wire.Addr) (*Watch, error) {
	w, err := p.Monitor(ctx, a, false)
	if err != nil {
		return nil, err
	}
	if w.node == nil {
		w.lateCtx = life
		return w, nil
	}
	if !w.node.rebind(life) {
		return nil, Canceled(ctx) // That closed the stream.
	}
	return w, nil
}

func (p Peers) watch(a wire.Addr, node *link) *Watch {
	return &Watch{addr: a, node: node, spawner: p.Spawner, confirmTimeout: p.CancelGrace + workerExitConfirmTimeout}
}

// Stop asks an actor to end and waits until it has. It is not an error if there is no such actor.
func (p Peers) Stop(ctx context.Context, a wire.Addr) (err error) {
	// The node enforces the grace period, so this only triggers if the node itself does not respond. Then the spawner
	// kills its OS process, unless that is shared.
	limit, cancel := context.WithTimeout(ctx, p.CancelGrace+workerExitConfirmTimeout+time.Second)
	defer cancel()
	defer func() {
		if err != nil && ctx.Err() == nil && limit.Err() == context.DeadlineExceeded {
			if p.kill(ctx, a) {
				err = nil
				return
			}
			err = errors.E(ctx, errors.CatProcess, errors.TypeMonitor, fmt.Errorf("timed out waiting for %s to stop: %w", a, context.DeadlineExceeded))
		}
	}()

	w, err := p.Monitor(limit, a, true)
	if err != nil {
		return err
	}
	exit, ok := w.Wait()
	if !ok {
		return Canceled(limit)
	}
	if exit.Kind == wire.ExitMonitorFailed {
		// The actor's own process may have broken the monitor, so its end is confirmed by killing that instead.
		if ctx.Err() == nil && p.kill(ctx, a) {
			return nil
		}
		return errors.FromRemote(ctx, exit.Err)
	}
	return nil
}

// kill has the spawner kill the OS process of an actor that did not stop, and reports if the actor is gone after that.
func (p Peers) kill(ctx context.Context, a wire.Addr) bool {
	ctx, cancel := context.WithTimeout(ctx, workerExitConfirmTimeout)
	defer cancel()
	if err := p.Spawner.Kill(ctx, a); err != nil {
		context.Log(ctx).Error("goproc: could not kill the process of an actor that did not stop", "actor", a.String(), "error", err.Error())
		return false
	}
	return p.Spawner.WaitEnded(ctx, a) == nil
}

// Watch waits for an actor to end.
type Watch struct {
	addr           wire.Addr
	node           *link
	spawner        Spawner
	confirmTimeout time.Duration
	lateCtx        context.Context // Set instead of node if the monitor could not be attached.
	lateErr        error
}

// Wait returns how the actor ended. If its OS process ended with it, that is gone as well. ok is false if the Context
// that the Watch was created with ended first. Wait must be called once, as it also releases resources.
func (w *Watch) Wait() (exit wire.Exit, ok bool) {
	if w.node == nil {
		ctx, cancel := context.WithTimeout(w.lateCtx, w.confirmTimeout)
		defer cancel()
		err := w.spawner.WaitEnded(ctx, w.addr)
		if w.lateCtx.Err() != nil {
			return wire.Exit{}, false
		}
		if err != nil {
			return w.unconfirmed(w.lateCtx, errors.Join(w.lateErr, err)), true
		}
		gone := errNoProc(w.lateCtx, w.addr.String())
		return wire.Exit{Kind: wire.ExitNoProc, Failed: true, Err: errors.ToRemote(gone)}, true
	}
	defer w.Close()

	ctx := w.node.ctx
	exit, err := w.node.Recv[wire.Exit]()
	switch {
	case err == nil && !exit.NodeEnds:
		waitCtx, cancel := context.WithTimeout(ctx, w.confirmTimeout)
		defer cancel()
		if err := w.spawner.WaitEnded(waitCtx, w.addr); err != nil {
			if ctx.Err() != nil {
				return wire.Exit{}, false
			}
			return w.unconfirmed(ctx, err), true
		}
		return exit, true
	case err != nil && ctx.Err() != nil:
		return wire.Exit{}, false
	}

	waitCtx := ctx
	if err != nil {
		// A broken monitor stream does not prove that the worker (especially a shared worker) is dead.
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, w.confirmTimeout)
		defer cancel()
	}
	status, statusErr := w.spawner.Exited(waitCtx, w.addr.Node)
	switch {
	case ctx.Err() != nil:
		return wire.Exit{}, false
	case statusErr != nil:
		return w.unconfirmed(ctx, errors.Join(err, statusErr)), true
	case err == nil:
		return exit, true
	case status == "":
		status = "unknown exit status"
	}
	down := errors.E(ctx, errors.CatProcess, errors.TypeNodeDown, fmt.Errorf("the OS process running %s died: %s", w.addr, status))
	return wire.Exit{Kind: wire.ExitNodeDown, Failed: true, Err: errors.ToRemote(down)}, true
}

func (w *Watch) unconfirmed(ctx context.Context, err error) wire.Exit {
	lost := errors.E(ctx, errors.CatProcess, errors.TypeMonitor, fmt.Errorf("could not confirm the end of %s: %w", w.addr, err))
	return wire.Exit{Kind: wire.ExitMonitorFailed, Failed: true, Err: errors.ToRemote(lost)}
}

// Close stops watching.
func (w *Watch) Close() {
	if w.node != nil {
		w.node.Close()
	}
}
