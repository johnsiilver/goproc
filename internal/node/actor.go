package node

import (
	"bytes"
	"fmt"
	"reflect"
	"runtime/debug"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/call"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
)

// notifyTimeout limits how long a monitor that does not read can delay the end of an actor.
const notifyTimeout = time.Second

// Actor is a function with a mailbox that runs on this node.
type Actor struct {
	n       *node
	addr    wire.Addr
	fn      reflect.Value // func(context.Context, I, <-chan M) error
	arg     reflect.Value // I
	mailbox reflect.Value // chan M

	ctx    context.Context // What the function receives. Ends when it should return.
	cancel context.CancelCauseFunc
	done   chan struct{} // Closed when the actor has ended and its monitors know.

	// acks is held for reading while delivering a message, until the sender knows about it. The end of the actor, and so
	// of this process, waits for that.
	acks sync.RWMutex

	mu       sync.Mutex // Protects everything below.
	stopping bool
	ended    bool
	monitors map[*wire.Conn]struct{}
}

type actorKey struct{}

// Self returns the actor that ctx belongs to. ok is false if the code does not run in an actor.
func Self(ctx context.Context) (a *Actor, ok bool) {
	a, ok = ctx.Value(actorKey{}).(*Actor)
	return a, ok
}

// Addr returns what identifies the actor.
func (a *Actor) Addr() wire.Addr {
	return a.addr
}

// Follow stops the actor when the one that w watches ends in a way that matters for the relation. The returned channel
// receives how that one ended, and is closed without it if this actor ends first.
func (a *Actor) Follow(w *call.Watch, peer wire.Addr, relation wire.Relation) <-chan wire.Exit {
	ended := make(chan wire.Exit, 1)
	submit(
		a.ctx,
		func() {
			defer close(ended)
			exit, ok := w.Wait()
			if ok {
				ended <- exit
			}
			if !ok || (relation == wire.RelationLink && exit.Kind == wire.ExitNormal) {
				return
			}
			err := fmt.Errorf("%s, which this process depends on, ended: %s", peer, exit.Kind)
			if exit.Failed {
				err = fmt.Errorf("%w: %w", err, errors.FromRemote(a.ctx, exit.Err))
			}
			a.stop(errors.E(a.ctx, errors.CatProcess, errors.TypeLink, err))
		},
	)
	return ended
}

// Context returns a Context that ends when the actor does or is stopped.
func (a *Actor) Context() context.Context {
	return a.ctx
}

// run runs the function and ends the actor when it returns.
func (a *Actor) run() {
	returned := false
	defer func() {
		if returned {
			return
		}
		err := fmt.Errorf("%s called runtime.Goexit()", a.addr)
		if p := recover(); p != nil {
			err = fmt.Errorf("%s panicked: %v\n\n%s", a.addr, p, debug.Stack())
		}
		a.end(wire.ExitPanic, errors.E(a.ctx, errors.CatRemote, errors.TypePanic, err))
	}()

	out := a.fn.Call([]reflect.Value{reflect.ValueOf(a.ctx), a.arg, a.mailbox.Convert(a.fn.Type().In(2))})
	err, _ := out[0].Interface().(error)
	returned = true

	a.mu.Lock()
	stopping := a.stopping
	a.mu.Unlock()
	switch {
	case stopping:
		a.end(wire.ExitStopped, context.Cause(a.ctx))
	case err != nil:
		a.end(wire.ExitError, err)
	default:
		a.end(wire.ExitNormal, nil)
	}
}

// stop asks the function to return and makes sure that the actor ends.
func (a *Actor) stop(cause error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.stopping || a.ended {
		return
	}
	a.stopping = true
	a.cancel(cause)
	grace := a.n.config.CancelGrace

	submit(
		a.ctx,
		func() {
			timer := time.NewTimer(grace)
			defer timer.Stop()
			select {
			case <-a.done:
				return
			case <-timer.C:
			}
			err := fmt.Errorf("%s did not return within %v of being stopped: %w", a.addr, grace, cause)
			kind := wire.ExitKilled
			if a.n.config.Shared {
				kind = wire.ExitAbandoned
			}
			if a.end(kind, errors.E(a.ctx, errors.CatProcess, errors.TypeStopped, err)) && kind == wire.ExitKilled {
				a.n.finishAll() // The monitors must learn why.
				killSelf()
			}
		},
	)
}

// end removes the actor and tells its monitors. Only the first call does anything, which is the one that returns true.
func (a *Actor) end(kind wire.ExitKind, err error) bool {
	a.mu.Lock()
	if a.ended {
		a.mu.Unlock()
		return false
	}
	a.ended = true // From here on no monitors are added.
	a.mu.Unlock()

	a.cancel(err) // Makes senders that wait for space in the mailbox give up.
	a.n.remove(a)
	a.acks.Lock()
	a.acks.Unlock()

	exit := wire.Exit{Kind: kind, NodeEnds: !a.n.config.Shared}
	if err != nil {
		exit.Failed = true
		exit.Err = errors.ToRemote(err)
	}
	a.mu.Lock()
	for conn := range a.monitors {
		conn.SetWriteDeadline(time.Now().Add(notifyTimeout))
		conn.Send(exit) // A monitor that is gone does not care.
	}
	a.mu.Unlock()
	close(a.done)

	if kind != wire.ExitKilled { // In that case the caller kills us.
		a.n.finish()
	}
	return true
}

// attach makes conn receive Exit when the actor ends. announce is called first, and nothing is sent on conn while it
// runs. ok is false if the actor already ended, in which case announce is not called.
func (a *Actor) attach(conn *wire.Conn, announce func() error) (ok bool, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.ended {
		return false, nil
	}
	if err := announce(); err != nil {
		return true, err
	}
	a.monitors[conn] = struct{}{}
	return true, nil
}

// detach waits for a monitor to be gone and then forgets about it.
func (a *Actor) detach(conn *wire.Conn) {
	waitGone(conn)

	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.monitors, conn)
}

// waitGone returns when the other side closes a stream on which it has nothing left to send.
func waitGone(conn *wire.Conn) {
	conn.Recv[wire.Ack]()
}

// add creates an actor that is not running yet. mailbox is a chan M for an fn that receives from a <-chan M.
func (n *node) add(ctx context.Context, name string, fn, arg, mailbox reflect.Value) *Actor {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.nextID++
	a := &Actor{
		n:        n,
		addr:     wire.Addr{Func: name, Msg: target.TypeFrom(mailbox.Type().Elem()), Node: n.args.Env.NodeID, ID: n.nextID},
		fn:       fn,
		arg:      arg,
		mailbox:  mailbox,
		done:     make(chan struct{}),
		monitors: map[*wire.Conn]struct{}{},
	}
	ctx, a.cancel = context.WithCancelCause(ctx)
	a.ctx = context.WithValue(ctx, actorKey{}, a)
	n.actors[a.addr.ID] = a
	return a
}

// remove makes an actor unreachable. If it had a name, that can be used again afterwards.
func (n *node) remove(a *Actor) {
	n.mu.Lock()
	delete(n.actors, a.addr.ID)
	n.mu.Unlock()

	if !n.config.Shared {
		return // The spawner removes it when this process ends.
	}
	if err := n.peers.Ended(context.WithoutCancel(a.ctx), a.addr); err != nil {
		context.Log(a.ctx).Error("goproc: could not report the end of a process", "process", a.addr.String(), "error", err.Error())
	}
}

func (n *node) actor(ctx context.Context, id uint64) (*Actor, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	a, ok := n.actors[id]
	if !ok {
		return nil, n.errNoProc(ctx, id)
	}
	return a, nil
}

func (n *node) errNoProc(ctx context.Context, id uint64) error {
	return errors.E(ctx, errors.CatProcess, errors.TypeNoProc, fmt.Errorf("process <%d.%d> does not exist", n.args.Env.NodeID, id))
}

// serveStart starts an actor. If that fails, this process has no purpose anymore.
func (n *node) serveStart(ctx context.Context, conn *wire.Conn) {
	start, err := conn.Recv[wire.Start]()
	if err != nil {
		n.finish()
		return
	}
	a, err := n.start(start.Origin.Attach(ctx), start)
	start.Release()
	if err != nil {
		conn.Send(wire.Started{Ack: wire.NewAck(err)})
		n.finish()
		return
	}

	// The caller confirms that it still wants this. If it gave up, it will assume that the function never ran.
	err = conn.Send(wire.Started{Addr: a.addr})
	if err == nil {
		conn.SetReadDeadline(time.Now().Add(n.config.StartTimeout))
		_, err = conn.Recv[wire.Ack]()
		conn.SetReadDeadline(time.Time{})
	}
	if err != nil {
		a.end(wire.ExitStopped, errors.E(ctx, errors.CatProcess, errors.TypeStopped, fmt.Errorf("the caller is gone: %w", err)))
		return
	}

	if !start.Monitor {
		submit(a.ctx, a.run)
		return
	}
	// Before the function runs, so that its end cannot be missed.
	ok, _ := a.attach(conn, func() error { return nil })
	submit(a.ctx, a.run)
	if ok {
		a.detach(conn)
	}
}

// start creates an actor that is ready to run.
func (n *node) start(ctx context.Context, start wire.Start) (*Actor, error) {
	name := start.Func.Name
	fn, err := start.Func.Func()
	if err == nil && !isActor(fn.Type()) {
		err = fmt.Errorf("it has type %s, which is not func(context.Context, I, <-chan M) error", fn.Type())
	}
	if err != nil {
		// Cannot happen, as the parent verified that we run the same executable.
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeExecutableMismatch, errors.Permanent(fmt.Errorf("process function %s: %w", name, err)))
	}
	if start.Mailbox < 0 {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(fmt.Errorf("the mailbox cannot have a negative size")))
	}
	arg := reflect.New(fn.Type().In(1))
	if err := n.codec.Unmarshal(start.Arg, arg.Interface()); err != nil {
		return nil, errCodec(ctx, name, "decode the argument", err)
	}
	mailbox := reflect.MakeChan(reflect.ChanOf(reflect.BothDir, fn.Type().In(2).Elem()), start.Mailbox)

	a := n.add(ctx, name, fn, arg.Elem(), mailbox)
	var w *call.Watch
	if start.Relation != wire.UnknownRelation {
		w, err = n.peers.Monitor(a.ctx, start.Peer, false)
	}
	if err != nil {
		a.cancel(err) // Also closes the Watch.
		n.mu.Lock()
		defer n.mu.Unlock()
		delete(n.actors, a.addr.ID)
		return nil, err
	}
	if w != nil {
		a.Follow(w, start.Peer, start.Relation)
	}
	return a, nil
}

// question is a message that somebody waits for the reply to. The reply goes to local if that is set, and on conn
// otherwise.
type question struct {
	local chan []byte // An asker in this process. It has room for the one reply.

	mu   sync.Mutex // Held while sending on conn.
	conn *wire.Conn
}

// answer passes on the reply to the asker. p is not used once it returns.
func (q *question) answer(p []byte) error {
	if q.local != nil {
		q.local <- bytes.Clone(p) // Never blocks: a question is answered once.
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.conn.Send(wire.Reply{Payload: p})
}

// serveDeliver puts messages in mailboxes, one after the other. They can be for different actors.
func (n *node) serveDeliver(ctx context.Context, conn *wire.Conn) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// EOF is how the sender gives up. That only matters while a message waits for space in a mailbox or for its reply,
	// so the stream is read on this goroutine until then.
	in := &reader[wire.Message]{ctx: ctx, cancel: cancel, conn: conn}
	for {
		msg, ok := in.next()
		if !ok || !n.handle(ctx, in, msg) {
			return
		}
	}
}

// handle puts a message in a mailbox and releases its payload. If a reply is expected, it waits until nobody needs the
// stream for that anymore. ctx must end when the sender is gone, once in.watch() was called. It returns false if the
// stream can't be used for another message.
func (n *node) handle(ctx context.Context, in *reader[wire.Message], msg wire.Message) bool {
	conn := in.conn
	a, err := n.actor(ctx, msg.ID)
	if err != nil {
		msg.Release()
		return conn.Send(wire.NewAck(err)) == nil
	}

	a.acks.RLock()
	if msg.ReplyID == 0 {
		defer a.acks.RUnlock()
		return conn.Send(wire.NewAck(n.deliver(ctx, a, msg, in.watch))) == nil
	}

	// The reply is awaited until the sender is gone, which only reading the stream shows.
	in.watch()
	q := &question{conn: conn}
	q.mu.Lock() // The reply can come before we have sent the Ack.
	n.mu.Lock()
	n.replies[msg.ReplyID] = q
	n.mu.Unlock()
	defer n.takeQuestion(msg.ReplyID)

	err = n.deliver(ctx, a, msg, in.watch)
	if sendErr := conn.Send(wire.NewAck(err)); err == nil {
		err = sendErr
	}
	q.mu.Unlock()
	a.acks.RUnlock()
	if err == nil {
		chans.Get(ctx, a.done)
	}
	return false
}

// isActor reports if t is the type of a function that runs as an actor.
func isActor(t reflect.Type) bool {
	return t.NumIn() == 3 && t.In(0) == ctxType && t.In(2).Kind() == reflect.Chan && t.In(2).ChanDir()&reflect.RecvDir != 0 &&
		t.NumOut() == 1 && t.Out(0) == errType && !t.IsVariadic()
}

// deliver decodes a message, releases its payload and puts the message in the mailbox. If that is full, it calls wait
// and then waits for space until ctx or the actor ends. Decoding copies the message, so an actor in this process never
// shares memory with the sender.
func (n *node) deliver(ctx context.Context, a *Actor, msg wire.Message, wait func()) error {
	if msg.Msg != a.addr.Msg {
		msg.Release()
		err := fmt.Errorf("messages to %s %s", a.addr, target.Mismatch(a.addr.Msg, msg.Msg))
		return errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}
	m := reflect.New(a.mailbox.Type().Elem())
	err := n.codec.Unmarshal(msg.Payload, m.Interface())
	msg.Release()
	if err != nil {
		return errCodec(ctx, a.addr.Func, "decode a message", err)
	}
	if a.ctx.Err() != nil {
		return n.errNoProc(a.ctx, msg.ID)
	}
	if a.mailbox.TrySend(m.Elem()) {
		return nil
	}

	wait()
	// Stop waiting for space in the mailbox when the actor ends or the sender gives up.
	putCtx, cancel := context.WithCancel(a.ctx)
	defer cancel()
	defer context.AfterFunc(ctx, cancel)()
	if !put(putCtx, a.mailbox, m.Elem()) {
		return n.errNoProc(a.ctx, msg.ID)
	}
	return nil
}

// put sends v on ch unless ctx ends first, and reports if it did. It stands in for chans.Put(), which needs to know the
// type of ch when it is compiled. The type of a mailbox is only known through reflect.
func put(ctx context.Context, ch, v reflect.Value) bool {
	cases := []reflect.SelectCase{
		{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ctx.Done())},
		{Dir: reflect.SelectSend, Chan: ch, Send: v},
	}
	chosen, _, _ := reflect.Select(cases)
	return chosen == 1
}

// takeQuestion removes and returns a question. ok is false if there is none, such as when it was already answered.
func (n *node) takeQuestion(id uint64) (q *question, ok bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	q, ok = n.replies[id]
	delete(n.replies, id)
	return q, ok
}

// serveReply passes on the reply to a message that was sent to an actor on this node, for a replier in another process.
func (n *node) serveReply(ctx context.Context, conn *wire.Conn) {
	answer, err := conn.Recv[wire.Answer]()
	if err != nil {
		return
	}
	err = n.Answer(ctx, answer)
	answer.Release()
	conn.Send(wire.NewAck(err))
}

// Deliver implements call.Local. A sender in this process calls it directly.
func (n *node) Deliver(ctx context.Context, msg wire.Message) error {
	a, err := n.actor(ctx, msg.ID)
	if err != nil {
		return err
	}
	a.acks.RLock()
	defer a.acks.RUnlock()
	if err := n.deliver(ctx, a, msg, func() {}); err != nil {
		if ctx.Err() != nil {
			return call.Canceled(ctx)
		}
		return err
	}
	return nil
}

// Ask implements call.Local. An asker in this process calls it directly.
func (n *node) Ask(ctx context.Context, msg wire.Message) (wire.Reply, error) {
	a, err := n.actor(ctx, msg.ID)
	if err != nil {
		return wire.Reply{}, err
	}
	q := &question{local: make(chan []byte, 1)}
	n.mu.Lock()
	n.replies[msg.ReplyID] = q
	n.mu.Unlock()
	defer n.takeQuestion(msg.ReplyID)

	a.acks.RLock()
	err = n.deliver(ctx, a, msg, func() {})
	a.acks.RUnlock()
	switch {
	case err != nil && ctx.Err() != nil:
		return wire.Reply{}, call.Canceled(ctx)
	case err != nil:
		return wire.Reply{}, err
	}

	select {
	case p := <-q.local:
		return wire.Reply{Payload: p}, nil
	case <-ctx.Done():
		return wire.Reply{}, call.Canceled(ctx)
	case <-a.done:
	}
	// A reply is sent before the actor's function returns, so one that came is in there by now.
	if p, ok, _ := chans.TryGet(q.local); ok {
		return wire.Reply{Payload: p}, nil
	}
	return wire.Reply{}, call.NoReply(ctx, a.addr)
}

// Answer implements call.Local. A replier in this process calls it directly.
func (n *node) Answer(ctx context.Context, answer wire.Answer) error {
	q, ok := n.takeQuestion(answer.ReplyID)
	var err error
	if ok {
		err = q.answer(answer.Payload)
	}
	if !ok || err != nil {
		return errors.E(ctx, errors.CatProcess, errors.TypeNoReply, fmt.Errorf("already replied, or nobody waits for the reply anymore"))
	}
	return nil
}

// serveMonitor reports the end of an actor, after asking for it if requested.
func (n *node) serveMonitor(ctx context.Context, conn *wire.Conn) {
	sel, err := conn.Recv[wire.Target]()
	if err != nil {
		return
	}
	a, err := n.actor(ctx, sel.ID)
	if err != nil {
		conn.Send(wire.NewAck(err))
		return
	}
	ok, err := a.attach(conn, func() error { return conn.Send(wire.Ack{}) })
	if !ok {
		conn.Send(wire.NewAck(n.errNoProc(ctx, sel.ID)))
		return
	}
	if sel.Stop { // Also if the requester is gone already.
		a.stop(errors.E(ctx, errors.CatProcess, errors.TypeStopped, fmt.Errorf("%s was stopped", a.addr)))
	}
	if err == nil {
		a.detach(conn)
	}
}

// serveLink makes an actor on this node depend on another one.
func (n *node) serveLink(ctx context.Context, conn *wire.Conn) {
	link, err := conn.Recv[wire.LinkTo]()
	if err != nil {
		return
	}
	a, err := n.actor(ctx, link.ID)
	if err != nil {
		conn.Send(wire.NewAck(err))
		return
	}
	w, err := n.peers.Monitor(a.ctx, link.Peer, false)
	if err == nil {
		a.Follow(w, link.Peer, wire.RelationLink)
	}
	conn.Send(wire.NewAck(err))
}
