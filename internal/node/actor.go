package node

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"reflect"
	"runtime/debug"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/retry/exponential"
	"github.com/gostdlib/base/values/chans"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/call"
	"github.com/johnsiilver/goproc/internal/sock"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
)

// notifyTimeout limits how long a stalled delivery or monitor stream can delay the end of an actor.
const notifyTimeout = time.Second

// endedRetryTimeout is how long a shared process keeps trying to report the end of an actor to the runtime.
const endedRetryTimeout = time.Minute

const (
	// MaxMailbox is the most messages that a mailbox can have room for.
	MaxMailbox = 1 << 24
	// MaxMailboxBytes limits the buffer of a mailbox, which is allocated in full when the actor is created.
	MaxMailboxBytes = 64 << 20
)

// CheckMailbox returns an error if a mailbox with room for n messages of type elem is too large to create.
func CheckMailbox(n int, elem reflect.Type) error {
	switch {
	case n < 0:
		return fmt.Errorf("the mailbox cannot have a negative size")
	case n > MaxMailbox:
		return fmt.Errorf("the mailbox cannot have room for more than %d messages, not %d", MaxMailbox, n)
	case n > 0 && elem.Size() > MaxMailboxBytes/uintptr(n):
		return fmt.Errorf("a mailbox for %d messages of type %s would need more than %d bytes", n, elem, MaxMailboxBytes)
	}
	return nil
}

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
	askers   map[*wire.Conn]struct{} // Delivery streams that wait for a reply until this actor ends.
	links    map[actorID]struct{}    // The actors that this one is linked to, see Follow().
}

// actorID identifies an actor within a runtime.
type actorID struct{ node, id uint64 }

func idOf(a wire.Addr) actorID {
	return actorID{node: a.Node, id: a.ID}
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
// receives how that one ended, and is closed without it if this actor ends first. There is one link to an actor at
// most: if this one already has it, w is closed and so is the channel.
func (a *Actor) Follow(w *call.Watch, peer wire.Addr, relation wire.Relation) <-chan wire.Exit {
	return a.follow(w, peer, relation, false)
}

// FollowOrWatch is Follow, except that if this actor already has a link to peer, w still reports how peer ended on the
// returned channel, without stopping this actor, rather than being closed. A process that started peer linked to it,
// and was asked to monitor it, then still learns how it ended if a Link() linked them first.
func (a *Actor) FollowOrWatch(w *call.Watch, peer wire.Addr) <-chan wire.Exit {
	return a.follow(w, peer, wire.RelationLink, true)
}

func (a *Actor) follow(w *call.Watch, peer wire.Addr, relation wire.Relation, watch bool) <-chan wire.Exit {
	ended := make(chan wire.Exit, 1)
	link := relation == wire.RelationLink
	if link {
		a.mu.Lock()
		_, dup := a.links[idOf(peer)]
		a.links[idOf(peer)] = struct{}{}
		a.mu.Unlock()
		switch {
		case dup && watch:
			submit(a.ctx, func() {
				defer close(ended)
				if exit, ok := w.Wait(); ok {
					ended <- exit
				}
			})
			return ended
		case dup:
			w.Close()
			close(ended)
			return ended
		}
	}
	submit(
		a.ctx,
		func() {
			defer close(ended)
			exit, ok := w.Wait()
			if link {
				a.mu.Lock()
				delete(a.links, idOf(peer))
				a.mu.Unlock()
			}
			if ok {
				ended <- exit
			}
			if !ok || (link && exit.Kind == wire.ExitNormal) {
				return
			}
			err := fmt.Errorf("%s, which this process depends on, exited or is no longer reachable: %s", peer, exit.Kind)
			if exit.Failed {
				err = fmt.Errorf("%w: %w", err, errors.FromRemote(a.ctx, exit.Err))
			}
			a.stop(errors.E(a.ctx, errors.CatProcess, errors.TypeLink, err))
		},
	)
	return ended
}

// Linked reports if the actor is linked to peer, see Follow().
func (a *Actor) Linked(peer wire.Addr) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, ok := a.links[idOf(peer)]
	return ok
}

// Context returns a Context that ends when the actor does or is stopped.
func (a *Actor) Context() context.Context {
	return a.ctx
}

// run runs the function and ends the actor when it returns.
func (a *Actor) run() {
	a.mu.Lock()
	ended := a.ended
	a.mu.Unlock()
	if ended {
		return
	}

	returned := false
	defer func() {
		if returned {
			return
		}
		err := fmt.Errorf("%s called runtime.Goexit()", a.addr)
		if p := recover(); p != nil {
			err = fmt.Errorf("%s panicked: %v\n\n%s", a.addr, p, debug.Stack())
		}
		// Once stopped, it ended because of that, as when it returns an error then; the error says how.
		kind := wire.ExitPanic
		a.mu.Lock()
		if a.stopping {
			kind = wire.ExitStopped
		}
		a.mu.Unlock()
		a.end(kind, errors.E(a.ctx, errors.CatRemote, errors.TypePanic, err))
	}()

	out := a.fn.Call([]reflect.Value{reflect.ValueOf(a.ctx), a.arg, a.mailbox.Convert(a.fn.Type().In(2))})
	err, _ := out[0].Interface().(error)
	a.mu.Lock()
	stopping := a.stopping
	a.mu.Unlock()
	kind := wire.ExitNormal
	switch {
	case stopping:
		kind, err = wire.ExitStopped, context.Cause(a.ctx)
	case err != nil:
		kind = wire.ExitError
	}
	a.end(kind, err)
	returned = true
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
	monitors := a.monitors
	a.monitors = nil
	a.mu.Unlock()

	a.cancel(err) // Makes senders that wait for space in the mailbox give up.
	drained := a.n.remove(a)
	a.acks.Lock()
	a.acks.Unlock()

	exit := wire.Exit{Kind: kind, NodeEnds: !a.n.config.Shared}
	if err != nil {
		exit.Failed = true
		exit.Err = errors.ToRemote(err)
	}
	// Every monitor is told, although the Context of the actor ended.
	ctx := context.WithoutCancel(a.ctx)
	sent := context.Pool(ctx).Default().Group()
	deadline := time.Now().Add(notifyTimeout)
	for conn := range monitors {
		sent.Go(
			ctx,
			func(context.Context) error {
				conn.SetWriteDeadline(deadline)
				sendErr := conn.Send(exit)
				if wire.LocalFrameError(sendErr) {
					fallback := exit
					fallback.Err = errors.ToRemote(errCodec(a.ctx, a.addr.Func, "encode the exit diagnostic", sendErr))
					sendErr = conn.Send(fallback)
				}
				if sendErr != nil {
					context.Log(a.ctx).Debug("goproc: could not notify monitor", "process", a.addr.String(), "error", sendErr)
					conn.Reset()
					return nil
				}
				conn.CloseWrite()
				return nil
			},
		)
	}
	sent.Wait(ctx)
	if drained != nil {
		sock.Finish(a.drainStreams(monitors), finishTimeout)
		drained()
	}
	if kind != wire.ExitKilled { // In that case the caller kills us.
		a.n.finish()
	}
	close(a.done)
	return true
}

// drainStreams returns the streams whose last messages must reach the other side before a shared worker may retire:
// the monitors, which are told how the actor ended, and the askers, to which it may have replied just before.
func (a *Actor) drainStreams(monitors map[*wire.Conn]struct{}) []*wire.Conn {
	a.mu.Lock()
	defer a.mu.Unlock()
	conns := make([]*wire.Conn, 0, len(monitors)+len(a.askers))
	for conn := range monitors {
		conns = append(conns, conn)
	}
	for conn := range a.askers {
		conns = append(conns, conn)
	}
	return conns
}

// addAsker keeps conn until the actor ends, as a reply may still be on its way on it then. It returns false if the
// actor already ended.
func (a *Actor) addAsker(conn *wire.Conn) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.ended {
		return false
	}
	if a.askers == nil {
		a.askers = map[*wire.Conn]struct{}{}
	}
	a.askers[conn] = struct{}{}
	return true
}

func (a *Actor) removeAsker(conn *wire.Conn) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.askers, conn)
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
	for {
		if _, err := conn.Recv[wire.Ack](); err != nil {
			return
		}
	}
}

// add creates an actor that is not running yet. mailbox is a chan M for an fn that receives from a <-chan M.
func (n *node) add(ctx context.Context, name string, fn, arg, mailbox reflect.Value) *Actor {
	n.mu.Lock()
	defer n.mu.Unlock()

	id := n.newActorID()
	a := &Actor{
		n:        n,
		addr:     wire.Addr{Runtime: n.args.Env.RuntimeID, Func: name, Msg: target.TypeFrom(mailbox.Type().Elem()), Node: n.args.Env.NodeID, ID: id},
		fn:       fn,
		arg:      arg,
		mailbox:  mailbox,
		done:     make(chan struct{}),
		monitors: map[*wire.Conn]struct{}{},
		links:    map[actorID]struct{}{},
	}
	ctx, a.cancel = context.WithCancelCause(ctx)
	a.ctx = context.WithValue(ctx, actorKey{}, a)
	n.actors[a.addr.ID] = a
	return a
}

// newActorID returns an ID that no actor of this process has. It is random, so that the address of one actor says
// nothing about that of another, which a worker could otherwise reach or register before whoever started it. n.mu must
// be held.
func (n *node) newActorID() uint64 {
	var b [8]byte
	for {
		rand.Read(b[:])
		if id := binary.LittleEndian.Uint64(b[:]); id != 0 && n.actors[id] == nil {
			return id
		}
	}
}

// remove makes an actor unreachable and frees its name. If it returns a function, call it after sending monitor exits.
func (n *node) remove(a *Actor) (drained func()) {
	n.mu.Lock()
	delete(n.actors, a.addr.ID)
	n.mu.Unlock()

	if !n.config.Shared {
		return nil // The spawner removes it when this process ends.
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(a.ctx), n.config.StartTimeout)
	defer cancel()
	var err error
	if n.limited != nil {
		drained, err = n.control.EndActor(ctx, a.addr)
	} else {
		err = n.control.Ended(ctx, a.addr)
	}
	switch {
	case err == nil:
		return drained
	case errors.Is(err, errors.ErrPermanent):
		context.Log(a.ctx).Error("goproc: could not report the end of a process", "process", a.addr.String(), "error", err.Error())
		return nil
	}
	// Until the runtime knows, the name of the actor stays taken, and in a limited pool so does its slot. It forgets an
	// actor once, so trying again is safe. That happens once the monitors know, as the runtime may end this process then.
	return func() { submit(a.ctx, func() { n.reportEnded(a) }) }
}

// reportEnded keeps trying to tell the runtime that an actor ended, for a while.
func (n *node) reportEnded(a *Actor) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(a.ctx), endedRetryTimeout)
	defer cancel()
	boff, err := exponential.New()
	if err == nil {
		err = boff.Retry(
			ctx,
			func(ctx context.Context, _ exponential.Record) error {
				attempt, cancel := context.WithTimeout(ctx, n.config.StartTimeout)
				defer cancel()
				return n.control.Ended(attempt, a.addr)
			},
		)
	}
	if err != nil {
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
	if err != nil {
		conn.Send(wire.Started{Ack: wire.NewAck(err)})
		n.finish()
		return
	}

	prepare, cancel := context.WithTimeout(a.ctx, n.config.StartTimeout)
	defer cancel()
	commit, release, err := n.control.PrepareActor(prepare, a.addr, start.Lease)
	if err == nil && prepare.Err() != nil {
		release()
		err = call.Canceled(prepare)
	}
	if err != nil {
		err = internalStartupError(a.ctx, prepare, err, errors.TypeSpawn, "prepare actor startup")
		conn.Send(wire.Started{Ack: wire.NewAck(err)})
		a.end(wire.ExitStopped, err)
		return
	}
	// The caller commits the start. The spawner then hands off the worker's lifetime so a lost lease cannot kill it.
	err = conn.Send(wire.Started{Addr: a.addr})
	if err == nil {
		conn.SetReadDeadline(time.Now().Add(n.config.StartTimeout))
		_, err = conn.Recv[wire.Ack]()
		conn.SetReadDeadline(time.Time{})
	}
	if err != nil {
		release()
		cancel()
		a.end(wire.ExitStopped, errors.E(ctx, errors.CatProcess, errors.TypeStopped, fmt.Errorf("the caller is gone: %w", err)))
		return
	}
	err = commit()
	release()
	if err != nil {
		err = internalStartupError(a.ctx, prepare, err, errors.TypeSpawn, "commit actor startup")
	}
	cancel()
	if err != nil {
		sendDeliveryAck(conn, err)
		a.end(wire.ExitStopped, err)
		return
	}

	if !start.Monitor {
		n.awaitStartReceipt(conn, sendDeliveryAck(conn, nil))
		submit(a.ctx, a.run)
		return
	}
	// A monitor exit cannot overtake the confirmation.
	ok, err := a.attach(conn, func() error { return sendDeliveryAck(conn, nil) })
	if !ok {
		sendDeliveryAck(conn, n.errNoProc(ctx, a.addr.ID))
		return
	}
	n.awaitStartReceipt(conn, err)
	submit(a.ctx, a.run)
	if err == nil {
		a.detach(conn)
	}
}

// awaitStartReceipt lets an actor exit immediately without losing its confirmation. The start is already committed,
// so losing the receipt only means the caller is gone or could not read the confirmation.
func (n *node) awaitStartReceipt(conn *wire.Conn, sendErr error) {
	if sendErr != nil {
		conn.Reset()
		return
	}
	if conn.SetReadDeadline(time.Now().Add(n.config.StartTimeout)) == nil {
		conn.Recv[wire.Ack]()
		conn.SetReadDeadline(time.Time{})
	}
}

// start creates an actor for start that is ready to run, and releases start.
func (n *node) start(ctx context.Context, start wire.Start) (*Actor, error) {
	decoding := false
	defer func() {
		if !decoding {
			start.Release()
		}
	}()
	name := start.Func.Name
	fn, err := start.Func.Func()
	if err == nil && !isActor(fn.Type()) {
		err = fmt.Errorf("it has type %s, which is not func(context.Context, I, <-chan M) error", fn.Type())
	}
	if err != nil {
		// Cannot happen, as the parent verified that we run the same executable.
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeExecutableMismatch, errors.Permanent(fmt.Errorf("process function %s: %w", name, err)))
	}
	// The caller checked this as well, but an oversized mailbox would take down the actors that share this process.
	elem := fn.Type().In(2).Elem()
	if err := CheckMailbox(start.Mailbox, elem); err != nil {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}
	arg := reflect.New(fn.Type().In(1))
	decoding = true // Decode releases start.
	if err := wire.Decode(n.codec, start, arg.Interface()); err != nil {
		return nil, errCodec(ctx, name, "decode the argument", err)
	}
	mailbox := reflect.MakeChan(reflect.ChanOf(reflect.BothDir, elem), start.Mailbox)

	a := n.add(ctx, name, fn, arg.Elem(), mailbox)
	var w *call.Watch
	if start.Relation != wire.UnknownRelation {
		w, err = n.watchFor(ctx, a, start.Peer)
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

// watchFor watches the actor at peer for as long as a lives. A peer that does not respond holds up setting that up for
// StartTimeout at most.
func (n *node) watchFor(ctx context.Context, a *Actor, peer wire.Addr) (*call.Watch, error) {
	setup, cancel := context.WithTimeout(a.ctx, n.config.StartTimeout)
	defer cancel()
	w, err := n.peers.MonitorFor(setup, a.ctx, peer)
	switch {
	case err == nil:
	case a.ctx.Err() != nil:
		err = n.errNoProc(ctx, a.addr.ID)
	case setup.Err() != nil && errors.IsType(err, errors.TypeCanceled):
		err = errors.E(ctx, errors.CatProcess, errors.TypeNodeDown, fmt.Errorf("%s did not respond within %v", peer, n.config.StartTimeout))
	}
	return w, err
}

// question is a message that somebody waits for the reply to. The reply goes to local if that is set, and on conn
// otherwise.
type question struct {
	local chan []byte // An asker in this process. It has room for the one reply.

	mu   sync.Mutex // Held while sending on conn.
	conn *wire.Conn
}

// answer passes on the reply to the asker. p is not used once it returns. The question was taken, so if the reply is not
// sent the asker is told that none comes.
func (q *question) answer(ctx context.Context, p []byte) error {
	if q.local != nil {
		q.local <- bytes.Clone(p) // Never blocks, as a question is answered once. So this works even if ctx ended.
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if ctx.Err() != nil {
		q.conn.Reset()
		return call.Canceled(ctx)
	}
	if d, ok := ctx.Deadline(); ok {
		if err := q.conn.SetWriteDeadline(d); err != nil {
			q.conn.Reset()
			return err
		}
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		if err := q.conn.SetWriteDeadline(time.Unix(1, 0)); err != nil {
			q.conn.Reset()
		}
		close(done)
	})
	err := q.conn.Send(wire.Reply{Payload: p})
	if !stop() {
		<-done
	}
	q.conn.SetWriteDeadline(time.Time{})
	if err != nil {
		q.conn.Reset()
		if ctx.Err() != nil {
			return call.Canceled(ctx)
		}
	}
	return err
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
		return sendDeliveryAck(conn, err) == nil
	}

	a.acks.RLock()
	if msg.ReplyID == 0 {
		defer a.acks.RUnlock()
		return sendDeliveryAck(conn, n.deliver(ctx, a, msg, in.watch)) == nil
	}

	// The reply is awaited until the sender is gone, which only reading the stream shows.
	in.watch()
	if !a.addAsker(conn) {
		a.acks.RUnlock()
		msg.Release()
		return sendDeliveryAck(conn, n.errNoProc(ctx, msg.ID)) == nil
	}
	defer a.removeAsker(conn)
	q := &question{conn: conn}
	q.mu.Lock() // The reply can come before we have sent the Ack.
	if !n.addQuestion(msg.ReplyID, q) {
		q.mu.Unlock()
		a.acks.RUnlock()
		msg.Release()
		return sendDeliveryAck(conn, errReplyIDTaken(ctx)) == nil
	}
	defer n.dropQuestion(msg.ReplyID, q)

	err = n.deliver(ctx, a, msg, in.watch)
	if sendErr := sendDeliveryAck(conn, err); err == nil {
		err = sendErr
	}
	q.mu.Unlock()
	a.acks.RUnlock()
	if err == nil {
		chans.Get(ctx, a.done)
	}
	return false
}

// sendDeliveryAck bounds the time a stalled sender can hold up the exit of an actor.
func sendDeliveryAck(conn *wire.Conn, err error) error {
	if e := conn.SetWriteDeadline(time.Now().Add(notifyTimeout)); e != nil {
		return e
	}
	if e := conn.Send(wire.NewAck(err)); e != nil {
		return e
	}
	return conn.SetWriteDeadline(time.Time{})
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
	if err := wire.Decode(n.codec, msg, m.Interface()); err != nil {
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

// maxRetiredReplies is how many reply IDs of questions that ended a node remembers, so that they are not used again.
const maxRetiredReplies = 1 << 14

// addQuestion makes q the question with reply ID id, unless another question has or had that ID. A responder that was
// passed the ID could otherwise ask a question of its own with it, and be sent the reply that was meant for the asker.
// Reply IDs are random, so an asker never picks one that was used by chance.
func (n *node) addQuestion(id uint64, q *question) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	if _, ok := n.replies[id]; ok {
		return false
	}
	if _, ok := n.retired[id]; ok {
		return false
	}
	n.replies[id] = q
	return true
}

// retire remembers that a question with reply ID id ended, forgetting the oldest one that did. n.mu must be held.
func (n *node) retire(id uint64) {
	if n.retired == nil {
		n.retired = make(map[uint64]struct{}, maxRetiredReplies)
	}
	if _, ok := n.retired[id]; ok {
		return
	}
	if len(n.retiredOrder) == maxRetiredReplies {
		delete(n.retired, n.retiredOrder[0])
		n.retiredOrder = n.retiredOrder[1:]
	}
	n.retired[id] = struct{}{}
	n.retiredOrder = append(n.retiredOrder, id)
}

// takeQuestion removes and returns a question. ok is false if there is none, such as when it was already answered.
func (n *node) takeQuestion(id uint64) (q *question, ok bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	q, ok = n.replies[id]
	if ok {
		delete(n.replies, id)
		n.retire(id)
	}
	return q, ok
}

// dropQuestion removes q, if it still is the question with reply ID id.
func (n *node) dropQuestion(id uint64, q *question) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.replies[id] == q {
		delete(n.replies, id)
		n.retire(id)
	}
}

func errReplyIDTaken(ctx context.Context) error {
	return errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(fmt.Errorf("the reply ID is in use, or was used")))
}

// serveReply passes on the reply to a message that was sent to an actor on this node, for a replier in another process.
func (n *node) serveReply(ctx context.Context, conn *wire.Conn) {
	answer, err := conn.Recv[wire.Answer]()
	if err != nil {
		return
	}
	// The replier ends the stream if it gives up, which only reading it shows.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ended := receive[wire.Ack](ctx, cancel, conn)
	err = n.Answer(ctx, answer)
	answer.Release()
	conn.SetReadDeadline(time.Unix(1, 0))
	for range ended {
	}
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

// BeginAsk implements call.Local. An asker in this process calls it directly.
func (n *node) BeginAsk(ctx context.Context, msg wire.Message) (func() (wire.Reply, error), error) {
	a, err := n.actor(ctx, msg.ID)
	if err != nil {
		return nil, err
	}
	q := &question{local: make(chan []byte, 1)}
	if !n.addQuestion(msg.ReplyID, q) {
		msg.Release()
		return nil, errReplyIDTaken(ctx)
	}
	a.acks.RLock()
	err = n.deliver(ctx, a, msg, func() {})
	a.acks.RUnlock()
	if err != nil {
		n.dropQuestion(msg.ReplyID, q)
		if ctx.Err() != nil {
			return nil, call.Canceled(ctx)
		}
		return nil, err
	}

	return func() (wire.Reply, error) {
		defer n.dropQuestion(msg.ReplyID, q)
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
	}, nil
}

// Answer implements call.Local. A replier in this process calls it directly.
func (n *node) Answer(ctx context.Context, answer wire.Answer) error {
	if ctx.Err() != nil {
		return call.Canceled(ctx)
	}
	q, ok := n.takeQuestion(answer.ReplyID)
	var err error
	if ok {
		err = q.answer(ctx, answer.Payload)
	}
	if wire.LocalFrameError(err) {
		return errCodec(ctx, "reply", "encode the reply", err)
	}
	if !ok {
		return errors.E(ctx, errors.CatProcess, errors.TypeNoReply, fmt.Errorf("already replied, or nobody waits for the reply anymore"))
	}
	if err != nil {
		if ctx.Err() != nil {
			return call.Canceled(ctx)
		}
		return errors.E(ctx, errors.CatProcess, errors.TypeNoReply, fmt.Errorf("could not deliver the reply: %w", err))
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
	// The announcement is sent while the actor is locked, so a stalled requester must not hold it up for long.
	ok, err := a.attach(conn, func() error { return sendDeliveryAck(conn, nil) })
	if !ok {
		conn.Send(wire.NewAck(n.errNoProc(ctx, sel.ID)))
		return
	}
	if err != nil {
		conn.Reset()
	}
	if sel.Stop { // Also if the requester is gone already.
		a.stop(errors.E(ctx, errors.CatProcess, errors.TypeStopped, fmt.Errorf("%s was stopped", a.addr)))
	}
	if err == nil {
		a.detach(conn)
	}
}

// serveLink prepares the watch, then installs it only after the caller commits. The last Ack confirms installation.
func (n *node) serveLink(ctx context.Context, conn *wire.Conn) {
	link, err := conn.Recv[wire.LinkTo]()
	if err != nil {
		return
	}
	a, err := n.actor(ctx, link.ID)
	var w *call.Watch
	if err == nil && !a.Linked(link.Peer) {
		w, err = n.watchFor(ctx, a, link.Peer)
	}
	conn.SetDeadline(time.Now().Add(n.config.StartTimeout))
	if sendErr := conn.Send(wire.NewAck(err)); err == nil {
		err = sendErr
	}
	if err == nil {
		_, err = conn.Recv[wire.Ack]()
	}
	switch {
	case err != nil:
		if w != nil {
			w.Close()
		}
		return
	case w != nil:
		a.Follow(w, link.Peer, wire.RelationLink)
	}
	conn.Send(wire.Ack{})
}
