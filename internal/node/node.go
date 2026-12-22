// Package node is what runs inside a child process.
package node

import (
	"crypto/subtle"
	"fmt"
	"os"
	"reflect"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/concurrency/worker"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/retry/exponential"
	"github.com/gostdlib/base/values/chans"

	"github.com/johnsiilver/goproc/codec"
	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/call"
	"github.com/johnsiilver/goproc/internal/sock"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
)

// Args are the arguments to Run().
type Args struct {
	// Env is what the parent told us.
	Env wire.Env
	// Attach returns a ctx that lets a function use other processes, with c as the codec.
	Attach func(ctx context.Context, peers call.Peers, c codec.Codec) context.Context
}

func (a Args) validate() error {
	if a.Attach == nil {
		return fmt.Errorf("node.Args.Attach cannot be nil")
	}
	return nil
}

// finishTimeout limits how long a process that ends waits for what it sent to go out. It only takes that long if the
// other side does not read, or the machine is overloaded: normally it takes a round trip.
const finishTimeout = 5 * time.Second

type node struct {
	args    Args
	exe     string // Identifies our executable.
	config  wire.Welcome
	codec   codec.Codec
	limited *worker.Pool // nil if there is no limit.
	peers   call.Peers
	outbox  *call.Outbox // Streams whose last message may still be on its way.

	mu      sync.Mutex // Protects everything below.
	claimed bool       // True once this process has its one job. Not used if it is shared.
	nextID  uint64
	actors  map[uint64]*Actor
	replies map[uint64]*question
	streams map[*wire.Conn]struct{} // The streams that are being served.

	finished     chan struct{} // Closed when this process should exit.
	finishedOnce sync.Once
}

// Run serves other processes. It returns when this process should exit.
func Run(ctx context.Context, args Args) error {
	if err := args.validate(); err != nil {
		return err
	}
	// The parent runs the same executable and made the same check in New(), so this is not expected to fail. It is done
	// anyway, before we say hello, as a child that cannot find functions would run the wrong code.
	if err := target.SelfTest(); err != nil {
		return err
	}
	exe, err := target.Executable()
	if err != nil {
		return err
	}

	// We must be listening before we start the session with the spawner, as that tells the parent we are ready.
	ln, err := sock.Listen(sock.Node(args.Env.Dir, args.Env.NodeID))
	if err != nil {
		return err
	}
	defer ln.Close()

	// The spawner enforces the start timeout: it kills us if we take too long.
	pre := wire.Preface{Token: args.Env.Token, Role: wire.RoleNode, NodeID: args.Env.NodeID, Exe: exe.ID}
	root, config, err := sock.DialSession(ctx, sock.Spawner(args.Env.Dir), pre)
	if err != nil {
		return fmt.Errorf("the parent process did not accept this process: %w", err)
	}
	// The parent made sure that this works.
	c, err := target.Zero[codec.Codec](config.Codec)
	if err != nil {
		return fmt.Errorf("could not make the codec: %w", err)
	}

	submit(
		ctx,
		func() {
			<-root.Done()              // The session ends when the parent is gone.
			os.RemoveAll(args.Env.Dir) // The parent did not get to do this.
			killSelf()
		},
	)

	mesh, err := call.NewMesh(
		ctx,
		call.MeshArgs{Dir: args.Env.Dir, Token: args.Env.Token, NodeID: args.Env.NodeID, Exe: exe.ID, Timeout: config.StartTimeout},
	)
	if err != nil {
		return err
	}
	n := &node{
		args:     args,
		exe:      exe.ID,
		config:   config,
		codec:    c,
		outbox:   call.NewOutbox(ctx),
		actors:   map[uint64]*Actor{},
		replies:  map[uint64]*question{},
		streams:  map[*wire.Conn]struct{}{},
		finished: make(chan struct{}),
	}
	n.peers = call.Peers{
		Router:      mesh,
		Spawner:     call.Remote{Root: root, CancelGrace: config.CancelGrace, Outbox: n.outbox},
		CancelGrace: config.CancelGrace,
		Pool:        call.NewPool(),
		Outbox:      n.outbox,
		Self:        args.Env.NodeID,
		Local:       n,
	}
	if config.MaxConcurrent > 0 {
		n.limited = context.Pool(ctx).Limited(ctx, "goproc", config.MaxConcurrent)
	}
	ctx = args.Attach(ctx, n.peers, c)

	submit(ctx, func() { root.Serve(ctx, func(conn *wire.Conn) { n.serve(ctx, conn) }) })
	boff, err := exponential.New()
	if err != nil {
		return err
	}
	// Accept() can fail temporarily, such as when this process is out of file descriptors.
	if err := context.Tasks(ctx).Run(ctx, "accept", func(ctx context.Context) error { return n.accept(ctx, ln) }, boff); err != nil {
		return err
	}
	<-n.finished
	n.finishAll()
	return nil
}

// submit runs f in the background. It is for work that can park, so it does not use a Limited pool. It runs even if
// ctx has ended.
func submit(ctx context.Context, f func()) {
	context.Pool(ctx).Default().Submit(context.WithoutCancel(ctx), f)
}

// killSelf ends this process and everything it started that stayed in its process group.
func killSelf() {
	syscall.Kill(-os.Getpid(), syscall.SIGKILL)
	os.Exit(1) // In case we are not the leader of a process group.
}

// accept sets up sessions with other nodes.
func (n *node) accept(ctx context.Context, ln *sock.Listener) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			if _, _, finished := chans.TryGet(n.finished); finished {
				return nil // The listener was closed because this process exits.
			}
			return err
		}
		submit(ctx, func() { n.admit(ctx, conn) })
	}
}

// admit checks the Preface of another node and serves the session with it until that ends.
func (n *node) admit(ctx context.Context, conn *sock.Conn) {
	pre, err := conn.Preface(time.Now().Add(n.config.StartTimeout))
	if err != nil || subtle.ConstantTimeCompare([]byte(pre.Token), []byte(n.args.Env.Token)) != 1 {
		conn.Close()
		return
	}
	switch {
	case pre.Role != wire.RolePeer:
		conn.Refuse(errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(fmt.Errorf("unexpected session of role %s", pre.Role))))
		return
	case pre.Exe != n.exe:
		err := fmt.Errorf("node %d does not run the same executable as node %d", pre.NodeID, n.args.Env.NodeID)
		conn.Refuse(errors.E(ctx, errors.CatProcess, errors.TypeExecutableMismatch, errors.Permanent(err)))
		return
	}
	sess, err := conn.Admit(ctx, wire.Welcome{})
	if err != nil {
		return
	}
	defer sess.Close()
	sess.Serve(ctx, func(conn *wire.Conn) { n.serve(ctx, conn) })
}

// finishAll makes sure that what was sent on the streams that are being served, and on those in the outbox, is not lost
// when this process exits.
func (n *node) finishAll() {
	streams := n.outbox.Conns()
	n.mu.Lock()
	for conn := range n.streams {
		streams = append(streams, conn)
	}
	n.mu.Unlock()
	sock.Finish(streams, finishTimeout)
}

// claim reserves this process for a job, which is a session or an actor. It returns false if it already has one.
func (n *node) claim() bool {
	if n.config.Shared {
		return true
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	ok := !n.claimed
	n.claimed = true
	return ok
}

// finish is called when a job is done. That ends this process, unless it is shared.
func (n *node) finish() {
	if !n.config.Shared {
		n.finishedOnce.Do(func() { close(n.finished) })
	}
}

// serve handles one stream.
func (n *node) serve(ctx context.Context, conn *wire.Conn) {
	n.mu.Lock()
	n.streams[conn] = struct{}{}
	n.mu.Unlock()
	defer n.done(conn)

	hello, err := conn.Recv[wire.Hello]()
	if err != nil {
		return
	}
	switch hello.Role {
	case wire.RoleSession:
		if n.claim() {
			defer n.finish()
			n.serveSession(ctx, conn)
		}
	case wire.RoleStart:
		if n.claim() {
			n.serveStart(ctx, conn)
		}
	case wire.RoleDeliver:
		n.serveDeliver(ctx, conn)
	case wire.RoleMonitor:
		n.serveMonitor(ctx, conn)
	case wire.RoleLink:
		n.serveLink(ctx, conn)
	case wire.RoleReply:
		n.serveReply(ctx, conn)
	default:
		context.Log(ctx).Error("goproc: unexpected stream", "role", hello.Role.String())
	}
}

// done closes a stream that was served. If this process is about to exit, it first makes sure that what it sent is
// not lost.
func (n *node) done(conn *wire.Conn) {
	if _, _, finished := chans.TryGet(n.finished); finished {
		sock.Finish([]*wire.Conn{conn}, finishTimeout)
	}
	conn.Close()
	n.mu.Lock()
	delete(n.streams, conn)
	n.mu.Unlock()
}

// serveSession runs a function for as long as the caller has input for it. This goroutine reads the stream itself, also
// while the function runs: the caller sends the next Item only after the Result, so EOF in the meantime means that the
// caller gave up, which cancels the function. The goroutine of the function sends the Result, so an Item crosses no
// other goroutine on the way.
func (n *node) serveSession(ctx context.Context, conn *wire.Conn) {
	open, err := conn.Recv[wire.Open]()
	if err != nil {
		return
	}

	ctx = open.Origin.Attach(ctx)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if !open.Deadline.IsZero() {
		var cancelDeadline context.CancelFunc
		ctx, cancelDeadline = context.WithDeadline(ctx, open.Deadline)
		defer cancelDeadline()
	}

	fn, err := open.Func.Func()
	if err == nil && !isCall(fn.Type()) {
		err = fmt.Errorf("it has type %s, which is not func(context.Context, I) (O, error)", fn.Type())
	}
	if err != nil {
		// Cannot happen, as the parent verified that we run the same executable.
		err = errors.E(ctx, errors.CatProcess, errors.TypeExecutableMismatch, errors.Permanent(fmt.Errorf("function %s: %w", open.Func.Name, err)))
	}

	// idle holds a token while no function runs.
	idle := make(chan struct{}, 1)
	idle <- struct{}{}
	for {
		item, recvErr := conn.Recv[wire.Item]()
		if recvErr != nil {
			// EOF cancels a function that runs, or ends the session. The Result of a cancelled function is still sent
			// before the stream is closed.
			cancel()
			<-idle
			return
		}
		<-idle // The function of the last Item sent its Result, so it has returned or is about to.
		if err != nil {
			item.Release()
			conn.Send(wire.Result{Failed: true, Err: errors.ToRemote(err), Final: true})
			return
		}
		n.run(ctx, conn, open, fn, item, idle)
	}
}

var (
	ctxType = reflect.TypeFor[context.Context]()
	errType = reflect.TypeFor[error]()
)

// isCall reports if t is the type of a function that Session runs.
func isCall(t reflect.Type) bool {
	return t.NumIn() == 2 && t.In(0) == ctxType && t.NumOut() == 2 && t.Out(1) == errType && !t.IsVariadic()
}

// receive returns a channel with what the other side sends. It keeps reading while a message is being handled, so that it
// can call cancel when the other side is gone. The channel is closed then, or when ctx ends and conn is closed.
func receive[T any](ctx context.Context, cancel context.CancelFunc, conn *wire.Conn) <-chan T {
	out := make(chan T)
	submit(
		ctx,
		func() {
			defer close(out)
			defer cancel()
			for {
				msg, err := conn.Recv[T]()
				if err != nil || !chans.Put(ctx, out, msg) {
					return
				}
			}
		},
	)
	return out
}

// reader receives the messages of a stream. It reads on the goroutine of its user until watch() is called. From then on
// a goroutine of its own reads ahead (receive()), so that the end of the stream is noticed while the user is busy with
// a message: it calls cancel then. A message read directly crosses no other goroutine. Not safe for concurrent use.
type reader[T any] struct {
	ctx    context.Context
	cancel context.CancelFunc
	conn   *wire.Conn
	ch     <-chan T // nil until watch() is called.
}

// next returns the next message. ok is false once the stream ended, and then cancel was called.
func (r *reader[T]) next() (msg T, ok bool) {
	if r.ch != nil {
		msg, ok = <-r.ch
		return msg, ok
	}
	msg, err := r.conn.Recv[T]()
	if err != nil {
		r.cancel()
		return msg, false
	}
	return msg, true
}

// watch makes the end of the stream call cancel even while nobody calls next().
func (r *reader[T]) watch() {
	if r.ch == nil {
		r.ch = receive[T](r.ctx, r.cancel, r.conn)
	}
}

// run runs the function on one item in the background, sends the Result on conn, and then puts a token in idle. If the
// Result is final or could not be sent, it also ends serveSession's wait for the next Item. The limit on concurrency
// applies here and not to the session, because a session can sit idle between items. Nested calls are exempt from it:
// the function that made the call holds a slot while it waits, so if those used up all the slots nothing would ever
// finish. The payload of item is released.
func (n *node) run(ctx context.Context, conn *wire.Conn, open wire.Open, fn reflect.Value, item wire.Item, idle chan<- struct{}) {
	// out holds the payload of r, and is freed once r was sent.
	done := func(r wire.Result, out wire.Buf) {
		err := conn.Send(r)
		out.Free()
		if err != nil || r.Final {
			conn.SetReadDeadline(time.Unix(1, 0)) // The session ends here.
		}
		idle <- struct{}{}
	}
	// Only called once ctx ended, which call.Canceled() needs.
	canceled := func() {
		item.Release()
		done(wire.Result{Failed: true, Err: errors.ToRemote(call.Canceled(ctx)), Final: true}, wire.Buf{})
	}
	invoke := func() { n.invoke(ctx, open.Func.Name, fn, item, done) }

	pool := context.Pool(ctx).Default()
	if n.limited != nil && !open.Nested {
		// The wait for a slot is in the background as well, so that EOF from the caller is still noticed meanwhile. It
		// can last long, so it is not on the Limited pool itself.
		limited := invoke
		invoke = func() {
			if !n.limited.Submit(ctx, limited) {
				canceled()
			}
		}
	}
	if !pool.Submit(ctx, invoke) {
		canceled()
	}
}

// invoke calls the function and passes the result to done, no matter how the function ends. The payload of item is
// released.
func (n *node) invoke(ctx context.Context, name string, fn reflect.Value, item wire.Item, done func(wire.Result, wire.Buf)) {
	returned := false
	defer func() {
		if returned {
			return
		}
		err := fmt.Errorf("function %s called runtime.Goexit()", name)
		if p := recover(); p != nil {
			err = fmt.Errorf("function %s panicked: %v\n\n%s", name, p, debug.Stack())
		}
		// Whatever state the function kept is suspect, so the session ends.
		done(wire.Result{Failed: true, Err: errors.ToRemote(errors.E(ctx, errors.CatRemote, errors.TypePanic, err)), Final: true}, wire.Buf{})
	}()

	r, out, err := n.call(ctx, name, fn, item)
	if err != nil {
		r = wire.Result{Failed: true, Err: errors.ToRemote(err)}
	}
	returned = true
	done(r, out)
}

// call decodes the input, releases its payload, calls the function and encodes the output. The Buf holds the payload of
// the Result.
func (n *node) call(ctx context.Context, name string, fn reflect.Value, item wire.Item) (wire.Result, wire.Buf, error) {
	in := reflect.New(fn.Type().In(1))
	err := n.codec.Unmarshal(item.Payload, in.Interface())
	item.Release()
	if err != nil {
		return wire.Result{}, wire.Buf{}, errCodec(ctx, name, "decode the input", err)
	}
	out := fn.Call([]reflect.Value{reflect.ValueOf(ctx), in.Elem()})
	if err, ok := out[1].Interface().(error); ok {
		return wire.Result{}, wire.Buf{}, err
	}
	b, err := wire.Encode(n.codec, out[0].Interface())
	if err != nil {
		return wire.Result{}, wire.Buf{}, errCodec(ctx, name, "encode the output", err)
	}
	return wire.Result{Payload: b.Bytes()}, b, nil
}

func errCodec(ctx context.Context, name, what string, err error) error {
	return errors.E(ctx, errors.CatRequest, errors.TypeCodec, errors.Permanent(fmt.Errorf("function %s: could not %s: %w", name, what, err)))
}
