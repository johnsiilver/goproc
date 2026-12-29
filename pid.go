package goproc

import (
	"fmt"
	"math/rand/v2"
	"reflect"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/generics/promises"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/call"
	"github.com/johnsiilver/goproc/internal/node"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
)

// ExitKind is how a process ended.
type ExitKind = wire.ExitKind

const (
	// UnknownExit indicates a bug.
	UnknownExit = wire.UnknownExit
	// ExitNormal means the function returned nil.
	ExitNormal = wire.ExitNormal
	// ExitError means the function returned an error.
	ExitError = wire.ExitError
	// ExitPanic means the function panicked.
	ExitPanic = wire.ExitPanic
	// ExitStopped means the function returned or panicked after it was stopped, be it with Pid.Stop() or because of
	// another process that it depended on. Err says how, such as with an error of type errors.TypePanic.
	ExitStopped = wire.ExitStopped
	// ExitKilled means the function did not return in time after it was stopped, so its OS process was killed.
	ExitKilled = wire.ExitKilled
	// ExitAbandoned is like ExitKilled, but for a process in a shared OS process. That cannot be killed, so the function
	// may still be running. It can no longer be reached.
	ExitAbandoned = wire.ExitAbandoned
	// ExitNodeDown means the OS process died.
	ExitNodeDown = wire.ExitNodeDown
	// ExitNoProc means the process was gone before it was monitored, so how it ended is not known.
	ExitNoProc = wire.ExitNoProc
	// ExitMonitorFailed means the monitor stopped without confirming the process ended.
	ExitMonitorFailed = wire.ExitMonitorFailed
)

// Exit says how a process ended, or why that could not be confirmed.
type Exit struct {
	// Kind is how it ended.
	Kind ExitKind
	// Err has the details. It is nil if Kind is ExitNormal, and an errors.Error otherwise.
	Err error
}

// exits returns a channel that receives what wait returns. It is closed without that if ok is false.
func exits(ctx context.Context, wait func() (exit wire.Exit, ok bool)) <-chan Exit {
	ch := make(chan Exit, 1)
	background(
		ctx,
		func() {
			defer close(ch)
			e, ok := wait()
			if !ok {
				return
			}
			exit := Exit{Kind: e.Kind}
			if e.Failed {
				exit.Err = errors.FromRemote(ctx, e.Err)
			}
			ch <- exit
		},
	)
	return ch
}

// Pid identifies a process that receives messages of type M. It is a plain value, which can be compared and sent to
// other processes. Its fields are exported so that any codec can encode them, do not set them yourself.
//
// As a plain value, a Pid proves nothing: one that a jailed worker sends, in a message or a result, can name any
// process of the Runtime, also one under another jail policy or none, which the worker itself could not reach. Treat
// it like any other input from the worker: a process that acts on it, such as by stopping it or sending it what the
// worker should not see, acts with its own reach. Keep the Pids you need yourself, or look them up by name in the
// policy you expect (LookupInJail()).
type Pid[M any] struct {
	// Runtime identifies the Runtime that created this Pid. Do not set it yourself.
	Runtime string
	// Func is the name of the function the process runs.
	Func string
	// Msg is the type of the messages that the process receives. It is what makes a Pid[M] that was decoded as a Pid of
	// another type an error to use, also if that type has the same name.
	Msg target.Type
	// Node is the ID of the OS process.
	Node uint64
	// ID is the ID of the process in its OS process.
	ID uint64
}

// Self returns the Pid of the process that this code runs in. ctx must be the Context that its function received, or one
// made from it. It is an error if that is not a process started with Spawn(), or if its messages are not of type M.
func Self[M any](ctx context.Context) (Pid[M], error) {
	a, ok := node.Self(ctx)
	if !ok {
		return Pid[M]{}, errBadArgs(ctx, fmt.Errorf("Self() can only be used in a process started with Spawn()"))
	}
	pid := pidOf[M](a.Addr())
	if err := pid.check(ctx); err != nil {
		return Pid[M]{}, err
	}
	return pid, nil
}

// pidOf returns the Pid of the actor at a. It does not check that it receives messages of type M.
func pidOf[M any](a wire.Addr) Pid[M] {
	return Pid[M]{Runtime: a.Runtime, Func: a.Func, Msg: a.Msg, Node: a.Node, ID: a.ID}
}

func (p Pid[M]) addr() wire.Addr {
	return wire.Addr{Runtime: p.Runtime, Func: p.Func, Msg: p.Msg, Node: p.Node, ID: p.ID}
}

// String implements fmt.Stringer.
func (p Pid[M]) String() string {
	return p.addr().String()
}

// check returns an error if the process does not receive messages of type M.
func (p Pid[M]) check(ctx context.Context) error {
	if reflect.TypeFor[M]().Kind() == reflect.Interface {
		return errBadArgs(ctx, fmt.Errorf("top-level interface mailbox messages are not supported by the configured codec"))
	}
	if p.Msg.Name == "" || p.ID == 0 {
		return errBadArgs(ctx, fmt.Errorf("invalid Pid %s", p))
	}
	if want := target.TypeFor[M](); p.Msg != want {
		return errBadArgs(ctx, fmt.Errorf("messages to %s %s", p, target.Mismatch(p.Msg, want)))
	}
	r, err := runtimeOf(ctx)
	if err != nil {
		return err
	}
	if p.Runtime == "" || p.Runtime != r.runtimeID {
		return errBadArgs(ctx, fmt.Errorf("Pid %s belongs to a different Runtime", p))
	}
	return nil
}

// encode returns what is needed to send m. Free the Buf once it was sent.
func (p Pid[M]) encode(ctx context.Context, m M) (*Runtime, wire.Buf, error) {
	r, err := runtimeOf(ctx)
	if err != nil {
		return nil, wire.Buf{}, err
	}
	if err := p.check(ctx); err != nil {
		return nil, wire.Buf{}, err
	}
	b, err := wire.Encode(r.codec, m)
	if err != nil {
		return nil, wire.Buf{}, errCodec(ctx, p.Func, "encode a message", err)
	}
	return r, b, nil
}

// Send puts a message in the mailbox of the process. Like a send on a channel, it blocks while that is full. Two
// processes that send to each other with full mailboxes will deadlock, unless their ctx ends.
//
// Messages from one goroutine arrive in the order they were sent. A nil error means that the message is in the mailbox,
// not that the process will receive it: it can end before that. If the process does not exist, the error is of type
// errors.TypeNoProc. If it is of type errors.TypeNodeDown, the OS process died at that moment, possibly because of this
// message. With that error, or one because ctx ended, the message may or may not have been delivered. The encoded
// message payload is limited to 64 MiB.
func (p Pid[M]) Send(ctx context.Context, m M) error {
	r, b, err := p.encode(ctx, m)
	if err != nil {
		return err
	}
	defer b.Free()
	return r.peers.Send(ctx, p.addr(), b.Bytes())
}

// Ask calls ask and delivers its message before returning, with the same ordering and mailbox backpressure as Send.
// The message must contain the ReplyTo passed to ask. The process can reply with ReplyTo.Send(), or pass it on to
// another process that replies.
//
// The returned channel receives exactly one Response and is then closed. It does not have to be read. If the process
// ends without a reply, the error is of type errors.TypeNoReply. If it stays alive but never replies, only the end of
// ctx ends the wait.
func (p Pid[M]) Ask[R any](ctx context.Context, ask func(ReplyTo[R]) M) <-chan promises.Response[R] {
	out := make(chan promises.Response[R], 1)
	reply, err := p.beginAsk(ctx, ask)
	if err != nil {
		out <- promises.Response[R]{Err: err}
		close(out)
		return out
	}
	background(
		ctx,
		func() {
			defer close(out)
			v, err := reply()
			out <- promises.Response[R]{V: v, Err: err}
		},
	)
	return out
}

func (p Pid[M]) beginAsk[R any](ctx context.Context, ask func(ReplyTo[R]) M) (func() (R, error), error) {
	if reflect.TypeFor[R]().Kind() == reflect.Interface {
		return nil, errBadArgs(ctx, fmt.Errorf("top-level interface replies are not supported by the configured codec"))
	}
	if ctx.Err() != nil {
		return nil, call.Canceled(ctx)
	}
	id := rand.Uint64N(1<<64-1) + 1 // 0 means no reply is wanted.
	r, b, err := p.encode(ctx, ask(ReplyTo[R]{Runtime: p.Runtime, Func: p.Func, Node: p.Node, ID: id}))
	if err != nil {
		return nil, err
	}
	defer b.Free()
	wait, err := r.peers.BeginAsk(ctx, p.addr(), b.Bytes(), id)
	if err != nil {
		return nil, err
	}
	return func() (R, error) {
		var v R
		reply, err := wait()
		if err != nil {
			return v, err
		}
		if err := wire.Decode(r.codec, reply, &v); err != nil {
			return v, errCodec(ctx, p.Func, "decode a reply", err)
		}
		return v, nil
	}, nil
}

// Monitor returns a channel that receives how the process ended, once it has. If it is already gone, that is
// ExitNoProc. If ctx ends first, the channel is closed without receiving anything. If the process had its own OS
// process, that is gone by then too. ExitMonitorFailed means the monitor connection failed and termination could not
// be confirmed.
func (p Pid[M]) Monitor(ctx context.Context) (<-chan Exit, error) {
	r, err := runtimeOf(ctx)
	if err != nil {
		return nil, err
	}
	if err := p.check(ctx); err != nil {
		return nil, err
	}
	w, err := r.peers.Monitor(ctx, p.addr(), false)
	if err != nil {
		return nil, err
	}
	return exits(ctx, w.Wait), nil
}

// Link links the process to the one that this code runs in. If either ends in any other way than ExitNormal, the other
// is stopped. The cause of its Context is then of type errors.TypeLink. Links cannot be undone, and linking processes
// that are linked already does nothing. If the commit cannot be confirmed, the link may still take effect.
// Only a process that was started with Spawn() can use this.
func (p Pid[M]) Link(ctx context.Context) error {
	r, err := runtimeOf(ctx)
	if err != nil {
		return err
	}
	if err := p.check(ctx); err != nil {
		return err
	}
	self, ok := node.Self(ctx)
	if !ok {
		return errBadArgs(ctx, fmt.Errorf("Link() can only be used in a process started with Spawn()"))
	}
	if self.Addr() == p.addr() {
		return errBadArgs(ctx, fmt.Errorf("a process cannot be linked to itself"))
	}
	if self.Linked(p.addr()) {
		return nil
	}

	// Set up our watch before asking the other side to commit.
	w, err := r.peers.MonitorFor(ctx, self.Context(), p.addr())
	if err != nil {
		return err
	}
	committed, err := r.peers.Link(ctx, p.addr(), self.Addr())
	if !committed {
		w.Close()
		return err
	}
	self.Follow(w, p.addr(), wire.RelationLink) // If another call linked them in the meantime, this does nothing.
	return err
}

// Stop ends the Context of the process and waits until the process has ended. If that takes longer than the grace
// period, see WithCancelGrace(), its OS process is killed unless it is shared. In a shared process, the actor is
// removed but its function may still run. It is not an error if the process does not exist. A process cannot wait for
// its own end; it should return from its function instead.
func (p Pid[M]) Stop(ctx context.Context) error {
	r, err := runtimeOf(ctx)
	if err != nil {
		return err
	}
	if err := p.check(ctx); err != nil {
		return err
	}
	if self, ok := node.Self(ctx); ok && self.Addr() == p.addr() {
		return errBadArgs(ctx, fmt.Errorf("a process cannot stop itself"))
	}
	return r.peers.Stop(ctx, p.addr())
}

// WaitTree waits for this process and all descendants created with WithOwner() to end, or for ctx to end. Use it
// after observing an exit before starting a replacement that needs the same descendants' names.
func (p Pid[M]) WaitTree(ctx context.Context) error {
	r, err := runtimeOf(ctx)
	if err != nil {
		return err
	}
	if err := p.check(ctx); err != nil {
		return err
	}
	return r.peers.Spawner.WaitOwned(ctx, p.addr())
}

// ReplyTo says where to send the reply to a message. Make it a field of the message and send that with Pid.Ask(). Its
// fields are exported so that any codec can encode them, do not set them yourself.
type ReplyTo[R any] struct {
	// Runtime identifies the Runtime of the asker.
	Runtime string
	// Func is the name of the function that the process which was asked runs.
	Func string
	// Node is the ID of the OS process of the process which was asked.
	Node uint64
	// ID identifies the question.
	ID uint64
}

// Valid reports if somebody asked for a reply. It is false for the zero value.
func (r ReplyTo[R]) Valid() bool {
	return r.ID != 0
}

// Send sends the reply. It works in any process, but only for as long as the one that was asked is alive. It is an error
// of type errors.TypeNoReply if this was already replied to, or if whoever asked no longer waits for it. The encoded
// reply payload is limited to 64 MiB.
func (r ReplyTo[R]) Send(ctx context.Context, v R) error {
	rt, err := runtimeOf(ctx)
	if err != nil {
		return err
	}
	if !r.Valid() {
		return errBadArgs(ctx, fmt.Errorf("invalid ReplyTo"))
	}
	if reflect.TypeFor[R]().Kind() == reflect.Interface {
		return errBadArgs(ctx, fmt.Errorf("top-level interface replies are not supported by the configured codec"))
	}
	if rt.runtimeID == "" || r.Runtime != rt.runtimeID {
		return errBadArgs(ctx, fmt.Errorf("ReplyTo belongs to a different Runtime"))
	}
	b, err := wire.Encode(rt.codec, v)
	if err != nil {
		return errCodec(ctx, r.Func, "encode a reply", err)
	}
	defer b.Free()
	return rt.peers.Reply(ctx, r.Node, wire.Answer{ReplyID: r.ID, Payload: b.Bytes()})
}
