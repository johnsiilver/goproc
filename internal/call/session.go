package call

import (
	"fmt"
	"time"

	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
)

// Args are the arguments to Start().
type Args struct {
	// Leaser provides the node.
	Leaser Leaser
	// Router provides the session with the node.
	Router Router
	// Func is the function to run.
	Func target.Target
	// CancelGrace is how long the function has to return after ctx ends.
	CancelGrace time.Duration
	// Nested is true if this process is itself a node.
	Nested bool
	// Stream is true if the session can sit idle between items.
	Stream bool
	// Jail selects the worker policy. Empty means the default or inherited policy.
	Jail string
}

func (a Args) validate() error {
	switch {
	case a.Leaser == nil:
		return fmt.Errorf("call.Args.Leaser cannot be nil")
	case a.Router == nil:
		return fmt.Errorf("call.Args.Router cannot be nil")
	case a.Func.Name == "":
		return fmt.Errorf("call.Args.Func.Name cannot be empty")
	case a.CancelGrace <= 0:
		return fmt.Errorf("call.Args.CancelGrace must be > 0")
	}
	return nil
}

// Session runs one function on one node, any number of times in sequence. It is not safe for concurrent use.
type Session struct {
	ctx   context.Context // The Context of the call this Session is for.
	conn  *wire.Conn
	lease Lease // nil once released.
	stop  func() bool
}

// Start leases a node and opens a session on it. Nothing is sent before the first Do(). Errors returned by it and by the
// methods of Session are always an errors.Error. Close() must be called when done.
func Start(ctx context.Context, args Args) (*Session, error) {
	if err := args.validate(); err != nil {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}
	if ctx.Err() != nil {
		return nil, Canceled(ctx)
	}

	lease, err := args.Leaser.LeaseCall(ctx, args.Jail, args.Nested, args.Stream)
	if err != nil {
		return nil, err
	}

	s := &Session{ctx: ctx, lease: lease, stop: func() bool { return true }}
	sess, err := args.Router.Route(ctx, lease.Node())
	if err != nil {
		return nil, s.broken(err)
	}
	s.conn, err = openStream(ctx, sess, wire.RoleSession)
	if err != nil {
		if refusal, ok := err.(relayRefusal); ok {
			if errors.IsType(refusal.error, errors.TypeNoProc) || errors.IsType(refusal.error, errors.TypeNodeDown) {
				return nil, s.broken(refusal.error)
			}
			s.end(wire.OutcomeDone)
			return nil, refusal.error
		}
		return nil, s.broken(err)
	}

	// Closing our side for writing tells the node to cancel the function. The deadline ends our wait for it.
	s.stop = context.AfterFunc(
		ctx,
		func() {
			s.conn.SetDeadline(time.Now().Add(args.CancelGrace))
			s.conn.CloseWrite()
		},
	)

	// Both go out with the first Item, in one write.
	if err := s.conn.Queue(wire.Hello{Role: wire.RoleSession}); err != nil {
		return nil, s.broken(err)
	}
	open := wire.Open{Func: args.Func, Origin: wire.NewOrigin(ctx), Nested: args.Nested, Lease: lease.ID()}
	if d, ok := ctx.Deadline(); ok {
		open.Deadline = d
	}
	if err := s.conn.Queue(open); err != nil {
		return nil, s.broken(err)
	}
	return s, nil
}

// Do runs the function on an encoded input. If final is true, the session has ended and Do() cannot be called again.
// Unless there is an error, out.Payload is the encoded output: call out.Release() when done with it. in is not used
// anymore once Do returns. A large vectored send may take ownership of in.
func (s *Session) Do(in *wire.Buf) (out wire.Result, final bool, err error) {
	if s.ctx.Err() != nil {
		s.end(wire.OutcomeDone)
		return wire.Result{}, true, Canceled(s.ctx)
	}
	if err := s.conn.SendBuf(wire.Item{}, in); err != nil {
		return wire.Result{}, true, s.broken(err)
	}
	r, err := s.conn.Recv[wire.Result]()
	switch {
	case err != nil:
		return wire.Result{}, true, s.broken(err)
	case r.Failed:
		r.Release()
		return wire.Result{}, r.Final, errors.FromRemote(s.ctx, r.Err)
	}
	return r, r.Final, nil
}

// broken ends the session because of a stream error and says what that error means.
func (s *Session) broken(err error) error {
	if s.ctx.Err() != nil {
		s.end(wire.OutcomeAbandoned)
		return Canceled(s.ctx)
	}
	if wire.LocalFrameError(err) {
		s.end(wire.OutcomeDone)
		return errors.E(s.ctx, errors.CatRequest, errors.TypeCodec, errors.Permanent(err))
	}
	if exit := s.end(wire.OutcomeLost); exit != "" {
		return errors.E(s.ctx, errors.CatProcess, errors.TypeNodeDown, fmt.Errorf("the process running the function died: %s", exit))
	}
	return errors.E(s.ctx, errors.CatProcess, errors.TypeNodeDown, fmt.Errorf("lost the process running the function: %w", err))
}

// Close ends the session. It does nothing if the session already ended because of an error.
func (s *Session) Close() {
	s.end(wire.OutcomeDone)
}

func (s *Session) end(outcome wire.Outcome) (exit string) {
	if s.lease == nil {
		return ""
	}
	s.stop()
	if s.conn != nil {
		s.conn.Close()
	}
	exit = s.lease.Release(outcome)
	s.lease = nil
	return exit
}
