/*
Package supervisor keeps processes running, like a supervisor in Erlang.

	s, err := supervisor.Start(
		ctx,
		[]supervisor.Child{
			supervisor.NewChild("db", database, dbConfig),
			supervisor.NewChild("api", api, apiConfig),
		},
		supervisor.WithStrategy(supervisor.RestForOne),
	)
	if err != nil {
		// Do something
	}
	return s.Wait()

Children are started in order, and stopped in reverse. Each is registered under its name, so use goproc.Lookup() to
reach it. Do that each time, as its Pid changes when it is restarted.

To build a tree, start a supervisor in the function of a process and make that a child of another supervisor. The
children of a process end along with it, even if it crashes.
*/
package supervisor

import (
	"fmt"
	"reflect"
	"sync/atomic"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"

	"github.com/johnsiilver/goproc"
	"github.com/johnsiilver/goproc/errors"
)

// Child describes a process to supervise. Create one with NewChild().
type Child struct {
	name    string
	restart Restart
	start   func(startCtx, watchCtx context.Context) (stop, waitTree func(context.Context) error, exits <-chan goproc.Exit, err error)
	err     error // Why this is not usable. Start() returns it.
}

// NewChild describes a process that runs fn with arg, see goproc.Spawn(). It is registered under name, see
// goproc.WithProcName(). Invalid options, and a function that cannot be spawned, are reported by Start().
func NewChild[I, M any](name string, fn goproc.ProcFunc[I, M], arg I, options ...ChildOption) Child {
	o, err := resolveChildOptions(options)
	if err != nil {
		return Child{name: name, err: err}
	}
	// Ours come last, so that they win. The limit avoids writing to the array of the caller.
	spawn := append(o.Spawn[:len(o.Spawn):len(o.Spawn)], goproc.WithProcName(name), goproc.WithOwner())

	start := func(startCtx, watchCtx context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
		pid, exits, err := goproc.SpawnMonitorWithContexts(startCtx, watchCtx, fn, arg, spawn...)
		if err != nil && pid.ID == 0 {
			return nil, nil, nil, err
		}
		return pid.Stop, pid.WaitTree, exits, err
	}
	return Child{name: name, restart: o.Restart, start: start}
}

// running is the state of a Child.
type running struct {
	child Child
	// run counts how often the child was started, to recognize an event from an earlier run.
	run int
	// stop stops the child. nil if it is not running.
	stop func(context.Context) error
	// waitTree is kept until the old child and its descendants are gone.
	waitTree func(context.Context) error
	// exited is how the current run ended, once that is known. A failed monitor does not prove that it ended.
	exited *atomic.Pointer[goproc.Exit]
	// reported is closed once the monitor of the current run reported, whatever it said.
	reported chan struct{}
}

// exit returns how the current run of the child ended, if that is known.
func (r running) exit() (goproc.Exit, bool) {
	if r.exited == nil {
		return goproc.Exit{}, false
	}
	if e := r.exited.Load(); e != nil {
		return *e, true
	}
	return goproc.Exit{}, false
}

// settled returns how a child that was just stopped ended, waiting a little for its monitor if wait is set. ok is false
// if that is not known.
func (r running) settled(ctx context.Context, wait bool) (goproc.Exit, bool) {
	if wait && r.reported != nil {
		limit, cancel := context.WithTimeout(ctx, exitReportWait)
		chans.Get(limit, r.reported)
		cancel()
	}
	return r.exit()
}

// restartsAfter reports if the child is to be restarted because it ended with exit.
func (c Child) restartsAfter(exit goproc.Exit) bool {
	return !(c.restart == Never || (c.restart == OnFailure && exit.Kind == goproc.ExitNormal))
}

// exitReportWait limits how long a group restart waits, after stopping a child, to learn whether it had already ended on
// its own. Its monitor reports about when Stop returns, so this only takes long if the monitor is stuck.
const exitReportWait = time.Second

// stoppedBy reports if exit is how a child ends when the supervisor stops it.
func stoppedBy(exit goproc.Exit) bool {
	switch exit.Kind {
	case goproc.ExitStopped, goproc.ExitKilled, goproc.ExitAbandoned:
		return true
	}
	return false
}

// event says that a child ended.
type event struct {
	index int
	run   int
	exit  goproc.Exit
}

// Supervisor keeps processes running. Create one with Start().
type Supervisor struct {
	opts     options
	children []running
	restarts []time.Time // When the restarts within the last period were.

	ctx    context.Context // Lasts until all children are stopped.
	cancel context.CancelFunc
	events chan event

	done chan struct{}
	err  error // Only valid once done is closed.
	// unconfirmed are the errors of children whose descendants were not confirmed gone, which shutdown does not wait for
	// again. A restart that ctx ended drops its error, so they are reported at the end.
	unconfirmed []unconfirmed
}

// unconfirmed is the error of a child whose descendants were not confirmed gone. cause is the error err wraps, which is
// comparable, unlike err.
type unconfirmed struct {
	err, cause error
}

// Start starts all children and supervises them in the background until ctx ends, or until none is left to supervise:
// all of them ended and their Restart does not restart them. If one does not start, Start tries to stop those that did
// and returns the startup error along with any cleanup errors.
func Start(ctx context.Context, children []Child, options ...Option) (*Supervisor, error) {
	s, err := newSupervisor(ctx, children, options)
	if err != nil {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}

	for i := range s.children {
		if err := s.startChild(ctx, i); err != nil {
			if ctx.Err() != nil && !errors.IsType(err, errors.TypeCanceled) {
				// Wrapped, as errors.E keeps the type of a goproc error.
				err = errors.E(ctx, errors.CatRequest, errors.TypeCanceled, fmt.Errorf("%w: %w", canceled(ctx), err))
			}
			_, stopErr := s.stopFrom(s.ctx, 0, false)
			s.cancel()
			return nil, combine(err, stopErr)
		}
	}
	context.Pool(ctx).Default().Submit(
		s.ctx,
		func() {
			defer close(s.done)
			defer s.cancel()
			s.err = s.supervise(ctx)
			_, stopErr := s.stopFrom(s.ctx, 0, false)
			s.err = combine(s.err, stopErr)
			for _, u := range s.unconfirmed {
				if !holds(s.err, u.cause) {
					s.err = combine(s.err, u.err)
				}
			}
		},
	)
	return s, nil
}

func newSupervisor(ctx context.Context, children []Child, opts []Option) (*Supervisor, error) {
	o, err := resolveOptions(opts)
	if err != nil {
		return nil, err
	}
	if len(children) == 0 {
		return nil, fmt.Errorf("there must be at least one child")
	}

	s := &Supervisor{opts: o, events: make(chan event), done: make(chan struct{})}
	names := map[string]bool{}
	for _, c := range children {
		switch {
		case c.err != nil:
			return nil, fmt.Errorf("child %q: %w", c.name, c.err)
		case c.start == nil:
			return nil, fmt.Errorf("children must be created with NewChild()")
		case c.name == "":
			return nil, fmt.Errorf("the name of a child cannot be empty")
		case names[c.name]:
			return nil, fmt.Errorf("there is more than one child named %q", c.name)
		}
		names[c.name] = true
		s.children = append(s.children, running{child: c})
	}
	s.ctx, s.cancel = context.WithCancel(context.WithoutCancel(ctx))
	return s, nil
}

// Wait waits for the supervisor to stop supervising and finish shutting down its children. It reports any failure to
// confirm shutdown. If there were too many restarts, it returns an error matching errors.TypeRestartLimit.
func (s *Supervisor) Wait() error {
	<-s.done
	return s.err
}

// supervise handles children that end. It returns when the supervisor is done.
func (s *Supervisor) supervise(ctx context.Context) error {
	for s.anyRunning() {
		e, r := chans.Get(ctx, s.events)
		if r.CanceledOrClosed() {
			return nil
		}
		c := s.children[e.index]
		if e.run != c.run {
			continue // We stopped it ourselves.
		}
		if e.exit.Kind == goproc.ExitMonitorFailed {
			// The child may still run. Stopping it kills it if it does not stop, and confirms that it ended, so that a
			// child cannot end the supervision of the others by breaking its monitor. If that fails it stays marked as
			// running, so that shutdown stops it.
			if err := c.stop(ctx); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return fmt.Errorf("could not confirm the end of child %q: %w", c.child.name, errors.Join(e.exit.Err, err))
			}
		}
		c.stop = nil
		s.children[e.index] = c
		if err := s.waitChild(ctx, e.index); err != nil {
			if ctx.Err() != nil {
				return nil // Shutdown will wait again using the cleanup context.
			}
			return err
		}
		if !c.child.restartsAfter(e.exit) {
			continue
		}

		context.Log(ctx).Warn("supervisor: child ended and will be restarted", "child", c.child.name, "exit", e.exit.Kind.String(), "error", fmt.Sprint(e.exit.Err))
		if err := s.restart(ctx, e); err != nil {
			return err
		}
	}
	return nil
}

func (s *Supervisor) anyRunning() bool {
	for _, c := range s.children {
		if c.stop != nil {
			return true
		}
	}
	return false
}

// restart restarts the child that ended, and others if the strategy says so. Siblings in the group that ended as well
// are handled along with it, so they do not cause another group restart. If a child does not start, that counts as
// another restart.
func (s *Supervisor) restart(ctx context.Context, e event) error {
	var pending []int
	var err error
	switch s.opts.Strategy {
	case OneForAll:
		pending, err = s.stopFrom(ctx, 0, true)
	case RestForOne:
		first := e.index
		for i, c := range s.children[:e.index] {
			if exit, ok := c.exit(); ok && c.stop != nil && c.child.restartsAfter(exit) {
				first = i // Its end restarts the rest anyway.
				break
			}
		}
		pending, err = s.stopFrom(ctx, first, true)
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	pending = insert(pending, e.index)

	cause, causedBy := e.exit.Err, e.index // Why the last restart is needed, and of which child.
	for ctx.Err() == nil {
		if !s.allowRestart(time.Now()) {
			err := fmt.Errorf("more than %d restarts in %v, the last one because of child %q", s.opts.MaxRestarts, s.opts.Period, s.children[causedBy].child.name)
			if cause != nil {
				err = fmt.Errorf("%w: %w", err, cause)
			}
			return errors.E(ctx, errors.CatProcess, errors.TypeRestartLimit, err)
		}
		for len(pending) > 0 {
			if cause = s.startChild(ctx, pending[0]); cause != nil {
				causedBy = pending[0]
				if s.children[pending[0]].stop != nil {
					if cleanupErr := s.stopChild(ctx, pending[0]); cleanupErr != nil {
						if ctx.Err() != nil {
							return nil // Shutdown stops the child with the cleanup context.
						}
						return errors.Join(cause, cleanupErr)
					}
				}
				break
			}
			pending = pending[1:]
		}
		if len(pending) == 0 {
			return nil
		}
		if ctx.Err() != nil {
			return nil // Shutting down, which a cause of ctx that is permanent must not turn into a failure.
		}
		if errors.Is(cause, errors.ErrPermanent) {
			return cause
		}
		timer := time.NewTimer(100 * time.Millisecond)
		if _, r := chans.Get(ctx, timer.C); r != chans.ResultOK {
			timer.Stop()
			return nil
		}
	}
	return nil
}

// stopChild cleans up one possibly-started child before a restart attempt is retried.
func (s *Supervisor) stopChild(ctx context.Context, i int) error {
	c := &s.children[i]
	if c.stop != nil {
		if err := c.stop(ctx); err != nil {
			return errors.E(ctx, errors.CatProcess, errors.TypeStopped, fmt.Errorf("stop child %q after an unconfirmed start: %w", c.child.name, err))
		}
		c.run++ // Ignore a late exit from the unconfirmed start.
		c.stop = nil
	}
	return s.waitChild(ctx, i)
}

// insert adds i to a sorted list.
func insert(sorted []int, i int) []int {
	out := make([]int, 0, len(sorted)+1)
	added := false
	for _, v := range sorted {
		if !added && i < v {
			out = append(out, i)
			added = true
		}
		out = append(out, v)
	}
	if !added {
		out = append(out, i)
	}
	return out
}

// allowRestart records a restart. It returns false if that is one too many.
func (s *Supervisor) allowRestart(now time.Time) bool {
	recent := s.restarts[:0]
	for _, t := range s.restarts {
		if now.Sub(t) < s.opts.Period {
			recent = append(recent, t)
		}
	}
	s.restarts = append(recent, now)
	return len(s.restarts) <= s.opts.MaxRestarts
}

// startChild starts a child that is not running.
func (s *Supervisor) startChild(startCtx context.Context, i int) error {
	if err := startCtx.Err(); err != nil {
		return canceled(startCtx)
	}
	c := s.children[i]
	stop, waitTree, exits, err := c.child.start(startCtx, s.ctx)
	if err != nil && stop == nil {
		return err
	}
	c.run++
	c.stop = stop
	c.waitTree = waitTree
	c.exited = &atomic.Pointer[goproc.Exit]{}
	c.reported = make(chan struct{})
	exited, reported := c.exited, c.reported
	s.children[i] = c
	if err != nil {
		return err // Shutdown must still stop a child whose startup commit could not be confirmed.
	}

	run := c.run
	context.Pool(s.ctx).Default().Submit(
		s.ctx,
		func() {
			exit, r := chans.Get(s.ctx, exits)
			if r.OK() && exit.Kind != goproc.ExitMonitorFailed {
				exited.Store(&exit)
			}
			close(reported)
			if r.OK() {
				chans.Put(s.ctx, s.events, event{index: i, run: run, exit: exit})
			}
		},
	)
	return nil
}

// stopFrom stops the children from index first on, in reverse order. A child that is known to have ended is not
// stopped, and the event about its end is ignored, as this handles it. It returns, in order, the indexes of the children
// to start again: those that it stopped, and those that ended in a way that their Restart restarts. With settle, a child
// that it stopped but whose monitor then reports that it had ended on its own is treated as one that ended.
func (s *Supervisor) stopFrom(ctx context.Context, first int, settle bool) ([]int, error) {
	var restart []int
	var failed []error
	for i := len(s.children) - 1; i >= first; i-- {
		c := s.children[i]
		if c.stop != nil {
			if exit, ok := c.exit(); ok {
				if c.child.restartsAfter(exit) {
					restart = insert(restart, i)
				}
			} else if err := c.stop(ctx); err != nil {
				failed = append(failed, fmt.Errorf("stop child %q: %w", c.child.name, err))
				continue
			} else if exit, ok := c.settled(ctx, settle); !ok || stoppedBy(exit) || c.child.restartsAfter(exit) {
				restart = insert(restart, i)
			}
			c.run++ // Ignore the event about its end.
			c.stop = nil
			s.children[i] = c
		}
		if err := s.waitChild(ctx, i); err != nil {
			failed = append(failed, err)
		}
	}
	if err := errors.Join(failed...); err != nil {
		return restart, errors.E(ctx, errors.CatProcess, errors.TypeStopped, err)
	}
	return restart, nil
}

func (s *Supervisor) waitChild(ctx context.Context, i int) error {
	c := &s.children[i]
	if c.waitTree == nil {
		return nil
	}
	// Descendants that do not end would otherwise hold up the supervisor forever.
	wait, cancel := context.WithTimeout(ctx, treeTimeout(ctx, s.opts))
	defer cancel()
	if err := c.waitTree(wait); err != nil {
		cause := fmt.Errorf("wait for child %q and its descendants: %w", c.child.name, err)
		err = errors.E(ctx, errors.CatProcess, errors.TypeStopped, cause)
		if ctx.Err() == nil {
			// Waited for as long as allowed, which is reported: shutdown does not wait again.
			c.waitTree = nil
			s.unconfirmed = append(s.unconfirmed, unconfirmed{err: err, cause: cause})
		}
		return err
	}
	c.waitTree = nil
	return nil
}

// canceled returns the error for ctx having ended, of errors.TypeCanceled. It matches both ctx.Err() and the cause.
func canceled(ctx context.Context) error {
	err := ctx.Err()
	if cause := context.Cause(ctx); cause != nil && cause != err { // A cause that wraps err tells more.
		err = fmt.Errorf("%w: %w", err, cause) // Also keeps errors.E from keeping the type of a cause of goproc.
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
}

// holds reports if tree is or wraps err itself, which must be comparable. errors.Is does not do: errors.Error matches
// any error of its category and type.
func holds(tree, err error) bool {
	if tree == nil {
		return false
	}
	if reflect.TypeOf(tree).Comparable() && tree == err {
		return true
	}
	switch t := tree.(type) {
	case interface{ Unwrap() []error }:
		for _, e := range t.Unwrap() {
			if holds(e, err) {
				return true
			}
		}
	case interface{ Unwrap() error }:
		if e := t.Unwrap(); e != nil {
			return holds(e, err)
		}
	}
	return false
}

func combine(primary, secondary error) error {
	if primary == nil {
		return secondary
	}
	if secondary == nil {
		return primary
	}
	return errors.Join(primary, secondary)
}
