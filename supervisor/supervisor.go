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
	start   func(ctx context.Context) (stop func(context.Context) error, exits <-chan goproc.Exit, err error)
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

	start := func(ctx context.Context) (func(context.Context) error, <-chan goproc.Exit, error) {
		pid, exits, err := goproc.SpawnMonitor(ctx, fn, arg, spawn...)
		if err != nil {
			return nil, nil, err
		}
		return pid.Stop, exits, nil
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
}

// Start starts all children, and supervises them in the background until ctx ends. If one does not start, those that
// did are stopped and the error is returned. All errors are an errors.Error.
func Start(ctx context.Context, children []Child, options ...Option) (*Supervisor, error) {
	s, err := newSupervisor(ctx, children, options)
	if err != nil {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}

	for i := range s.children {
		if err := s.startChild(i); err != nil {
			s.stopFrom(0)
			s.cancel()
			return nil, err
		}
	}
	context.Pool(ctx).Default().Submit(
		s.ctx,
		func() {
			defer close(s.done)
			defer s.cancel()
			s.err = s.supervise(ctx)
			s.stopFrom(0)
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

// Wait waits until the supervisor is done and all of its children have ended. That is when the ctx that was given to
// Start() ends, or when no children are left because none of them has to be restarted. Wait then returns nil. If there
// were too many restarts, it returns an error of type errors.TypeRestartLimit.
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
		c.stop = nil
		s.children[e.index] = c
		if c.child.restart == Never || (c.child.restart == OnFailure && e.exit.Kind == goproc.ExitNormal) {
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

// restart restarts the child that ended, and others if the strategy says so. If a child does not start, that counts as
// another restart.
func (s *Supervisor) restart(ctx context.Context, e event) error {
	var pending []int
	switch s.opts.Strategy {
	case OneForAll:
		pending = s.stopFrom(0)
	case RestForOne:
		pending = s.stopFrom(e.index)
	}
	pending = insert(pending, e.index)

	cause := e.exit.Err
	for ctx.Err() == nil {
		if !s.allowRestart(time.Now()) {
			err := fmt.Errorf("more than %d restarts in %v, the last one because of child %q", s.opts.MaxRestarts, s.opts.Period, s.children[e.index].child.name)
			if cause != nil {
				err = fmt.Errorf("%w: %w", err, cause)
			}
			return errors.E(ctx, errors.CatProcess, errors.TypeRestartLimit, err)
		}
		for len(pending) > 0 {
			if cause = s.startChild(pending[0]); cause != nil {
				break
			}
			pending = pending[1:]
		}
		if len(pending) == 0 {
			return nil
		}
	}
	return nil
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
func (s *Supervisor) startChild(i int) error {
	c := s.children[i]
	stop, exits, err := c.child.start(s.ctx)
	if err != nil {
		return err
	}
	c.run++
	c.stop = stop
	s.children[i] = c

	run := c.run
	context.Pool(s.ctx).Default().Submit(
		s.ctx,
		func() {
			exit, r := chans.Get(s.ctx, exits)
			if r.OK() {
				chans.Put(s.ctx, s.events, event{index: i, run: run, exit: exit})
			}
		},
	)
	return nil
}

// stopFrom stops the children from index first on, in reverse order. It returns the indexes of those that were running,
// in order.
func (s *Supervisor) stopFrom(first int) []int {
	var stopped []int
	for i := len(s.children) - 1; i >= first; i-- {
		c := s.children[i]
		if c.stop == nil {
			continue
		}
		if err := c.stop(s.ctx); err != nil { // Its name stays taken then, so a restart fails and is retried.
			context.Log(s.ctx).Error("supervisor: could not stop child", "child", c.child.name, "error", err.Error())
		}
		c.run++ // Ignore the event about this.
		c.stop = nil
		s.children[i] = c
		stopped = insert(stopped, i)
	}
	return stopped
}
