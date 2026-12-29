package goproc

import (
	"fmt"
	"reflect"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"

	"github.com/johnsiilver/goproc/internal/node"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
)

// ProcFunc is a function that runs as a process with a mailbox, which receives messages of type M. A plain function of
// this type can be passed to Spawn() and SpawnMonitor() without type arguments.
//
// The process ends when the function returns. It should return when its Context ends, which is how it is asked to stop.
// The reason is context.Cause(). The mailbox is never closed.
type ProcFunc[I, M any] func(ctx context.Context, arg I, mailbox <-chan M) error

// Spawn starts a process that runs fn with arg. fn has the requirements of the function passed to Go(), and M cannot
// contain channels, functions or unsafe.Pointers either. If these requirements are violated, the error is of type
// errors.TypeBadArgs. The encoded argument is limited to 64 MiB.
//
// ctx only applies until startup is committed: the process is not affected when ctx ends later. An error with a zero
// Pid means the function was never called. A nonzero Pid with an error means the worker did not confirm the commit;
// the function may have started.
//
// The process gets its own OS process, or runs in a shared one if the Runtime was created WithShared(). It does not
// count towards WithMaxConcurrent().
func Spawn[I, M any](ctx context.Context, fn ProcFunc[I, M], arg I, options ...SpawnOption) (Pid[M], error) {
	pid, _, err := spawn(ctx, nil, fn, arg, options)
	return pid, err
}

// SpawnMonitor is like Spawn, but attaches a monitor before the function runs so even an immediate exit is observed.
// As with Pid.Monitor(), a connection failure can prevent confirmation. The monitor, but not the process, stops when
// ctx ends.
func SpawnMonitor[I, M any](ctx context.Context, fn ProcFunc[I, M], arg I, options ...SpawnOption) (Pid[M], <-chan Exit, error) {
	return spawn(ctx, ctx, fn, arg, options)
}

// SpawnMonitorWithContexts starts a process with startCtx and monitors it until watchCtx ends. This is useful when
// startup can be canceled independently from a longer-lived monitor.
func SpawnMonitorWithContexts[I, M any](startCtx, watchCtx context.Context, fn ProcFunc[I, M], arg I, options ...SpawnOption) (Pid[M], <-chan Exit, error) {
	return spawn(startCtx, watchCtx, fn, arg, options)
}

// testHookLinkedSpawn, if set, runs in spawn() just before a process that started a linked one follows it. For tests.
var testHookLinkedSpawn func(ctx context.Context, addr wire.Addr)

// spawn starts a process. It is monitored until watchCtx ends, unless that is nil.
func spawn[I, M any](ctx, watchCtx context.Context, fn ProcFunc[I, M], arg I, opts []SpawnOption) (Pid[M], <-chan Exit, error) {
	// Without the conversion the name of the type would be that of ProcFunc.
	t, err := target.New((func(context.Context, I, <-chan M) error)(fn), reflect.TypeFor[I](), reflect.TypeFor[M]())
	if err != nil {
		return Pid[M]{}, nil, errBadArgs(ctx, err)
	}
	r, err := runtimeOf(ctx)
	if err != nil {
		return Pid[M]{}, nil, err
	}
	o, err := resolveSpawnOptions(opts)
	if err == nil {
		err = node.CheckMailbox(o.Mailbox, reflect.TypeFor[M]())
	}
	if err != nil {
		return Pid[M]{}, nil, errBadArgs(ctx, err)
	}
	b, err := wire.Encode(r.codec, arg)
	if err != nil {
		return Pid[M]{}, nil, errCodec(ctx, t.Name, "encode the argument", err)
	}
	defer b.Free()
	start := wire.Start{Func: t, Arg: b.Bytes(), Mailbox: o.Mailbox}

	self, isProc := node.Self(ctx)
	switch {
	case o.Relation == wire.RelationOwner && !r.nested:
		// The original process owns everything.
	case o.Relation != wire.UnknownRelation && !isProc:
		return Pid[M]{}, nil, errBadArgs(ctx, fmt.Errorf("WithLink() and WithOwner() can only be used in a process started with Spawn()"))
	case o.Relation != wire.UnknownRelation:
		start.Relation = o.Relation
		start.Peer = self.Addr()
	}

	// Linked processes watch each other for as long as they live, not just until watchCtx ends.
	linked := start.Relation == wire.RelationLink
	life := watchCtx
	if linked {
		life = self.Context()
	}
	addr, w, err := r.peers.Spawn(ctx, life, start, o.ProcName, o.Jail)
	if err != nil {
		if addr != (wire.Addr{}) {
			pid := pidOf[M](addr)
			if linked {
				setup, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.peers.StartTimeout)
				watch, watchErr := r.peers.MonitorFor(setup, self.Context(), addr)
				if watchErr == nil {
					self.Follow(watch, addr, wire.RelationLink)
				} else if stopErr := pid.Stop(setup); stopErr != nil {
					context.Log(ctx).Error("goproc: could not stop actor after unconfirmed linked spawn",
						"process", addr.String(), "error", stopErr.Error())
				}
				cancel()
			}
			return pid, nil, err
		}
		return Pid[M]{}, nil, err
	}
	pid := pidOf[M](addr)

	if !linked {
		if watchCtx == nil {
			return pid, nil, nil
		}
		return pid, exits(watchCtx, w.Wait), nil
	}
	if testHookLinkedSpawn != nil {
		testHookLinkedSpawn(ctx, addr)
	}
	if watchCtx == nil {
		self.Follow(w, addr, wire.RelationLink)
		return pid, nil, nil
	}
	ended := self.FollowOrWatch(w, addr)
	wait := func() (wire.Exit, bool) {
		e, r := chans.Get(watchCtx, ended)
		return e, r.OK()
	}
	return pid, exits(watchCtx, wait), nil
}

// Lookup returns the process that was spawned with this name, see WithProcName(). In a worker, the name is resolved
// within that worker's jail policy. In the original process, Lookup uses the Runtime's default jail policy. It is an
// error if its messages are not of type M. The name belongs to a different Pid after the process is restarted, so do
// not hold on to it for longer than needed.
func Lookup[M any](ctx context.Context, name string) (Pid[M], error) {
	return LookupInJail[M](ctx, "", name)
}

// LookupInJail is Lookup in a named policy. An empty policy uses the same policy as Lookup. A jailed worker cannot
// select a different policy.
func LookupInJail[M any](ctx context.Context, policy, name string) (Pid[M], error) {
	r, err := runtimeOf(ctx)
	if err != nil {
		return Pid[M]{}, err
	}
	addr, err := r.peers.Lookup(ctx, name, policy)
	if err != nil {
		return Pid[M]{}, err
	}
	pid := pidOf[M](addr)
	if err := pid.check(ctx); err != nil {
		return Pid[M]{}, err
	}
	return pid, nil
}
