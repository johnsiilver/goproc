package supervisor

import (
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/goproc"
	"github.com/johnsiilver/goproc/errors"
)

func TestMain(m *testing.M) {
	goproc.Main()
	os.Exit(m.Run())
}

// order tells a child to reply or to end.
type order struct {
	Ping goproc.ReplyTo[bool]
	End  string // "return", "exit".
}

func childFn(ctx context.Context, failing bool, mailbox <-chan order) error {
	if failing {
		return errors.New("failed")
	}
	for o := range chans.Iter(ctx, mailbox) {
		switch {
		case o.Ping.Valid():
			if err := o.Ping.Send(ctx, true); err != nil {
				return err
			}
		case o.End == "exit":
			os.Exit(3)
		default:
			return nil
		}
	}
	return ctx.Err()
}

// panicsWhenStoppedFn panics once it is stopped, as cleanup that fails may.
func panicsWhenStoppedFn(ctx context.Context, _ struct{}, mailbox <-chan order) error {
	<-ctx.Done()
	panic("cleaning up after a stop")
}

// treeFn supervises a child named "leaf" until it is told to crash.
func treeFn(ctx context.Context, _ struct{}, mailbox <-chan order) error {
	if _, err := Start(ctx, []Child{NewChild("leaf", slowLeaf, time.Second)}); err != nil {
		return err
	}
	if _, r := chans.Get(ctx, mailbox); r == chans.ResultOK {
		os.Exit(3)
	}
	return nil
}

func slowLeaf(ctx context.Context, delay time.Duration, _ <-chan order) error {
	<-ctx.Done()
	time.Sleep(delay)
	return ctx.Err()
}

func newContext(t *testing.T, options ...goproc.Option) context.Context {
	t.Helper()
	ctx := context.Attach(t.Context())
	r, err := goproc.New(ctx, options...)
	if err != nil {
		t.Fatalf("%s: got err == %s, want err == nil", t.Name(), err)
	}
	t.Cleanup(func() { r.Close(context.Background()) })
	return goproc.Attach(ctx, r)
}

// pids returns the current Pid of each child that is running.
func pids(ctx context.Context, names ...string) map[string]goproc.Pid[order] {
	out := map[string]goproc.Pid[order]{}
	for _, name := range names {
		if pid, err := goproc.Lookup[order](ctx, name); err == nil {
			out[name] = pid
		}
	}
	return out
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("%s: timed out waiting for: %s", t.Name(), what)
}

func TestWaitReportsStopFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Attach(t.Context()))
	defer cancel()
	refused := errors.New("stop refused")
	child := Child{
		name: "child",
		start: func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
			return func(context.Context) error { return refused }, nil, make(chan goproc.Exit), nil
		},
	}
	s, err := Start(ctx, []Child{child})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := s.Wait(); !errors.Is(err, refused) || !errors.IsType(err, errors.TypeStopped) {
		t.Fatalf("Wait() = %v, want the stop failure", err)
	}
}

func TestStartHonorsCancellationDuringStartup(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext(t))
	defer cancel()
	started := make(chan struct{})
	lateStart := make(chan struct{}, 1)
	first := Child{
		name: "first",
		start: func(startCtx, _ context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
			close(started)
			<-startCtx.Done()
			return nil, nil, nil, context.Cause(startCtx)
		},
	}
	second := Child{
		name: "second",
		start: func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
			lateStart <- struct{}{}
			return nil, nil, nil, errors.New("must not start")
		},
	}
	done := make(chan error, 1)
	go func() {
		_, err := Start(ctx, []Child{first, second})
		done <- err
	}()
	<-started
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) || !errors.IsType(err, errors.TypeCanceled) {
		t.Fatalf("Start() = %v, want context cancellation of errors.TypeCanceled", err)
	}
	select {
	case <-lateStart:
		t.Fatal("started the next child after cancellation")
	default:
	}
}

func TestStopFromSkipsExitedChild(t *testing.T) {
	exited := &atomic.Pointer[goproc.Exit]{}
	exited.Store(&goproc.Exit{Kind: goproc.ExitNormal})
	stopped := false
	s := &Supervisor{children: []running{{stop: func(context.Context) error { stopped = true; return nil }, exited: exited}}}
	if _, err := s.stopFrom(t.Context(), 0, false); err != nil {
		t.Fatal(err)
	}
	if stopped {
		t.Fatal("called Stop on a child already known to have exited")
	}
	if s.children[0].stop != nil {
		t.Fatal("left an exited child marked as running")
	}
}

// TestMonitorFailureStopsChild checks that a child whose monitor failed is stopped, and restarted once that confirmed
// that it ended: a child, which may be jailed, must not be able to end the supervision of the others by breaking its
// monitor. If the end cannot be confirmed, the supervisor stops with the monitor failure.
func TestMonitorFailureStopsChild(t *testing.T) {
	for _, confirmed := range []bool{true, false} {
		ctx, cancel := context.WithCancel(context.Attach(t.Context()))
		lost := errors.New("monitor lost")
		refused := errors.New("stop refused")
		var starts, stops atomic.Int32
		restarted := make(chan struct{})
		child := Child{
			name:    "child",
			restart: Always,
			start: func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
				exits := make(chan goproc.Exit, 1)
				if starts.Add(1) == 1 {
					exits <- goproc.Exit{Kind: goproc.ExitMonitorFailed, Err: lost}
				} else {
					close(restarted)
				}
				ended := make(chan struct{})
				stop := func(context.Context) error {
					stops.Add(1)
					if !confirmed {
						return refused
					}
					close(ended)
					return nil
				}
				// Like Pid.WaitTree, this returns once the child really ended, which a failed monitor does not prove.
				waitTree := func(ctx context.Context) error {
					select {
					case <-ended:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return stop, waitTree, exits, nil
			},
		}
		s, err := Start(ctx, []Child{child})
		if err != nil {
			t.Fatalf("TestMonitorFailureStopsChild: Start(): got err == %s, want err == nil", err)
		}
		done := make(chan error, 1)
		go func() { done <- s.Wait() }()
		if confirmed {
			select {
			case <-restarted:
			case err := <-done:
				t.Fatalf("TestMonitorFailureStopsChild(confirmed): Wait(): got err == %v, want the child restarted", err)
			case <-time.After(10 * time.Second):
				t.Fatal("TestMonitorFailureStopsChild(confirmed): the child was not restarted")
			}
			if got := stops.Load(); got != 1 {
				t.Errorf("TestMonitorFailureStopsChild(confirmed): got %d calls to stop, want 1", got)
			}
			cancel()
			<-done
			continue
		}
		select {
		case err := <-done:
			if !errors.Is(err, lost) {
				t.Errorf("TestMonitorFailureStopsChild(unconfirmed): Wait(): got err == %v, want the monitor failure", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("TestMonitorFailureStopsChild(unconfirmed): Wait() hangs after the monitor of a running child failed")
		}
		if starts.Load() != 1 {
			t.Errorf("TestMonitorFailureStopsChild(unconfirmed): restarted a child that may still run")
		}
		cancel()
	}
}

// TestWaitForDescendantsIsBounded checks that the supervisor does not wait forever for the descendants of a child that
// ended, which may not end themselves.
func TestWaitForDescendantsIsBounded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Attach(t.Context()))
	defer cancel()
	exits := make(chan goproc.Exit, 1)
	child := Child{
		name:    "child",
		restart: Always,
		start: func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
			waitTree := func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			}
			return func(context.Context) error { return nil }, waitTree, exits, nil
		},
	}
	s, err := Start(ctx, []Child{child}, WithTreeTimeout(100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	exits <- goproc.Exit{Kind: goproc.ExitNormal}
	done := make(chan error, 1)
	go func() { done <- s.Wait() }()
	select {
	case err := <-done:
		if !errors.IsType(err, errors.TypeStopped) {
			t.Errorf("Wait(): got err == %v, want errors.TypeStopped", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Wait() hangs on descendants of a child that do not end")
	}
}

// TestStartAfterCancellationIsTyped checks that Start, with a ctx that ended before a child started, reports that as an
// error of errors.TypeCanceled, as it does other errors.
func TestStartAfterCancellationIsTyped(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext(t))
	child := Child{
		name: "child",
		start: func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
			return nil, nil, nil, errors.New("must not start")
		},
	}
	cancel()
	if _, err := Start(ctx, []Child{child}); !errors.Is(err, context.Canceled) || !errors.IsType(err, errors.TypeCanceled) {
		t.Fatalf("Start() = %v, want context cancellation of errors.TypeCanceled", err)
	}
}

// TestStartAfterTypedCancellationIsTyped checks that Start, with a ctx that ended with a cause that is a goproc error of
// another type, as a link to an ended process gives, still reports errors.TypeCanceled, matching context.Canceled.
func TestStartAfterTypedCancellationIsTyped(t *testing.T) {
	ctx, cancel := context.WithCancelCause(newContext(t))
	child := Child{
		name: "child",
		start: func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
			return nil, nil, nil, errors.New("must not start")
		},
	}
	linked := errors.E(ctx, errors.CatProcess, errors.TypeLink, errors.New("linked process ended"))
	cancel(linked)
	_, err := Start(ctx, []Child{child})
	if !errors.Is(err, context.Canceled) || !errors.Is(err, linked) || !errors.IsType(err, errors.TypeCanceled) {
		t.Fatalf("Start() = %v, want context cancellation of errors.TypeCanceled, matching its cause", err)
	}
}

// TestWaitForDescendantsIsNotRepeated checks that the supervisor, after waiting for the descendants of a child that
// ended for as long as the tree timeout allows, does not wait for them that long again while it shuts down.
func TestWaitForDescendantsIsNotRepeated(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Attach(t.Context()))
	defer cancel()
	exits := make(chan goproc.Exit, 1)
	var waits atomic.Int32
	child := Child{
		name:    "child",
		restart: Always,
		start: func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
			waitTree := func(ctx context.Context) error {
				waits.Add(1)
				<-ctx.Done()
				return ctx.Err()
			}
			return func(context.Context) error { return nil }, waitTree, exits, nil
		},
	}
	s, err := Start(ctx, []Child{child}, WithTreeTimeout(100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	exits <- goproc.Exit{Kind: goproc.ExitNormal}
	if err := s.Wait(); !errors.IsType(err, errors.TypeStopped) {
		t.Errorf("Wait(): got err == %v, want errors.TypeStopped", err)
	}
	if got := waits.Load(); got != 1 {
		t.Errorf("Wait(): waited for the descendants %d times, want 1", got)
	}
}

func TestGroupRestartHandlesSiblingsThatEnded(t *testing.T) {
	t.Parallel()

	failed := goproc.Exit{Kind: goproc.ExitError, Err: errors.New("failed")}
	normal := goproc.Exit{Kind: goproc.ExitNormal}
	tests := []struct {
		name     string
		strategy Strategy
		restarts []Restart // Of each child.
		trigger  int       // The child whose end the supervisor handles first. It fails.
		ended    map[int]goproc.Exit
		want     []int32 // How often each child was started.
	}{
		{
			name: "Success: OneForAll", strategy: OneForAll, restarts: []Restart{Always, Always, Never, OnFailure, OnFailure},
			ended: map[int]goproc.Exit{1: failed, 2: failed, 3: normal}, want: []int32{2, 2, 1, 1, 2},
		},
		{
			name: "Success: RestForOne, later siblings", strategy: RestForOne, restarts: []Restart{Always, Always, Always, Never},
			trigger: 1, ended: map[int]goproc.Exit{2: failed, 3: failed}, want: []int32{1, 2, 2, 1},
		},
		{
			name: "Success: RestForOne, earlier sibling", strategy: RestForOne, restarts: []Restart{Always, Always, Always},
			trigger: 2, ended: map[int]goproc.Exit{0: failed}, want: []int32{2, 2, 2},
		},
		{
			name: "Success: RestForOne, earlier sibling is not restarted", strategy: RestForOne, restarts: []Restart{OnFailure, Always, Always},
			trigger: 2, ended: map[int]goproc.Exit{0: normal}, want: []int32{1, 1, 2},
		},
	}

	for _, test := range tests {
		ctx, cancel := context.WithCancel(context.Attach(t.Context()))
		var sup atomic.Pointer[Supervisor]
		starts := make([]atomic.Int32, len(test.restarts))
		firstExits := make([]chan goproc.Exit, len(test.restarts))
		children := make([]Child, len(test.restarts))
		for i, restart := range test.restarts {
			firstExits[i] = make(chan goproc.Exit)
			children[i] = Child{
				name:    fmt.Sprint(i),
				restart: restart,
				start: func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
					stop := func(context.Context) error { return nil }
					if starts[i].Add(1) > 1 {
						return stop, nil, make(chan goproc.Exit), nil
					}
					var waitTree func(context.Context) error
					if i == test.trigger {
						// The supervisor waits for this before it restarts the group. The siblings end now, and it learns that.
						waitTree = func(context.Context) error {
							s := sup.Load()
							for j, exit := range test.ended {
								firstExits[j] <- exit
								for {
									if _, ok := s.children[j].exit(); ok {
										break
									}
									time.Sleep(time.Millisecond)
								}
							}
							return nil
						}
					}
					return stop, waitTree, firstExits[i], nil
				},
			}
		}

		s, err := Start(ctx, children, WithStrategy(test.strategy), WithLimit(1, time.Minute))
		if err != nil {
			t.Fatalf("TestGroupRestartHandlesSiblingsThatEnded(%s): Start(): got err == %s, want err == nil", test.name, err)
		}
		sup.Store(s)
		done := make(chan error, 1)
		go func() { done <- s.Wait() }()
		firstExits[test.trigger] <- failed

		got := func() []int32 {
			out := make([]int32, len(starts))
			for i := range starts {
				out[i] = starts[i].Load()
			}
			return out
		}
		eventually(t, test.name, func() bool { return pretty.Compare(test.want, got()) == "" })
		time.Sleep(50 * time.Millisecond) // Nothing else may change after that.
		if diff := pretty.Compare(test.want, got()); diff != "" {
			t.Errorf("TestGroupRestartHandlesSiblingsThatEnded(%s): starts: -want/+got:\n%s", test.name, diff)
		}
		select {
		case err := <-done:
			t.Errorf("TestGroupRestartHandlesSiblingsThatEnded(%s): Wait(): got err == %v while still supervising, want it to keep going", test.name, err)
		default:
			cancel()
			if err := <-done; err != nil {
				t.Errorf("TestGroupRestartHandlesSiblingsThatEnded(%s): Wait(): got err == %s, want err == nil", test.name, err)
			}
		}
		cancel()
	}
}

func TestRestartCleansUpUnconfirmedChildBeforeRetry(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Attach(t.Context()))
	defer cancel()
	cleaned := atomic.Bool{}
	starts := atomic.Int32{}
	child := Child{name: "child"}
	child.start = func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
		switch starts.Add(1) {
		case 1:
			return func(context.Context) error {
				cleaned.Store(true)
				return nil
			}, func(context.Context) error { return nil }, make(chan goproc.Exit), errors.New("commit unconfirmed")
		case 2:
			if !cleaned.Load() {
				return nil, nil, nil, errors.New("retried before cleaning up the previous child")
			}
			exits := make(chan goproc.Exit)
			close(exits)
			return func(context.Context) error { return nil }, nil, exits, nil
		default:
			return nil, nil, nil, errors.New("unexpected restart attempt")
		}
	}
	s := &Supervisor{
		opts:     options{Strategy: OneForOne, MaxRestarts: 3, Period: time.Second},
		children: []running{{child: child}},
		ctx:      ctx,
		cancel:   cancel,
		events:   make(chan event, 1),
	}
	err := s.restart(ctx, event{index: 0, exit: goproc.Exit{Kind: goproc.ExitError}})
	if err != nil {
		t.Fatal(err)
	}
	if starts.Load() != 2 || !cleaned.Load() {
		t.Fatalf("restart starts=%d cleaned=%v, want cleanup before the second start", starts.Load(), cleaned.Load())
	}
	cancel()
}

func TestCancelDuringUnconfirmedRestartIsNotAnError(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Attach(t.Context()))
	defer cancel()
	starts, cleaned := atomic.Int32{}, atomic.Int32{}
	exits := make(chan goproc.Exit, 1)
	stop := func(c context.Context) error {
		if c.Err() != nil {
			return c.Err() // Pid.Stop fails the same way once its Context ended.
		}
		cleaned.Add(1)
		return nil
	}
	child := Child{name: "child", restart: Always}
	child.start = func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
		if starts.Add(1) == 1 {
			return stop, nil, exits, nil
		}
		cancel() // The user cancels while the restarted child's commit is unconfirmed.
		return stop, nil, nil, errors.New("commit unconfirmed")
	}
	s, err := Start(ctx, []Child{child})
	if err != nil {
		t.Fatal(err)
	}
	exits <- goproc.Exit{Kind: goproc.ExitError}
	if err := s.Wait(); err != nil {
		t.Fatalf("Wait() = %v after a plain cancel, want nil", err)
	}
	if cleaned.Load() == 0 {
		t.Fatal("the unconfirmed child was never stopped")
	}
}

func TestGroupRestartDoesNotRerunChildWhoseEndIsUnrecorded(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Attach(t.Context()))
	defer cancel()
	starts := [2]atomic.Int32{}
	oneShotExits := make(chan goproc.Exit)
	failingExits := make(chan goproc.Exit)
	idle := func(context.Context) error { return nil }
	oneShot := Child{name: "one-shot", restart: Never}
	oneShot.start = func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
		if starts[0].Add(1) > 1 {
			return idle, nil, make(chan goproc.Exit), nil
		}
		// It finished before the sibling failed, but the supervisor only learns that after asking it to stop.
		stop := func(ctx context.Context) error {
			if !chans.Put(ctx, oneShotExits, goproc.Exit{Kind: goproc.ExitNormal}) {
				return ctx.Err()
			}
			return nil
		}
		return stop, nil, oneShotExits, nil
	}
	failing := Child{name: "failing", restart: Always}
	failing.start = func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
		if starts[1].Add(1) > 1 {
			return idle, nil, make(chan goproc.Exit), nil
		}
		return idle, nil, failingExits, nil
	}

	s, err := Start(ctx, []Child{oneShot, failing}, WithStrategy(OneForAll), WithLimit(3, time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	failingExits <- goproc.Exit{Kind: goproc.ExitError, Err: errors.New("failed")}
	for starts[1].Load() < 2 {
		time.Sleep(time.Millisecond)
	}
	if got := starts[0].Load(); got != 1 {
		t.Errorf("the one-shot child that already finished was started %d times, want 1", got)
	}
	cancel()
	if err := s.Wait(); err != nil {
		t.Fatal(err)
	}
}

// TestGroupRestartRestartsNeverChildThatPanicsWhenStopped checks that a group restart starts again a child that it stopped,
// whose Restart is Never, which panicked as it was stopped: it ended because it was stopped, not on its own.
func TestGroupRestartRestartsNeverChildThatPanicsWhenStopped(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(newContext(t))
	defer cancel()
	children := []Child{NewChild("a", childFn, false), NewChild("b", panicsWhenStoppedFn, struct{}{}, WithRestart(Never))}
	s, err := Start(ctx, children, WithStrategy(OneForAll))
	if err != nil {
		t.Fatalf("Start(): got err == %s, want err == nil", err)
	}
	before := pids(ctx, "a", "b")
	if len(before) != 2 {
		t.Fatalf("got children %v, want 2", before)
	}
	if err := before["a"].Send(ctx, order{End: "return"}); err != nil {
		t.Fatalf("Send(): got err == %s, want err == nil", err)
	}
	eventually(t, "b started again", func() bool {
		now := pids(ctx, "a", "b")
		return now["a"] != (goproc.Pid[order]{}) && now["a"] != before["a"] && now["b"] != (goproc.Pid[order]{}) && now["b"] != before["b"]
	})
	cancel()
	if err := s.Wait(); err != nil {
		t.Errorf("Wait(): got err == %s, want err == nil", err)
	}
}

func TestStartRestarts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		strategy Strategy
		restart  Restart // Of "b", which is the child that ends.
		end      string
		want     map[string]string
	}{
		{name: "Success: OneForOne", strategy: OneForOne, restart: Always, end: "exit", want: map[string]string{"a": "same", "b": "new", "c": "same"}},
		{name: "Success: OneForAll", strategy: OneForAll, restart: Always, end: "exit", want: map[string]string{"a": "new", "b": "new", "c": "new"}},
		{name: "Success: RestForOne", strategy: RestForOne, restart: Always, end: "exit", want: map[string]string{"a": "same", "b": "new", "c": "new"}},
		{name: "Success: Always, function returns", strategy: OneForOne, restart: Always, end: "return", want: map[string]string{"a": "same", "b": "new", "c": "same"}},
		{name: "Success: OnFailure, function returns", strategy: OneForAll, restart: OnFailure, end: "return", want: map[string]string{"a": "same", "b": "gone", "c": "same"}},
		{name: "Success: OnFailure, process dies", strategy: OneForOne, restart: OnFailure, end: "exit", want: map[string]string{"a": "same", "b": "new", "c": "same"}},
		{name: "Success: Never, process dies", strategy: OneForAll, restart: Never, end: "exit", want: map[string]string{"a": "same", "b": "gone", "c": "same"}},
	}

	for _, test := range tests {
		ctx, cancel := context.WithCancel(newContext(t))
		children := []Child{NewChild("a", childFn, false), NewChild("b", childFn, false, WithRestart(test.restart)), NewChild("c", childFn, false)}
		s, err := Start(ctx, children, WithStrategy(test.strategy))
		if err != nil {
			t.Fatalf("TestStartRestarts(%s): got err == %s, want err == nil", test.name, err)
		}

		before := pids(ctx, "a", "b", "c")
		if len(before) != 3 {
			t.Fatalf("TestStartRestarts(%s): got children %v, want 3", test.name, before)
		}
		exit, err := before["b"].Monitor(ctx)
		if err != nil {
			t.Fatalf("TestStartRestarts(%s): Monitor(): got err == %s, want err == nil", test.name, err)
		}
		// A message that crashes the receiver can be reported as lost.
		if err := before["b"].Send(ctx, order{End: test.end}); err != nil && !(test.end == "exit" && errors.IsType(err, errors.TypeNodeDown)) {
			t.Errorf("TestStartRestarts(%s): Send(): got err == %s, want err == nil", test.name, err)
		}
		<-exit

		state := func() map[string]string {
			now := pids(ctx, "a", "b", "c")
			got := map[string]string{}
			for name, pid := range before {
				switch now[name] {
				case pid:
					got[name] = "same"
				case goproc.Pid[order]{}:
					got[name] = "gone"
				default:
					got[name] = "new"
				}
			}
			return got
		}
		eventually(t, test.name, func() bool { return pretty.Compare(test.want, state()) == "" })
		time.Sleep(50 * time.Millisecond) // Nothing else may change after that.
		if diff := pretty.Compare(test.want, state()); diff != "" {
			t.Errorf("TestStartRestarts(%s): -want/+got:\n%s", test.name, diff)
		}

		cancel()
		if err := s.Wait(); err != nil {
			t.Errorf("TestStartRestarts(%s): Wait(): got err == %s, want err == nil", test.name, err)
		}
		if left := pids(context.WithoutCancel(ctx), "a", "b", "c"); len(left) != 0 {
			t.Errorf("TestStartRestarts(%s): got children %v after Wait(), want none", test.name, left)
		}
	}
}

func TestWait(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		restart Restart
		options []Option
		wantErr bool
	}{
		{name: "Success: no children left", restart: Never},
		{name: "Error: too many restarts", restart: OnFailure, options: []Option{WithLimit(2, time.Minute)}, wantErr: true},
		{name: "Error: no restarts allowed", restart: OnFailure, options: []Option{WithLimit(0, time.Minute)}, wantErr: true},
	}

	for _, options := range [][]goproc.Option{nil, {goproc.WithShared(1)}} {
		ctx := newContext(t, options...)
		for _, test := range tests {
			s, err := Start(ctx, []Child{NewChild("ok", childFn, false, WithRestart(test.restart)), NewChild("bad", childFn, true, WithRestart(test.restart))}, test.options...)
			if err != nil {
				t.Errorf("TestWait(%s): Start(): got err == %s, want err == nil", test.name, err)
				continue
			}
			if !test.wantErr {
				pid, err := goproc.Lookup[order](ctx, "ok")
				if err != nil {
					t.Errorf("TestWait(%s): Lookup(): got err == %s, want err == nil", test.name, err)
				}
				if err := pid.Send(ctx, order{End: "return"}); err != nil {
					t.Errorf("TestWait(%s): Send(): got err == %s, want err == nil", test.name, err)
				}
			}
			err = s.Wait()
			switch {
			case err == nil && test.wantErr:
				t.Errorf("TestWait(%s): got err == nil, want err != nil", test.name)
			case err != nil && !test.wantErr:
				t.Errorf("TestWait(%s): got err == %s, want err == nil", test.name, err)
			}
			if left := pids(ctx, "ok", "bad"); len(left) != 0 {
				t.Errorf("TestWait(%s): got children %v, want none", test.name, left)
			}
		}
	}
}

func TestTree(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(newContext(t))
	defer cancel()
	if _, err := Start(ctx, []Child{NewChild("branch", treeFn, struct{}{})}); err != nil {
		t.Fatalf("TestTree: got err == %s, want err == nil", err)
	}
	var leaf goproc.Pid[order]
	eventually(t, "leaf to start", func() bool { leaf = pids(ctx, "leaf")["leaf"]; return leaf.ID != 0 })
	exit, err := leaf.Monitor(ctx)
	if err != nil {
		t.Fatalf("TestTree: Monitor(): got err == %s, want err == nil", err)
	}

	// The crash of a branch ends its leaf. The branch that replaces it starts a new one.
	branch, err := goproc.Lookup[order](ctx, "branch")
	if err != nil {
		t.Fatalf("TestTree: Lookup(): got err == %s, want err == nil", err)
	}
	if err := branch.Send(ctx, order{End: "exit"}); err != nil && !errors.IsType(err, errors.TypeNodeDown) {
		t.Errorf("TestTree: Send(): got err == %s, want err == nil", err)
	}
	if got := <-exit; got.Kind != goproc.ExitStopped {
		t.Errorf("TestTree: leaf: got %v, want %v", got, goproc.ExitStopped)
	}
	eventually(
		t, "leaf to be replaced",
		func() bool {
			now := pids(ctx, "leaf")["leaf"]
			return now.ID != 0 && now != leaf
		},
	)
}

func TestStart(t *testing.T) {
	t.Parallel()

	good := NewChild("a", childFn, false)
	tests := []struct {
		name     string
		children []Child
		options  []Option
		wantErr  bool
	}{
		{name: "Success: defaults", children: []Child{good}},
		{name: "Success: all options", children: []Child{NewChild("a", childFn, false, WithRestart(Never), WithSpawn(goproc.WithMailbox(1)))}, options: []Option{WithStrategy(OneForAll), WithLimit(1, time.Second)}},
		{name: "Error: no children", wantErr: true},
		{name: "Error: zero Child", children: []Child{{}}, wantErr: true},
		{name: "Error: empty name", children: []Child{NewChild("", childFn, false)}, wantErr: true},
		{name: "Error: duplicate name", children: []Child{good, good}, wantErr: true},
		{name: "Error: invalid strategy", children: []Child{good}, options: []Option{WithStrategy(UnknownStrategy)}, wantErr: true},
		{name: "Error: negative limit", children: []Child{good}, options: []Option{WithLimit(-1, time.Second)}, wantErr: true},
		{name: "Error: period is 0", children: []Child{good}, options: []Option{WithLimit(1, 0)}, wantErr: true},
		{name: "Error: invalid restart", children: []Child{NewChild("a", childFn, false, WithRestart(UnknownRestart))}, wantErr: true},
		{name: "Error: second child cannot be spawned", children: []Child{good, NewChild("b", childFn, false, WithSpawn(goproc.WithMailbox(-1)))}, wantErr: true},
		{name: "Error: the function of a child cannot be spawned", children: []Child{NewChild("a", goproc.ProcFunc[bool, order](nil), false)}, wantErr: true},
	}

	base := newContext(t, goproc.WithShared(1))
	for _, test := range tests {
		ctx, cancel := context.WithCancel(base)
		s, err := Start(ctx, test.children, test.options...)
		cancel()
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestStart(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestStart(%s): got err == %s, want err == nil", test.name, err)
		}
		if err == nil {
			s.Wait()
		}
		if left := pids(base, "a", "b"); len(left) != 0 {
			t.Errorf("TestStart(%s): got children %v, want none", test.name, left)
		}
	}
}

// TestTreeTimeoutCoversRuntimeTimeouts checks that by default the supervisor waits for the descendants of a child that
// ended for as long as they can take to be killed by the Runtime: the child's grace, then theirs and the start timeout.
// It would otherwise give up, and stop, while they still end by themselves.
func TestTreeTimeoutCoversRuntimeTimeouts(t *testing.T) {
	ctx := newContext(t, goproc.WithCancelGrace(90*time.Second), goproc.WithStartTimeout(40*time.Second))
	if got, want := treeTimeout(ctx, options{}.defaults()), 2*90*time.Second+40*time.Second; got < want {
		t.Errorf("treeTimeout() with a grace of 90s and a start timeout of 40s: got %v, want at least %v", got, want)
	}
	if got := treeTimeout(newContext(t), options{}.defaults()); got != time.Minute {
		t.Errorf("treeTimeout() with the Runtime's defaults: got %v, want 1m", got)
	}
	o, err := resolveOptions([]Option{WithTreeTimeout(time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	if got := treeTimeout(ctx, o); got != time.Second {
		t.Errorf("treeTimeout() with WithTreeTimeout(1s): got %v, want 1s", got)
	}
}

// TestStartAfterWrappedCancellationKeepsCause checks that Start, with a ctx that ended with a cause that wraps
// context.Canceled, reports the cause, which tells why it ended.
func TestStartAfterWrappedCancellationKeepsCause(t *testing.T) {
	ctx, cancel := context.WithCancelCause(newContext(t))
	child := Child{
		name: "child",
		start: func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
			return nil, nil, nil, errors.New("must not start")
		},
	}
	cause := fmt.Errorf("shutting down: %w", context.Canceled)
	cancel(cause)
	_, err := Start(ctx, []Child{child})
	if !errors.Is(err, cause) || !errors.IsType(err, errors.TypeCanceled) {
		t.Fatalf("Start() = %v, want errors.TypeCanceled matching the cause %q", err, cause)
	}
}

// TestStartFailingAfterCancellationKeepsCause checks that Start, when a child fails to start after ctx ended with a
// cause, reports the cause along with the failure.
func TestStartFailingAfterCancellationKeepsCause(t *testing.T) {
	ctx, cancel := context.WithCancelCause(newContext(t))
	cause := errors.New("shutting down")
	failure := errors.New("could not start")
	child := Child{
		name: "child",
		start: func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
			cancel(cause)
			return nil, nil, nil, failure
		},
	}
	_, err := Start(ctx, []Child{child})
	if !errors.IsType(err, errors.TypeCanceled) || !errors.Is(err, context.Canceled) || !errors.Is(err, cause) || !errors.Is(err, failure) {
		t.Fatalf("Start() = %v, want errors.TypeCanceled matching context.Canceled, the cause and the failure", err)
	}
}

// TestRestartLimitNamesTheChildThatFailed checks that the error of a group restart that hit the limit names the child
// whose failure was the last restart, a sibling that kept failing to start, rather than the one whose exit began it.
func TestRestartLimitNamesTheChildThatFailed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Attach(t.Context()))
	defer cancel()
	idle := func(context.Context) error { return nil }
	var dbStarts atomic.Int32
	db := Child{name: "db", restart: Always}
	db.start = func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
		if dbStarts.Add(1) > 1 {
			return nil, nil, nil, errors.New("db cannot start")
		}
		return idle, nil, make(chan goproc.Exit), nil
	}
	apiExits := make(chan goproc.Exit, 1)
	api := Child{name: "api", restart: Always}
	api.start = func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
		return idle, nil, apiExits, nil
	}
	s, err := Start(ctx, []Child{db, api}, WithStrategy(OneForAll), WithLimit(3, time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	apiExits <- goproc.Exit{Kind: goproc.ExitError, Err: errors.New("api failed")}
	err = s.Wait()
	if !errors.IsType(err, errors.TypeRestartLimit) || !strings.Contains(err.Error(), `child "db"`) {
		t.Fatalf("Wait() = %v, want errors.TypeRestartLimit naming child \"db\"", err)
	}
}

// TestRestartEndedByPermanentCauseIsShutdown checks that a supervisor whose ctx ends, with a cause that is permanent as
// of a linked actor that failed, while it starts a child again, shuts down without an error, as it does otherwise.
func TestRestartEndedByPermanentCauseIsShutdown(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Attach(t.Context()))
	defer cancel(nil)
	idle := func(context.Context) error { return nil }
	exits := make(chan goproc.Exit, 1)
	var starts atomic.Int32
	child := Child{name: "child", restart: Always}
	child.start = func(ctx context.Context, _ context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
		if starts.Add(1) > 1 {
			cancel(errors.Permanent(errors.New("peer failed")))
			return nil, nil, nil, canceled(ctx)
		}
		return idle, nil, exits, nil
	}
	s, err := Start(ctx, []Child{child})
	if err != nil {
		t.Fatal(err)
	}
	exits <- goproc.Exit{Kind: goproc.ExitError, Err: errors.New("failed")}
	if err := s.Wait(); err != nil {
		t.Fatalf("Wait() = %v, want nil, as ctx ended", err)
	}
}

// TestUnconfirmedShutdownIsReportedAfterCancel checks that a child whose descendants were not confirmed gone during a
// group restart is reported by Wait(), also when ctx ends while the other children of the group stop, which ends the
// restart without its error.
func TestUnconfirmedShutdownIsReportedAfterCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Attach(t.Context()))
	defer cancel()
	exits := make(chan goproc.Exit, 1)
	stopping := make(chan struct{}, 4)
	child := func(name string, ex chan goproc.Exit, stop, tree func(context.Context) error) Child {
		return Child{name: name, restart: Always, start: func(context.Context, context.Context) (func(context.Context) error, func(context.Context) error, <-chan goproc.Exit, error) {
			return stop, tree, ex, nil
		}}
	}
	ok := func(context.Context) error { return nil }
	slow := func(context.Context) error {
		stopping <- struct{}{}
		time.Sleep(300 * time.Millisecond)
		return nil
	}
	stuck := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	s, err := Start(ctx, []Child{
		child("slow", make(chan goproc.Exit), slow, ok),
		child("stuck", make(chan goproc.Exit), ok, stuck),
		child("stuck too", make(chan goproc.Exit), ok, stuck),
		child("trigger", exits, ok, ok),
	}, WithStrategy(OneForAll), WithTreeTimeout(100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	exits <- goproc.Exit{Kind: goproc.ExitNormal}
	<-stopping // The waits for "stuck" and "stuck too" timed out already.
	cancel()
	err = s.Wait()
	if !errors.IsType(err, errors.TypeStopped) {
		t.Fatalf("Wait() = %v, want errors.TypeStopped", err)
	}
	for _, name := range []string{"stuck", "stuck too"} {
		if !strings.Contains(err.Error(), fmt.Sprintf("child %q and", name)) {
			t.Errorf("Wait() = %v, want it to name child %q", err, name)
		}
	}
}
