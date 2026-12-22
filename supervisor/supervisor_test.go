package supervisor

import (
	"os"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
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
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case o := <-mailbox:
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
	}
}

// treeFn supervises a child named "leaf" until it is told to crash.
func treeFn(ctx context.Context, _ struct{}, mailbox <-chan order) error {
	if _, err := Start(ctx, []Child{NewChild("leaf", childFn, false)}); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
	case <-mailbox:
		os.Exit(3)
	}
	return nil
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
