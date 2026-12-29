package goproc

import (
	"bufio"
	"fmt"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/generics/promises"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/goproc/codec"
	"github.com/johnsiilver/goproc/errors"
)

// envParent makes the test binary act as a program that uses goproc and then dies. See TestParentDeath.
const envParent = "GOPROC_TEST_PARENT"

// testPrograms are what the test binary acts as instead of running the tests when their environment variable is set.
var testPrograms = map[string]func(){envParent: dyingParent}

func TestMain(m *testing.M) {
	Main()

	for env, program := range testPrograms {
		if os.Getenv(env) != "" {
			program()
		}
	}
	os.Exit(m.Run())
}

func doubleFn(ctx context.Context, i int) (int, error) { return i * 2, nil }

func tripleFn(ctx context.Context, i int) (int, error) { return i * 3, nil }

// quadrupleFn calls a function in another process twice.
func quadrupleFn(ctx context.Context, i int) (int, error) {
	r := <-Go(ctx, doubleFn, i)
	if r.Err != nil {
		return 0, r.Err
	}
	r = <-Go(ctx, doubleFn, r.V)
	return r.V, r.Err
}

type order struct {
	Item  string
	Count int
	Tags  map[string][]string
}

type receipt struct {
	Order order
	PID   int
}

func buyFn(ctx context.Context, o order) (receipt, error) {
	return receipt{Order: o, PID: os.Getpid()}, nil
}

// zeroOfFn tells which type it was instantiated with.
func zeroOfFn[T any](ctx context.Context, _ int) (string, error) {
	var zero T
	return fmt.Sprintf("%T", zero), nil
}

func crashFn(ctx context.Context, _ int) (int, error) { panic("oh no") }

func pidFn(ctx context.Context, _ struct{}) (int, error) { return os.Getpid(), nil }

func argv0Fn(ctx context.Context, _ struct{}) (string, error) { return os.Args[0], nil }

func lenFn(ctx context.Context, s string) (int, error) { return len(s), nil }

func stringFn(_ context.Context, n int) (string, error) { return strings.Repeat("x", n), nil }

func sleeperFn(_ context.Context, _ struct{}) (string, error) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return "", err
	}
	defer listener.Close()
	file, err := listener.File()
	if err != nil {
		return "", err
	}
	defer file.Close()

	cmd := exec.Command("/bin/sleep", "30")
	cmd.ExtraFiles = []*os.File{file}
	if err := cmd.Start(); err != nil {
		return "", err
	}
	return listener.Addr().String(), nil
}

func nothingFn(ctx context.Context, _ struct{}) (struct{}, error) { return struct{}{}, nil }

func userErrFn(ctx context.Context, _ struct{}) (int, error) {
	return 0, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(fmt.Errorf("wrong")))
}

func plainErrFn(ctx context.Context, i int) (int, error) {
	if i < 0 {
		return 0, fmt.Errorf("negative")
	}
	return i, nil
}

func panicsFn(ctx context.Context, _ struct{}) (int, error) { panic("oh no") }

func goPanicsFn(ctx context.Context, _ struct{}) (int, error) {
	go func() { panic("a goroutine nobody can recover") }() // A raw goroutine, as a pool is not what user code may use.
	select {}
}

func goexitsFn(ctx context.Context, _ struct{}) (int, error) {
	(&testing.T{}).SkipNow() // Calls runtime.Goexit().
	return 0, nil
}

func exitsFn(ctx context.Context, code int) (int, error) {
	os.Exit(code)
	return 0, nil
}

func exitsOnZeroFn(ctx context.Context, i int) (int, error) {
	if i == 0 {
		os.Exit(3)
	}
	return i, nil
}

// announce tells the test which process is running the function.
func announce(file string) error {
	if err := os.WriteFile(file+".tmp", []byte(fmt.Sprint(os.Getpid())), 0600); err != nil {
		return err
	}
	return os.Rename(file+".tmp", file)
}

func waitsCtxFn(ctx context.Context, file string) (int, error) {
	if err := announce(file); err != nil {
		return 0, err
	}
	<-ctx.Done()
	return 0, ctx.Err()
}

func ignoresCtxFn(ctx context.Context, file string) (int, error) {
	if err := announce(file); err != nil {
		return 0, err
	}
	select {}
}

func returnsLateFn(_ context.Context, addr string) (int, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	var release [1]byte
	_, err = conn.Read(release[:])
	return 0, err
}

// nestedExitFn calls a function in another process that exits that process.
func nestedExitFn(ctx context.Context, code int) (int, error) {
	r := <-Go(ctx, exitsFn, code)
	return r.V, r.Err
}

// leaveFn calls ignoresCtxFn in another process, and exits this process while that runs. Its lease on that process
// ends without a release.
func leaveFn(ctx context.Context, file string) (int, error) {
	ch := Go(ctx, ignoresCtxFn, file)
	for {
		if _, err := os.Stat(file); err == nil {
			os.Exit(1)
		}
		select {
		case r := <-ch:
			return r.V, fmt.Errorf("ignoresCtxFn returned: %v", r.Err)
		case <-time.After(time.Millisecond):
		}
	}
}

// nestedFn calls itself until depth is 0 and returns the PID of every process along the way.
func nestedFn(ctx context.Context, depth int) ([]int, error) {
	pids := []int{os.Getpid()}
	if depth == 0 {
		return pids, nil
	}
	r := <-Go(ctx, nestedFn, depth-1)
	return append(pids, r.V...), r.Err
}

func deadlineFn(ctx context.Context, _ struct{}) (time.Time, error) {
	d, _ := ctx.Deadline()
	return d, nil
}

func badOutputFn(ctx context.Context, _ struct{}) (any, error) { return struct{ A int }{1}, nil }

func hasEnvFn(ctx context.Context, _ struct{}) (bool, error) {
	return strings.Contains(strings.Join(os.Environ(), "\n"), "GOPROC_"), nil
}

var (
	overlapMu           sync.Mutex
	overlapNow, overMax int
)

// overlapFn returns the most calls that have been running at the same time in this process.
func overlapFn(ctx context.Context, d time.Duration) (int, error) {
	overlapMu.Lock()
	overlapNow++
	overMax = max(overMax, overlapNow)
	overlapMu.Unlock()

	time.Sleep(d)

	overlapMu.Lock()
	defer overlapMu.Unlock()
	overlapNow--
	return overMax, nil
}

// newRuntime returns a Context with a new Runtime attached, which is closed when the test ends.
func newRuntime(t *testing.T, options ...Option) (context.Context, *Runtime) {
	t.Helper()
	ctx := context.Attach(t.Context())
	r, err := New(ctx, options...)
	if err != nil {
		t.Fatalf("%s: New(): got err == %s, want err == nil", t.Name(), err)
	}
	t.Cleanup(
		func() {
			if err := r.Close(context.Background()); err != nil {
				t.Errorf("%s: Close(): got err == %s, want err == nil", t.Name(), err)
			}
		},
	)
	return Attach(ctx, r), r
}

// eventually waits for cond to become true.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("%s: timed out waiting for: %s", t.Name(), what)
}

// announced waits for a function to call announce() and returns its PID.
func announced(t *testing.T, file string) int {
	t.Helper()
	p := 0
	eventually(
		t, "function to start",
		func() bool {
			b, err := os.ReadFile(file)
			if err != nil {
				return false
			}
			_, err = fmt.Sscan(string(b), &p)
			return err == nil
		},
	)
	return p
}

func alive(pid int) bool {
	return syscall.Kill(pid, 0) == nil
}

func TestGo(t *testing.T) {
	t.Parallel()

	user := func(ctx context.Context) error { return errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, nil) }

	// Callers branch on these types: errors.Is() working across processes is a documented promise of Go().
	tests := []struct {
		name    string
		call    func(ctx context.Context) (any, error)
		want    any
		wantErr bool
		wantIs  []func(ctx context.Context) error
	}{
		{
			name: "Success: returns the output",
			call: func(ctx context.Context) (any, error) { r := <-Go(ctx, doubleFn, 21); return r.V, r.Err },
			want: 42,
		},
		{
			name: "Success: the zero value is sent correctly",
			call: func(ctx context.Context) (any, error) { r := <-Go(ctx, doubleFn, 0); return r.V, r.Err },
			want: 0,
		},
		{
			name: "Success: empty structs can be input and output",
			call: func(ctx context.Context) (any, error) { r := <-Go(ctx, nothingFn, struct{}{}); return r.V, r.Err },
			want: struct{}{},
		},
		{
			name: "Success: the function does not see our environment variables",
			call: func(ctx context.Context) (any, error) { r := <-Go(ctx, hasEnvFn, struct{}{}); return r.V, r.Err },
			want: false,
		},
		{
			name: "Success: the function sees the os.Args[0] of this process",
			call: func(ctx context.Context) (any, error) { r := <-Go(ctx, argv0Fn, struct{}{}); return r.V, r.Err },
			want: os.Args[0],
		},
		{
			name: "Success: another function of the same type",
			call: func(ctx context.Context) (any, error) { r := <-Go(ctx, tripleFn, 21); return r.V, r.Err },
			want: 63,
		},
		{
			name: "Success: the function calls a function in another process",
			call: func(ctx context.Context) (any, error) { r := <-Go(ctx, quadrupleFn, 21); return r.V, r.Err },
			want: 84,
		},
		{
			name: "Success: struct types",
			call: func(ctx context.Context) (any, error) {
				r := <-Go(ctx, buyFn, order{Item: "pen", Count: 2, Tags: map[string][]string{"color": {"red", "blue"}}})
				if r.Err == nil && r.V.PID == os.Getpid() {
					return nil, fmt.Errorf("ran in this process")
				}
				return r.V.Order, r.Err
			},
			want: order{Item: "pen", Count: 2, Tags: map[string][]string{"color": {"red", "blue"}}},
		},
		{
			name: "Success: generic function",
			call: func(ctx context.Context) (any, error) { r := <-Go(ctx, zeroOfFn[order], 0); return r.V, r.Err },
			want: "goproc.order",
		},
		{
			name: "Success: generic function with another type argument",
			call: func(ctx context.Context) (any, error) { r := <-Go(ctx, zeroOfFn[receipt], 0); return r.V, r.Err },
			want: "goproc.receipt",
		},
		{
			name:    "Error: the function returns an error with its own Category and Type",
			call:    func(ctx context.Context) (any, error) { r := <-Go(ctx, userErrFn, struct{}{}); return r.V, r.Err },
			wantErr: true,
			wantIs:  []func(ctx context.Context) error{user, func(context.Context) error { return errors.ErrPermanent }},
		},
		{
			name:    "Error: the function returns a plain error",
			call:    func(ctx context.Context) (any, error) { r := <-Go(ctx, plainErrFn, -1); return r.V, r.Err },
			wantErr: true,
			wantIs:  []func(ctx context.Context) error{is(errors.CatRemote, errors.TypeFunc)},
		},
		{
			name:    "Error: the function panics",
			call:    func(ctx context.Context) (any, error) { r := <-Go(ctx, panicsFn, struct{}{}); return r.V, r.Err },
			wantErr: true,
			wantIs:  []func(ctx context.Context) error{is(errors.CatRemote, errors.TypePanic)},
		},
		{
			name:    "Error: the function calls runtime.Goexit",
			call:    func(ctx context.Context) (any, error) { r := <-Go(ctx, goexitsFn, struct{}{}); return r.V, r.Err },
			wantErr: true,
			wantIs:  []func(ctx context.Context) error{is(errors.CatRemote, errors.TypePanic)},
		},
		{
			name:    "Error: a goroutine of the function panics",
			call:    func(ctx context.Context) (any, error) { r := <-Go(ctx, goPanicsFn, struct{}{}); return r.V, r.Err },
			wantErr: true,
			wantIs:  []func(ctx context.Context) error{is(errors.CatProcess, errors.TypeNodeDown)},
		},
		{
			name:    "Error: the function exits the process",
			call:    func(ctx context.Context) (any, error) { r := <-Go(ctx, exitsFn, 0); return r.V, r.Err },
			wantErr: true,
			wantIs:  []func(ctx context.Context) error{is(errors.CatProcess, errors.TypeNodeDown)},
		},
		{
			name:    "Error: the process of a nested call exits",
			call:    func(ctx context.Context) (any, error) { r := <-Go(ctx, nestedExitFn, 3); return r.V, r.Err },
			wantErr: true,
			wantIs:  []func(ctx context.Context) error{is(errors.CatProcess, errors.TypeNodeDown)},
		},
		{
			name:    "Error: top-level interface outputs are rejected",
			call:    func(ctx context.Context) (any, error) { r := <-Go(ctx, badOutputFn, struct{}{}); return r.V, r.Err },
			wantErr: true,
			wantIs:  []func(ctx context.Context) error{is(errors.CatRequest, errors.TypeBadArgs)},
		},
		{
			name: "Error: the Context has no Runtime",
			call: func(ctx context.Context) (any, error) {
				r := <-Go(context.Background(), doubleFn, 1)
				return r.V, r.Err
			},
			wantErr: true,
			wantIs:  []func(ctx context.Context) error{is(errors.CatRequest, errors.TypeNoRuntime)},
		},
	}

	isolated, _ := newRuntime(t)
	prewarmed, _ := newRuntime(t, WithPrewarm(2))
	shared, _ := newRuntime(t, WithShared(2))

	for _, test := range tests {
		for mode, ctx := range map[string]context.Context{"isolated": isolated, "prewarmed": prewarmed, "shared": shared} {
			got, err := test.call(ctx)
			switch {
			case err == nil && test.wantErr:
				t.Errorf("TestGo(%s)(%s): got err == nil, want err != nil", test.name, mode)
				continue
			case err != nil && !test.wantErr:
				t.Errorf("TestGo(%s)(%s): got err == %s, want err == nil", test.name, mode, err)
				continue
			case err != nil:
				for _, want := range test.wantIs {
					if !errors.Is(err, want(ctx)) {
						t.Errorf("TestGo(%s)(%s): got err == %s, which is not the expected type", test.name, mode, err)
					}
				}
				continue
			}
			if diff := pretty.Compare(test.want, got); diff != "" {
				t.Errorf("TestGo(%s)(%s): -want/+got:\n%s", test.name, mode, diff)
			}
		}
	}
}

func is(c errors.Category, typ errors.Type) func(ctx context.Context) error {
	return func(ctx context.Context) error { return errors.E(ctx, c, typ, nil) }
}

func TestGoPlacement(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		options []Option
		want    int // Number of processes that 6 calls use.
	}{
		{name: "Success: each call has its own process by default", want: 6},
		{name: "Success: prewarmed processes are used once", options: []Option{WithPrewarm(2)}, want: 6},
		{name: "Success: shared processes are reused", options: []Option{WithShared(1)}, want: 1},
	}

	for _, test := range tests {
		ctx, _ := newRuntime(t, test.options...)
		pids := map[int]bool{}
		for i := 0; i < 6; i++ {
			r := <-Go(ctx, pidFn, struct{}{})
			if r.Err != nil {
				t.Errorf("TestGoPlacement(%s): got err == %s, want err == nil", test.name, r.Err)
				continue
			}
			pids[r.V] = true
		}
		if len(pids) != test.want || pids[os.Getpid()] {
			t.Errorf("TestGoPlacement(%s): got PIDs %v (ours is %d), want %d different ones", test.name, pids, os.Getpid(), test.want)
		}
	}
}

func TestGoConcurrent(t *testing.T) {
	t.Parallel()

	for _, options := range [][]Option{nil, {WithPrewarm(3)}, {WithShared(3)}, {WithShared(2), WithMaxConcurrent(1)}} {
		ctx, _ := newRuntime(t, options...)
		var chs []<-chan promises.Response[int]
		for i := 0; i < 30; i++ {
			chs = append(chs, Go(ctx, doubleFn, i))
		}
		for i, ch := range chs {
			if r := <-ch; r.Err != nil || r.V != i*2 {
				t.Errorf("TestGoConcurrent: call %d: got (%d, %v), want (%d, nil)", i, r.V, r.Err, i*2)
			}
		}
	}
}

func TestGoNested(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		options []Option
		want    int // Number of processes used.
	}{
		{name: "Success: every call has its own process", want: 4},
		{name: "Success: a limit of 1 does not deadlock", options: []Option{WithShared(1), WithMaxConcurrent(1)}, want: 1},
	}

	for _, test := range tests {
		ctx, _ := newRuntime(t, test.options...)
		r := <-Go(ctx, nestedFn, 3)
		if r.Err != nil {
			t.Errorf("TestGoNested(%s): got err == %s, want err == nil", test.name, r.Err)
			continue
		}
		pids := map[int]bool{}
		for _, p := range r.V {
			pids[p] = true
		}
		if len(r.V) != 4 || len(pids) != test.want {
			t.Errorf("TestGoNested(%s): got PIDs %v, want 4 from %d processes", test.name, r.V, test.want)
		}
	}
}

// TestGoNestedCallerDeath tests that a process is killed when the process that called a function in it dies, as that
// ends the lease without a release.
func TestGoNestedCallerDeath(t *testing.T) {
	t.Parallel()

	ctx, _ := newRuntime(t)
	file := filepath.Join(t.TempDir(), "pid")
	if r := <-Go(ctx, leaveFn, file); r.Err == nil {
		t.Fatalf("TestGoNestedCallerDeath: got err == nil, want err != nil")
	}
	pid := announced(t, file)
	eventually(t, "the process that ran ignoresCtxFn to be killed", func() bool { return !alive(pid) })
}

func TestGoCleansUpProcessGroupOnExit(t *testing.T) {
	t.Parallel()

	ctx, _ := newRuntime(t)
	r := <-Go(ctx, sleeperFn, struct{}{})
	if r.Err != nil {
		t.Fatal(r.Err)
	}
	eventually(t, "the descendant to release its listening socket", func() bool {
		l, err := net.Listen("tcp4", r.V)
		if err != nil {
			return false
		}
		l.Close()
		return true
	})
}

func TestGoMaxConcurrent(t *testing.T) {
	t.Parallel()

	ctx, _ := newRuntime(t, WithShared(1), WithMaxConcurrent(2))
	var chs []<-chan promises.Response[int]
	for i := 0; i < 8; i++ {
		chs = append(chs, Go(ctx, overlapFn, 20*time.Millisecond))
	}
	for _, ch := range chs {
		if r := <-ch; r.Err != nil || r.V > 2 {
			t.Errorf("TestGoMaxConcurrent: got (%d, %v), want at most 2 and no error", r.V, r.Err)
		}
	}
}

func TestGoDeadline(t *testing.T) {
	t.Parallel()

	ctx, _ := newRuntime(t)
	want := time.Now().Add(time.Hour)
	ctx, cancel := context.WithDeadline(ctx, want)
	defer cancel()
	if r := <-Go(ctx, deadlineFn, struct{}{}); r.Err != nil || !r.V.Equal(want) {
		t.Errorf("TestGoDeadline: got (%v, %v), want (%v, nil)", r.V, r.Err, want)
	}
}

func TestGoCancel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		fn       func(context.Context, string) (int, error)
		options  []Option
		wantDead bool
	}{
		{name: "Error: the function returns when cancelled", fn: waitsCtxFn, wantDead: true},
		{name: "Error: the function ignores being cancelled, so its process is killed", fn: ignoresCtxFn, wantDead: true},
		{name: "Error: the function ignores being cancelled in a shared process, which lives on", fn: ignoresCtxFn, options: []Option{WithShared(1)}},
		{name: "Error: the function returns when cancelled in a shared process", fn: waitsCtxFn, options: []Option{WithShared(1)}},
	}

	for i, test := range tests {
		base, _ := newRuntime(t, append(test.options, WithCancelGrace(300*time.Millisecond))...)
		ctx, cancel := context.WithCancel(base)
		file := fmt.Sprintf("%s/%d", t.TempDir(), i)

		ch := Go(ctx, test.fn, file)
		p := announced(t, file)
		cancel()
		// Callers tell cancellation apart from failure with context.Canceled.
		if r := <-ch; !errors.Is(r.Err, context.Canceled) {
			t.Errorf("TestGoCancel(%s): got err == %v, want context.Canceled", test.name, r.Err)
		}

		if test.wantDead {
			eventually(t, "process to be gone", func() bool { return !alive(p) })
		}
		if r := <-Go(base, doubleFn, 2); r.Err != nil || r.V != 4 {
			t.Errorf("TestGoCancel(%s): the next call: got (%d, %v), want (4, nil)", test.name, r.V, r.Err)
		}
	}
}

// TestGoCancelWaiting cancels a call while it waits for a slot of WithMaxConcurrent in the shared process: the caller
// learns at once, and the function never runs, also when the slot frees up later.
func TestGoCancelWaiting(t *testing.T) {
	t.Parallel()

	base, _ := newRuntime(t, WithShared(1), WithMaxConcurrent(1), WithCancelGrace(300*time.Millisecond))
	dir := t.TempDir()
	holding, release := context.WithCancel(base)
	defer release()
	holder := Go(holding, waitsCtxFn, dir+"/holder")
	announced(t, dir+"/holder")

	ctx, cancel := context.WithCancel(base)
	waiting := Go(ctx, waitsCtxFn, dir+"/waiting")
	time.Sleep(200 * time.Millisecond) // Gives the call time to reach the process and wait for the slot.
	cancel()
	// Callers tell cancellation apart from failure with context.Canceled.
	if r := <-waiting; !errors.Is(r.Err, context.Canceled) {
		t.Errorf("TestGoCancelWaiting: the waiting call: got err == %v, want context.Canceled", r.Err)
	}

	release()
	if r := <-holder; !errors.Is(r.Err, context.Canceled) {
		t.Errorf("TestGoCancelWaiting: the holding call: got err == %v, want context.Canceled", r.Err)
	}
	// This call needs the slot too, so the cancelled function would have had its chance to run by the time it is done.
	if r := <-Go(base, doubleFn, 2); r.Err != nil || r.V != 4 {
		t.Errorf("TestGoCancelWaiting: the next call: got (%d, %v), want (4, nil)", r.V, r.Err)
	}
	if _, err := os.Stat(dir + "/waiting"); err == nil {
		t.Errorf("TestGoCancelWaiting: the cancelled function ran, want it never to run")
	}
}

func TestGoAbandonedLimitedCallRecyclesWorker(t *testing.T) {
	t.Parallel()

	base, _ := newRuntime(t, WithShared(1), WithMaxConcurrent(2), WithCancelGrace(100*time.Millisecond))
	ctx, cancel := context.WithCancel(base)
	file := t.TempDir() + "/worker"
	abandoned := Go(ctx, ignoresCtxFn, file)
	pid := announced(t, file)
	cancel()
	if r := <-abandoned; !errors.Is(r.Err, context.Canceled) {
		t.Fatalf("abandoned call: got err %v, want context.Canceled", r.Err)
	}
	if r := <-Go(base, pidFn, struct{}{}); r.Err != nil || r.V == pid {
		t.Fatalf("next call = (%d, %v), want a replacement for pid %d", r.V, r.Err, pid)
	}
}

func TestGoReclaimsSlotWhenAbandonedCallReturns(t *testing.T) {
	t.Parallel()

	base, _ := newRuntime(t, WithShared(1), WithMaxConcurrent(1), WithCancelGrace(100*time.Millisecond))
	actor := mustSpawn(t, base)
	before := <-actor.Ask(base, osPid)
	if before.Err != nil {
		t.Fatal(before.Err)
	}
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err := ln.SetDeadline(time.Now().Add(20 * time.Second)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(base)
	defer cancel()
	pending := Go(ctx, returnsLateFn, ln.Addr().String())
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	cancel()
	if r := <-pending; !errors.Is(r.Err, context.Canceled) {
		t.Fatalf("abandoned call: got err %v, want context.Canceled", r.Err)
	}
	if _, err := conn.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	check, stop := context.WithTimeout(base, 5*time.Second)
	defer stop()
	if r := <-Go(check, pidFn, struct{}{}); r.Err != nil || r.V != before.V {
		t.Fatalf("call after late completion = (%d, %v), want existing pid %d", r.V, r.Err, before.V)
	}
}

func TestWorkerRecyclingPreservesLastActorExit(t *testing.T) {
	t.Parallel()

	base, _ := newRuntime(t, WithShared(1), WithMaxConcurrent(1), WithCancelGrace(100*time.Millisecond))
	ctx, stop := context.WithTimeout(base, 20*time.Second)
	defer stop()
	actor, exit, err := SpawnMonitor(ctx, workerFn, "")
	if err != nil {
		t.Fatal(err)
	}
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	file := t.TempDir() + "/worker"
	abandoned := Go(callCtx, ignoresCtxFn, file)
	pid := announced(t, file)
	cancel()
	if r := <-abandoned; !errors.Is(r.Err, context.Canceled) {
		t.Fatalf("abandoned call: got err %v, want context.Canceled", r.Err)
	}
	if err := actor.Send(ctx, command{End: "return"}); err != nil {
		t.Fatal(err)
	}
	if e, ok := <-exit; !ok || e.Kind != ExitNormal {
		t.Fatalf("last actor exit = (%v, %v), want ExitNormal", e, ok)
	}
	if r := <-Go(ctx, pidFn, struct{}{}); r.Err != nil || r.V == pid {
		t.Fatalf("next call = (%d, %v), want a replacement for pid %d", r.V, r.Err, pid)
	}
}

func TestIdleStreamDoesNotHoldExecutionSlot(t *testing.T) {
	t.Parallel()

	base, _ := newRuntime(t, WithShared(1), WithMaxConcurrent(1))
	if r := <-Go(base, doubleFn, 1); r.Err != nil {
		t.Fatal(r.Err)
	}
	ctx, cancel := context.WithTimeout(base, 20*time.Second)
	defer cancel()
	in := make(chan int, 1)
	defer close(in)
	in <- 2
	out := Stream(ctx, doubleFn, in)
	if r := <-out; r.Err != nil || r.V != 4 {
		t.Fatalf("first stream item = (%d, %v), want (4, nil)", r.V, r.Err)
	}
	r := <-Go(ctx, doubleFn, 3)
	if r.Err != nil || r.V != 6 {
		t.Fatalf("call while stream is idle = (%d, %v), want (6, nil)", r.V, r.Err)
	}
	in <- r.V
	if r := <-out; r.Err != nil || r.V != 12 {
		t.Fatalf("second stream item = (%d, %v), want (12, nil)", r.V, r.Err)
	}
}

func TestGoSharedRestart(t *testing.T) {
	t.Parallel()

	ctx, _ := newRuntime(t, WithShared(1))
	for i := 0; i < 2; i++ {
		if r := <-Go(ctx, exitsFn, 3); r.Err == nil {
			t.Errorf("TestGoSharedRestart: got err == nil, want err != nil")
		}
		if r := <-Go(ctx, doubleFn, 2); r.Err != nil || r.V != 4 {
			t.Errorf("TestGoSharedRestart: after the process died: got (%d, %v), want (4, nil)", r.V, r.Err)
		}
	}
}

func TestStream(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		fn   func(context.Context, int) (int, error)
		in   []int
		want []int // -1 is an error.
	}{
		{name: "Success: no input", fn: doubleFn},
		{name: "Success: outputs are in order", fn: doubleFn, in: []int{1, 2, 3}, want: []int{2, 4, 6}},
		{name: "Success: continues after the function returns an error", fn: plainErrFn, in: []int{1, -5, 3}, want: []int{1, -1, 3}},
		{name: "Error: stops when the process dies", fn: exitsOnZeroFn, in: []int{1, 0, 3}, want: []int{1, -1}},
		{name: "Error: stops when the function panics", fn: crashFn, in: []int{1, 2}, want: []int{-1}},
	}

	for _, options := range [][]Option{nil, {WithShared(1)}} {
		base, _ := newRuntime(t, options...)
		for _, test := range tests {
			ctx, cancel := context.WithCancel(base)
			in := make(chan int, len(test.in))
			for _, i := range test.in {
				in <- i
			}
			close(in)

			var got []int
			for r := range Stream(ctx, test.fn, in) {
				if r.Err != nil {
					r.V = -1
				}
				got = append(got, r.V)
			}
			if diff := pretty.Compare(test.want, got); diff != "" {
				t.Errorf("TestStream(%s): -want/+got:\n%s", test.name, diff)
			}
			cancel()
		}
	}
}

func TestStreamCancel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		fn      func(context.Context, string) (int, error)
		timeout time.Duration // The Context ends after this, while the function runs. 0 cancels it after the first output.
		wantErr bool          // An error must arrive, not only the end of the stream.
	}{
		{name: "Error: the caller cancels between inputs", fn: lenFn},
		{name: "Error: the Context ends while the function waits for it", fn: waitsCtxFn, timeout: 2 * time.Second, wantErr: true},
	}

	base, _ := newRuntime(t)
	for i, test := range tests {
		ctx, cancel := context.WithCancel(base)
		if test.timeout > 0 {
			ctx, cancel = context.WithTimeout(base, test.timeout)
		}
		file := fmt.Sprintf("%s/%d", t.TempDir(), i)

		in := make(chan string) // Never closed.
		out := Stream(ctx, test.fn, in)
		in <- file
		switch {
		case test.timeout > 0:
			announced(t, file) // The Context ends while the function is inside the call.
		default:
			if r := <-out; r.Err != nil || r.V != len(file) {
				t.Errorf("TestStreamCancel(%s): got (%d, %v), want (%d, nil)", test.name, r.V, r.Err, len(file))
			}
			cancel()
		}

		gotErr := false
		for r := range out {
			if r.Err == nil {
				t.Errorf("TestStreamCancel(%s): got a value after the Context ended, want only an error", test.name)
			}
			gotErr = gotErr || r.Err != nil
		}
		if test.wantErr && !gotErr {
			t.Errorf("TestStreamCancel(%s): got no error, want one", test.name)
		}
		cancel()
	}
}

// TestStreamEndsWithErrorWhenReadSlowly checks that a stream whose Context ends while a Response waits to be read still
// ends with an error: without one, it looks as if every input was handled.
func TestStreamEndsWithErrorWhenReadSlowly(t *testing.T) {
	t.Parallel()

	base, _ := newRuntime(t)
	for range 3 {
		in := make(chan int, 100)
		for i := range 100 {
			in <- i
		}
		close(in)
		ctx, cancel := context.WithTimeout(base, 500*time.Millisecond)
		var got []error
		for r := range Stream(ctx, doubleFn, in) {
			got = append(got, r.Err)
			time.Sleep(50 * time.Millisecond)
		}
		cancel()
		if len(got) == 100 {
			continue // Every input was handled before the Context ended.
		}
		if got[len(got)-1] == nil {
			t.Errorf("TestStreamEndsWithErrorWhenReadSlowly: %d of 100 Responses, the last without an error", len(got))
		}
	}
}

func waitCtxFn(ctx context.Context, n int) (int, error) {
	<-ctx.Done()
	return n, ctx.Err()
}

// TestCallDeadlineIsReportedAsSuch checks that a function that returns the error of its Context when the deadline of the
// call passes gives context.DeadlineExceeded, not context.Canceled: the end of the call at the deadline must not look
// like a cancellation to the function.
func TestCallDeadlineIsReportedAsSuch(t *testing.T) {
	t.Parallel()

	for _, options := range [][]Option{nil, {WithShared(2)}} {
		base, _ := newRuntime(t, options...)
		canceled := 0
		for i := range 60 {
			ctx, cancel := context.WithTimeout(base, 30*time.Millisecond)
			r := <-Go(ctx, waitCtxFn, i)
			cancel()
			if r.Err == nil {
				t.Fatalf("Go(waitCtxFn) with a deadline: got err == nil")
			}
			if !errors.Is(r.Err, context.DeadlineExceeded) {
				canceled++
				if canceled == 1 {
					t.Logf("first: %v", r.Err)
				}
			}
		}
		if canceled > 0 {
			t.Errorf("TestCallDeadlineIsReportedAsSuch(%v): %d of 60 calls did not report context.DeadlineExceeded", options, canceled)
		}
	}
}

func TestOversizedCallPayloads(t *testing.T) {
	ctx, _ := newRuntime(t, WithShared(1))
	const oversized = 64 << 20 // The string plus its codec overhead exceeds the wire limit.
	s := strings.Repeat("x", oversized)
	check := func(err error) {
		t.Helper()
		if !errors.IsType(err, errors.TypeCodec) || !errors.Is(err, errors.ErrPermanent) {
			t.Fatalf("got %v, want a permanent codec error", err)
		}
	}
	check((<-Go(ctx, lenFn, s)).Err)

	in := make(chan string, 2)
	in <- s
	in <- "ok"
	close(in)
	out := Stream(ctx, lenFn, in)
	check((<-out).Err)
	if r := <-out; r.Err != nil || r.V != 2 {
		t.Fatalf("valid input after oversized input: got (%d, %v)", r.V, r.Err)
	}
	if _, ok := <-out; ok {
		t.Fatal("unexpected extra response")
	}

	sizes := make(chan int, 2)
	sizes <- oversized
	sizes <- 64 << 10 // Exercise a successful vectored result on the same stream.
	close(sizes)
	results := Stream(ctx, stringFn, sizes)
	check((<-results).Err)
	if r := <-results; r.Err != nil || r.V != strings.Repeat("x", 64<<10) {
		t.Fatalf("valid result after oversized result: got %d bytes, %v", len(r.V), r.Err)
	}
	if _, ok := <-results; ok {
		t.Fatal("unexpected extra response")
	}
}

func TestPidCannotCrossRuntimeInstances(t *testing.T) {
	firstCtx, _ := newRuntime(t, WithShared(1))
	secondCtx, _ := newRuntime(t, WithShared(1))
	pid, err := Spawn(firstCtx, workerFn, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := pid.Send(secondCtx, command{Append: 1}); !errors.IsType(err, errors.TypeBadArgs) {
		t.Fatalf("Send() with another Runtime = %v, want BadArgs", err)
	}
	other, err := Spawn(secondCtx, workerFn, "")
	if err != nil {
		t.Fatal(err)
	}
	monitor, err := pid.Monitor(secondCtx)
	if monitor != nil || !errors.IsType(err, errors.TypeBadArgs) {
		t.Fatalf("Monitor() with another Runtime = (%v, %v), want no monitor and BadArgs", monitor, err)
	}
	if err := pid.Stop(secondCtx); !errors.IsType(err, errors.TypeBadArgs) {
		t.Fatalf("Stop() with another Runtime = %v, want BadArgs", err)
	}
	if !isRunning(secondCtx, other) {
		t.Fatal("foreign PID stopped the actor in the second Runtime")
	}
	linker, err := Spawn(secondCtx, attemptsLinkFn, pid)
	if err != nil {
		t.Fatal(err)
	}
	if r := <-linker.Ask(secondCtx, func(reply ReplyTo[bool]) ReplyTo[bool] { return reply }); r.Err != nil || !r.V {
		t.Fatalf("Link() with another Runtime = (%t, %v), want BadArgs from the linking actor", r.V, r.Err)
	}
}

func TestGoSnapshotsInputBeforeReturning(t *testing.T) {
	ctx, _ := newRuntime(t, WithShared(1))
	in := []byte("before")
	result := Go(ctx, echoFn, in)
	copy(in, "after!")
	got := <-result
	if got.Err != nil {
		t.Fatal(got.Err)
	}
	if string(got.V) != "before" {
		t.Fatalf("Go() observed post-return input mutation: %q", got.V)
	}
}

func TestClose(t *testing.T) {
	t.Parallel()

	for _, options := range [][]Option{nil, {WithPrewarm(2)}, {WithShared(2)}} {
		ctx, r := newRuntime(t, options...)
		dir := r.spawner.Dir()
		file := t.TempDir() + "/pid"
		ch := Go(ctx, ignoresCtxFn, file)
		p := announced(t, file)

		for i := 0; i < 2; i++ { // Closing twice is fine.
			if err := r.Close(ctx); err != nil {
				t.Errorf("TestClose: got err == %s, want err == nil", err)
			}
		}
		if alive(p) {
			t.Errorf("TestClose: process is still running")
		}
		if resp := <-ch; resp.Err == nil {
			t.Errorf("TestClose: running call: got err == nil, want err != nil")
		}
		if resp := <-Go(ctx, doubleFn, 1); resp.Err == nil {
			t.Errorf("TestClose: new call: got err == nil, want err != nil")
		}
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Errorf("TestClose: socket directory: got err == %v, want it to not exist", err)
		}
	}
}

// dyingParent starts a function that never returns, reports its PID and waits to be killed.
func dyingParent() {
	ctx := context.Background()
	r, err := New(ctx)
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile(os.Getenv(envParent)+".dir", []byte(r.spawner.Dir()), 0600); err != nil {
		panic(err)
	}
	Go(Attach(ctx, r), ignoresCtxFn, os.Getenv(envParent))
	select {}
}

func TestParentDeath(t *testing.T) {
	t.Parallel()

	file := t.TempDir() + "/pid"
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), envParent+"="+file, "TMPDIR="+os.TempDir())
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatalf("TestParentDeath: got err == %s, want err == nil", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("TestParentDeath: got err == %s, want err == nil", err)
	}
	// Kills the helper when the test ends early, as it never exits on its own. Both calls are harmless after the kill below.
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
	})
	p := announced(t, file)
	dir, err := os.ReadFile(file + ".dir")
	if err != nil {
		t.Fatalf("TestParentDeath: got err == %s, want err == nil", err)
	}

	// A worker that had already crashed can leave its socket behind.
	if err := os.WriteFile(filepath.Join(string(dir), "n999999.sock"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	cmd.Process.Kill()
	for s := bufio.NewScanner(stderr); s.Scan(); { // Ends once the child is gone too, as it has the same stderr.
	}
	cmd.Wait()
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("TestParentDeath: worker took %v to exit with a stale socket present", elapsed)
	}
	eventually(t, "process to be gone", func() bool { return !alive(p) })
	if _, err := os.Stat(string(dir)); !os.IsNotExist(err) {
		t.Errorf("TestParentDeath: socket directory: got err == %v, want it to not exist", err)
	}
}

func TestEmptySocketDirIgnoresWorkingDirectory(t *testing.T) {
	// The working directory is process-wide.
	dir := filepath.Join(t.TempDir(), strings.Repeat("x", 120))
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	if opts, err := WithSocketDir("")(options{SocketDir: "/tmp"}); err != nil || opts.SocketDir != "" {
		t.Fatalf("WithSocketDir(\"\") = (%q, %v), want the default", opts.SocketDir, err)
	}
}

func TestNew(t *testing.T) {
	t.Parallel()

	longDir := t.TempDir() + "/" + strings.Repeat("a", 100)
	if err := os.Mkdir(longDir, 0700); err != nil {
		t.Fatalf("TestNew: got err == %s, want err == nil", err)
	}
	notDir := t.TempDir() + "/file"
	if err := os.WriteFile(notDir, nil, 0600); err != nil {
		t.Fatalf("TestNew: got err == %s, want err == nil", err)
	}
	// A codec whose type is made at runtime works here, but its type is not in other processes.
	made, ok := reflect.Zero(reflect.StructOf([]reflect.StructField{{Name: "Gob", Type: reflect.TypeFor[codec.Gob](), Anonymous: true}})).Interface().(codec.Codec)
	if !ok {
		t.Fatalf("TestNew: a struct made with reflect that embeds codec.Gob is not a codec.Codec")
	}

	tests := []struct {
		name    string
		options []Option
		wantErr bool
	}{
		{name: "Success: defaults"},
		{name: "Success: all options for isolated processes", options: []Option{WithPrewarm(1), WithCancelGrace(time.Second), WithStartTimeout(time.Minute), WithSocketDir("/tmp")}},
		{name: "Success: all options for shared processes", options: []Option{WithShared(1), WithMaxConcurrent(1)}},
		{name: "Success: WithCodec with a codec whose zero value works", options: []Option{WithCodec(jsonCodec{})}},
		{name: "Error: WithShared is 0", options: []Option{WithShared(0)}, wantErr: true},
		{name: "Error: WithPrewarm is negative", options: []Option{WithPrewarm(-1)}, wantErr: true},
		{name: "Error: WithMaxConcurrent is negative", options: []Option{WithShared(1), WithMaxConcurrent(-1)}, wantErr: true},
		{name: "Error: WithMaxConcurrent without WithShared", options: []Option{WithMaxConcurrent(1)}, wantErr: true},
		{name: "Error: WithPrewarm with WithShared", options: []Option{WithShared(1), WithPrewarm(1)}, wantErr: true},
		{name: "Error: WithCancelGrace is 0", options: []Option{WithCancelGrace(0)}, wantErr: true},
		{name: "Error: WithStartTimeout is 0", options: []Option{WithStartTimeout(0)}, wantErr: true},
		// Sums of them, such as the grace plus the start timeout, would overflow.
		{name: "Error: WithCancelGrace is over a year", options: []Option{WithCancelGrace(math.MaxInt64)}, wantErr: true},
		{name: "Error: WithStartTimeout is over a year", options: []Option{WithStartTimeout(math.MaxInt64)}, wantErr: true},
		{name: "Error: WithSocketDir does not exist", options: []Option{WithSocketDir("/does/not/exist")}, wantErr: true},
		{name: "Error: WithSocketDir is too long", options: []Option{WithSocketDir(longDir)}, wantErr: true},
		{name: "Error: WithSocketDir is not a directory", options: []Option{WithSocketDir(notDir)}, wantErr: true},
		{name: "Error: WithCodec is nil", options: []Option{WithCodec(nil)}, wantErr: true},
		{name: "Error: WithCodec is not the zero value of its type", options: []Option{WithCodec(tagCodec{Tag: "x"})}, wantErr: true},
		{name: "Error: WithCodec is a pointer, whose zero value is nil", options: []Option{WithCodec(&jsonCodec{})}, wantErr: true},
		{name: "Error: WithCodec is of a type made with reflect", options: []Option{WithCodec(made)}, wantErr: true},
	}

	for _, test := range tests {
		r, err := New(context.Attach(t.Context()), test.options...)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestNew(%s): got err == nil, want err != nil", test.name)
			r.Close(t.Context())
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestNew(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			// None of these can work on another try, and New() promises that callers can tell with ErrPermanent, which
			// retry loops such as base/retry/exponential stop on.
			if !errors.Is(err, errors.ErrPermanent) {
				t.Errorf("TestNew(%s): got err == %s, want it to be permanent", test.name, err)
			}
			continue
		}
		if err := r.Close(t.Context()); err != nil {
			t.Errorf("TestNew(%s): Close(): got err == %s, want err == nil", test.name, err)
		}
	}
}

func BenchmarkGo(b *testing.B) {
	for name, options := range map[string][]Option{"isolated": nil, "prewarmed": {WithPrewarm(4)}, "shared": {WithShared(1)}} {
		b.Run(
			name,
			func(b *testing.B) {
				ctx := context.Background()
				r, err := New(ctx, options...)
				if err != nil {
					b.Fatal(err)
				}
				defer r.Close(ctx)
				ctx = Attach(ctx, r)
				<-Go(ctx, doubleFn, 1) // Wait for a process to be ready.
				for b.Loop() {
					if r := <-Go(ctx, doubleFn, 1); r.Err != nil {
						b.Fatal(r.Err)
					}
				}
			},
		)
	}
}
