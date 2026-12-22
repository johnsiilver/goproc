package goproc

import (
	"reflect"
	"testing"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/generics/promises"
	"github.com/kylelemons/godebug/pretty"
)

type method struct{}

func (method) Fn(ctx context.Context, i int) (int, error) { return i, nil }

func (method) Proc(ctx context.Context, _ struct{}, mailbox <-chan int) error { return nil }

func chanFn(ctx context.Context, c chan int) (int, error) { return 0, nil }

func funcOutFn(ctx context.Context, i int) (struct{ F func() }, error) {
	return struct{ F func() }{}, nil
}

func chanMsgFn(ctx context.Context, _ struct{}, mailbox <-chan chan int) error { return nil }

// goZeroOf makes a function value from within a generic function, which the compiler makes a closure.
func goZeroOf[T any](ctx context.Context) <-chan promises.Response[string] {
	return Go(ctx, zeroOfFn[T], 0)
}

// goOut returns the output of a call of fn with Go().
func goOut[I, O any](fn func(context.Context, I) (O, error), in I) func(ctx context.Context) (any, error) {
	return func(ctx context.Context) (any, error) {
		r := <-Go(ctx, fn, in)
		return r.V, r.Err
	}
}

// streamOut returns the outputs of a call of fn with Stream() on one value, or its first error.
func streamOut[I, O any](fn func(context.Context, I) (O, error), in I) func(ctx context.Context) (any, error) {
	return func(ctx context.Context) (any, error) {
		ch := make(chan I, 1)
		ch <- in
		close(ch)
		var out []O
		for r := range Stream(ctx, fn, ch) {
			if r.Err != nil {
				return nil, r.Err
			}
			out = append(out, r.V)
		}
		return out, nil
	}
}

// spawnOut reports if a call of fn with Spawn() returned a Pid of a process. The process is stopped right away.
func spawnOut[I, M any](fn ProcFunc[I, M], arg I) func(ctx context.Context) (any, error) {
	return func(ctx context.Context) (any, error) {
		pid, err := Spawn(ctx, fn, arg)
		if err != nil {
			return nil, err
		}
		return pid.ID != 0, pid.Stop(ctx)
	}
}

// TestFuncs tests which functions can run in another process. A function that can't is an error at the call.
func TestFuncs(t *testing.T) {
	t.Parallel()

	captured := 1
	made := reflect.MakeFunc(reflect.TypeFor[func(context.Context, int) (int, error)](), func(args []reflect.Value) []reflect.Value {
		return []reflect.Value{reflect.ValueOf(1), reflect.Zero(reflect.TypeFor[error]())}
	}).Interface().(func(context.Context, int) (int, error))
	tests := []struct {
		name    string
		call    func(ctx context.Context) (any, error)
		want    any
		wantErr bool
	}{
		{name: "Success: Go with a top level function", call: goOut(doubleFn, 1), want: 2},
		{name: "Success: Go with the same function again", call: goOut(doubleFn, 2), want: 4},
		{name: "Success: Stream with a top level function", call: streamOut(doubleFn, 1), want: []int{2}},
		{name: "Success: Spawn with a top level function", call: spawnOut(otherFn, struct{}{}), want: true},
		{name: "Error: Go with a nil function", call: goOut[int, int](nil, 0), wantErr: true},
		{name: "Error: Go with a function literal", call: goOut(func(context.Context, int) (int, error) { return captured, nil }, 0), wantErr: true},
		{name: "Error: Go with a method value", call: goOut(method{}.Fn, 0), wantErr: true},
		{name: "Error: Go with a function made with reflect.MakeFunc", call: goOut(made, 0), wantErr: true},
		{name: "Error: Go with an input that is a channel", call: goOut(chanFn, nil), wantErr: true},
		{name: "Error: Go with an output that contains a function", call: goOut(funcOutFn, 0), wantErr: true},
		{name: "Error: Go with a generic function made inside a generic function", call: func(ctx context.Context) (any, error) { r := <-goZeroOf[order](ctx); return r.V, r.Err }, wantErr: true},
		{name: "Error: Stream with a nil function", call: streamOut[int, int](nil, 0), wantErr: true},
		{name: "Error: Stream with a function literal", call: streamOut(func(context.Context, int) (int, error) { return captured, nil }, 0), wantErr: true},
		{name: "Error: Spawn with a nil function", call: spawnOut[struct{}, int](nil, struct{}{}), wantErr: true},
		{name: "Error: Spawn with a method value", call: spawnOut(method{}.Proc, struct{}{}), wantErr: true},
		{name: "Error: Spawn with messages that contain a channel", call: spawnOut(chanMsgFn, struct{}{}), wantErr: true},
	}

	isolated, _ := newRuntime(t)
	shared, _ := newRuntime(t, WithShared(1))
	for _, test := range tests {
		for mode, ctx := range map[string]context.Context{"isolated": isolated, "shared": shared} {
			got, err := test.call(ctx)
			switch {
			case err == nil && test.wantErr:
				t.Errorf("TestFuncs(%s)(%s): got err == nil, want err != nil", test.name, mode)
				continue
			case err != nil && !test.wantErr:
				t.Errorf("TestFuncs(%s)(%s): got err == %s, want err == nil", test.name, mode, err)
				continue
			case err != nil:
				continue
			}
			if diff := pretty.Compare(test.want, got); diff != "" {
				t.Errorf("TestFuncs(%s)(%s): -want/+got:\n%s", test.name, mode, diff)
			}
		}
	}
}
