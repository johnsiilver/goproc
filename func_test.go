package goproc

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/generics/promises"
	"github.com/gostdlib/base/values/sizes"
	"github.com/johnsiilver/goproc/errors"
	"github.com/kylelemons/godebug/pretty"
)

type method struct{}

func (method) Fn(ctx context.Context, i int) (int, error) { return i, nil }

func (method) Proc(ctx context.Context, _ struct{}, mailbox <-chan int) error { return nil }

func chanFn(ctx context.Context, c chan int) (int, error) { return 0, nil }

func nilPointerFn(ctx context.Context, in *int) (*int, error) { return in, nil }

// badGob panics when it is decoded, and when it is encoded with Bad set.
type badGob struct {
	Bad bool
}

func (b badGob) GobEncode() ([]byte, error) {
	if b.Bad {
		panic("badGob: GobEncode")
	}
	return []byte{1}, nil
}

func (*badGob) GobDecode([]byte) error { panic("badGob: GobDecode") }

func badInFn(ctx context.Context, _ badGob) (int, error) { return 0, nil }

func badOutFn(ctx context.Context, bad bool) (badGob, error) { return badGob{Bad: bad}, nil }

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

func TestGoPayloadRoundTrip(t *testing.T) {
	t.Parallel()

	for _, mode := range []struct {
		name string
		opts []Option
	}{
		{name: "dedicated"},
		{name: "shared", opts: []Option{WithShared(1)}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			ctx, _ := newRuntime(t, mode.opts...)
			for _, test := range []struct {
				name string
				size int
			}{
				{name: "below vectored threshold", size: 15 * sizes.KiB},
				{name: "above vectored threshold", size: 16 * sizes.KiB}, // Gob adds framing bytes.
				{name: "large", size: 256 * sizes.KiB},
			} {
				t.Run(test.name, func(t *testing.T) {
					in := payload(test.size)
					r := <-Go(ctx, echoFn, in)
					if r.Err != nil {
						t.Fatal(r.Err)
					}

					if !bytes.Equal(r.V, in) {
						t.Errorf("Go() returned different bytes (got %d bytes, want %d)", len(r.V), len(in))
					}
				})
			}
		})
	}
}

// TestGoCodecPanic tests that a codec that panics fails the call with TypeCodec, in either process, and that the shared
// worker keeps running.
func TestGoCodecPanic(t *testing.T) {
	t.Parallel()

	ctx, _ := newRuntime(t, WithShared(1))
	before := <-Go(ctx, pidFn, struct{}{})
	if before.Err != nil {
		t.Fatal(before.Err)
	}
	tests := []struct {
		name string
		call func(ctx context.Context) (any, error)
	}{
		{name: "encode the input", call: goOut(badInFn, badGob{Bad: true})},
		{name: "decode the input", call: goOut(badInFn, badGob{})},
		{name: "encode the output", call: goOut(badOutFn, true)},
		{name: "decode the output", call: goOut(badOutFn, false)},
	}
	for _, test := range tests {
		if _, err := test.call(ctx); !errors.IsType(err, errors.TypeCodec) {
			t.Errorf("TestGoCodecPanic(%s): got err == %v, want TypeCodec", test.name, err)
		}
	}
	after := <-Go(ctx, pidFn, struct{}{})
	if after.Err != nil || after.V != before.V {
		t.Errorf("TestGoCodecPanic: shared worker: got (%d, %v), want (%d, nil)", after.V, after.Err, before.V)
	}
}

func TestGoRoundTripsNilPointer(t *testing.T) {
	ctx, _ := newRuntime(t, WithShared(1))
	r := <-Go(ctx, nilPointerFn, (*int)(nil))
	if r.Err != nil {
		t.Fatal(r.Err)
	}
	if r.V != nil {
		t.Fatalf("nil pointer round trip = %v, want nil", r.V)
	}
}

func TestStreamRejectsNilInput(t *testing.T) {
	ctx, _ := newRuntime(t)

	var responses []promises.Response[int]
	for r := range Stream(ctx, doubleFn, nil) {
		responses = append(responses, r)
	}
	if len(responses) != 1 || !errors.IsType(responses[0].Err, errors.TypeBadArgs) {
		t.Fatalf("Stream(nil input) = %+v, want one TypeBadArgs response", responses)
	}
}
