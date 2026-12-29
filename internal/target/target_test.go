package target

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/goproc/codec"
)

type order struct {
	Item  string
	Count int
}

func double(ctx context.Context, i int) (int, error) { return 2 * i, nil }

func buy(ctx context.Context, o order) (order, error) { return o, nil }

// zeroOf tells which type it was instantiated with.
func zeroOf[T any](ctx context.Context, _ int) (string, error) {
	var zero T
	return fmt.Sprintf("%T", zero), nil
}

// inside makes a function value from within a generic function, which the compiler makes a closure.
func inside[T any]() func(context.Context, int) (string, error) {
	return zeroOf[T]
}

type adder int

func (a adder) Plus(ctx context.Context, i int) (int, error) { return int(a) + i, nil }

// func1 has the name that the compiler gives function literals.
func (a *adder) func1(ctx context.Context, i int) (int, error) { return int(*a) + i, nil }

// pkg is the symbol prefix of this package.
const pkg = "github.com/johnsiilver/goproc/internal/target."

func TestNew(t *testing.T) {
	t.Parallel()

	captured := 1
	made := reflect.MakeFunc(reflect.TypeFor[func(context.Context, int) (int, error)](), func(args []reflect.Value) []reflect.Value {
		return []reflect.Value{reflect.ValueOf(1), reflect.Zero(reflect.TypeFor[error]())}
	}).Interface()
	tests := []struct {
		name     string
		fn       any
		types    []reflect.Type
		wantName string
		wantErr  bool
	}{
		{name: "Success: top level function", fn: double, types: []reflect.Type{reflect.TypeFor[int]()}, wantName: pkg + "double"},
		{name: "Success: generic function", fn: zeroOf[order], wantName: pkg + "zeroOf[...]"},
		{name: "Success: method expression", fn: adder.Plus, wantName: pkg + "adder.Plus"},
		{name: "Success: method expression of a pointer method named like a function literal", fn: (*adder).func1, wantName: pkg + "(*adder).func1"},
		{name: "Error: nil function", fn: (func(context.Context, int) (int, error))(nil), wantErr: true},
		{name: "Error: not a function", fn: 1, wantErr: true},
		{name: "Error: function literal", fn: func(context.Context, int) (int, error) { return captured, nil }, wantErr: true},
		{name: "Error: method value", fn: adder(1).Plus, wantErr: true},
		{name: "Error: function made with reflect.MakeFunc", fn: made, wantErr: true},
		{name: "Error: method value made with reflect", fn: reflect.ValueOf(adder(1)).Method(0).Interface(), wantErr: true},
		{name: "Error: type that cannot be sent", fn: double, types: []reflect.Type{reflect.TypeFor[chan int]()}, wantErr: true},
		{name: "Error: top-level interface type", fn: double, types: []reflect.Type{reflect.TypeFor[any]()}, wantErr: true},
		{name: "Error: generic function made inside a generic function", fn: inside[order](), wantErr: true},
	}

	for _, test := range tests {
		got, err := New(test.fn, test.types...)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestNew(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestNew(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			continue
		}
		if got.Name != test.wantName || got.Type.Name != reflect.TypeOf(test.fn).String() {
			t.Errorf("TestNew(%s): got name %q and type %q, want %q and %q", test.name, got.Name, got.Type.Name, test.wantName, reflect.TypeOf(test.fn))
		}
	}
}

func TestFunc(t *testing.T) {
	t.Parallel()

	base, err := New(double)
	if err != nil {
		t.Fatalf("TestFunc: got err == %s, want err == nil", err)
	}
	other, err := New(buy)
	if err != nil {
		t.Fatalf("TestFunc: got err == %s, want err == nil", err)
	}

	tests := []struct {
		name    string
		change  func(Target) Target
		wantErr bool
	}{
		{name: "Success: unchanged", change: func(t Target) Target { return t }},
		{name: "Error: no name", change: func(t Target) Target { t.Name = ""; return t }, wantErr: true},
		{name: "Error: no type name", change: func(t Target) Target { t.Type.Name = ""; return t }, wantErr: true},
		{name: "Error: other name", change: func(t Target) Target { t.Name += "1"; return t }, wantErr: true},
		{name: "Error: place of another function", change: func(t Target) Target { t.Code = other.Code; return t }, wantErr: true},
		{name: "Error: place inside the function", change: func(t Target) Target { t.Code += 4; return t }, wantErr: true},
		{name: "Error: place without a function", change: func(t Target) Target { t.Code = 1 << 60; return t }, wantErr: true},
		{name: "Error: other type", change: func(t Target) Target { t.Type.Name = other.Type.Name; return t }, wantErr: true},
		{name: "Error: place of another type", change: func(t Target) Target { t.Type.Data = other.Type.Data; return t }, wantErr: true},
		// What is at Type.Data is only read as a type description once it is known to be one.
		{name: "Error: place without a type", change: func(t Target) Target { t.Type.Data = 1 << 40; return t }, wantErr: true},
		{name: "Error: place inside a type", change: func(t Target) Target { t.Type.Data += 8; return t }, wantErr: true},
	}

	for _, test := range tests {
		fn, err := test.change(base).Func()
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestFunc(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestFunc(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			continue
		}
		got, err := fn.Interface().(func(context.Context, int) (int, error))(t.Context(), 21)
		if got != 42 || err != nil {
			t.Errorf("TestFunc(%s): got %d and err == %v, want 42 and err == nil", test.name, got, err)
		}
	}
}

// TestFuncGeneric tests that instantiations of a generic function are told apart without a name.
func TestFuncGeneric(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		fn   func(context.Context, int) (string, error)
		want string
	}{
		{name: "Success: one type argument", fn: zeroOf[order], want: "target.order"},
		{name: "Success: another type argument", fn: zeroOf[int], want: "int"},
	}

	for _, test := range tests {
		tg, err := New(test.fn)
		if err != nil {
			t.Errorf("TestFuncGeneric(%s): New(): got err == %s, want err == nil", test.name, err)
			continue
		}
		fn, err := tg.Func()
		if err != nil {
			t.Errorf("TestFuncGeneric(%s): Func(): got err == %s, want err == nil", test.name, err)
			continue
		}
		got, err := fn.Interface().(func(context.Context, int) (string, error))(t.Context(), 0)
		if got != test.want || err != nil {
			t.Errorf("TestFuncGeneric(%s): got (%q, %v), want (%q, nil)", test.name, got, err, test.want)
		}
	}
}

func TestZero(t *testing.T) {
	t.Parallel()

	gob := TypeOf(codec.Gob{})
	other := TypeOf(order{})

	tests := []struct {
		name    string
		typ     Type
		wantErr bool
	}{
		{name: "Success: a codec", typ: gob},
		{name: "Error: no name", typ: Type{Data: gob.Data}, wantErr: true},
		{name: "Error: other name", typ: Type{Name: other.Name, Data: gob.Data}, wantErr: true},
		{name: "Error: place of another type", typ: Type{Name: gob.Name, Data: other.Data}, wantErr: true},
		{name: "Error: type that is not a codec", typ: other, wantErr: true},
	}

	for _, test := range tests {
		got, err := Zero[codec.Codec](test.typ)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestZero(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestZero(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			continue
		}
		if _, ok := got.(codec.Gob); !ok {
			t.Errorf("TestZero(%s): got %T, want codec.Gob", test.name, got)
		}
	}
}

// TestTypeFor tests that TypeFor() finds the same place as TypeOf(), and that for an interface it is the interface type.
func TestTypeFor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		got  Type
		want Type
		typ  reflect.Type
	}{
		{name: "Success: struct type", got: TypeFor[order](), want: TypeOf(order{}), typ: reflect.TypeFor[order]()},
		{name: "Success: basic type", got: TypeFor[int](), want: TypeOf(0), typ: reflect.TypeFor[int]()},
		{name: "Success: type from a reflect.Type", got: TypeFrom(reflect.TypeOf(codec.Gob{})), want: TypeOf(codec.Gob{}), typ: reflect.TypeFor[codec.Gob]()},
		{name: "Success: interface type", got: TypeFor[codec.Codec](), want: TypeFrom(reflect.TypeFor[codec.Codec]()), typ: reflect.TypeFor[codec.Codec]()},
	}

	for _, test := range tests {
		if diff := pretty.Compare(test.want, test.got); diff != "" {
			t.Errorf("TestTypeFor(%s): -want/+got:\n%s", test.name, diff)
			continue
		}
		typ, err := test.got.Resolve()
		if err != nil {
			t.Errorf("TestTypeFor(%s): Resolve(): got err == %s, want err == nil", test.name, err)
			continue
		}
		if typ != test.typ {
			t.Errorf("TestTypeFor(%s): Resolve(): got %s, want %s", test.name, typ, test.typ)
		}
	}

	if TypeFor[codec.Codec]() == TypeOf(codec.Codec(codec.Gob{})) {
		t.Errorf("TestTypeFor(Success: interface type): got the type of what the interface holds, want the interface type")
	}
}

func TestSelfTest(t *testing.T) {
	t.Parallel()

	if err := SelfTest(); err != nil {
		t.Fatalf("TestSelfTest: got err == %s, want err == nil", err)
	}

	good, err := New(probe)
	if err != nil {
		t.Fatalf("TestSelfTest: got err == %s, want err == nil", err)
	}
	wrong, err := New(double) // Has the same type, but another result.
	if err != nil {
		t.Fatalf("TestSelfTest: got err == %s, want err == nil", err)
	}

	tests := []struct {
		name    string
		target  Target
		wantErr bool
	}{
		{name: "Success: the probe", target: good},
		{name: "Error: the probe is not where it should be", target: Target{Name: good.Name, Code: good.Code + 4, Type: good.Type}, wantErr: true},
		{name: "Error: a function that gives another result", target: wrong, wantErr: true},
	}

	for _, test := range tests {
		err := selfTest(test.target)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestSelfTest(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestSelfTest(%s): got err == %s, want err == nil", test.name, err)
		}
	}
}

func TestExecutable(t *testing.T) {
	t.Parallel()

	got, err := Executable()
	if err != nil {
		t.Fatalf("TestExecutable: got err == %s, want err == nil", err)
	}
	if got.Path == "" || got.ID == "" {
		t.Errorf("TestExecutable: got %+v, want a path and an ID", got)
	}
}

func TestIsClosure(t *testing.T) {
	t.Parallel()

	// The symbols are what go1.27 emits, checked with runtime.FuncForPC().
	tests := []struct {
		name   string
		symbol string
		want   bool
	}{
		{name: "Success: top level function", symbol: "main.resize"},
		{name: "Success: top level function named like a function literal", symbol: "main.func1"},
		{name: "Success: top level function whose name starts with func", symbol: "github.com/a/b.funcs"},
		{name: "Success: package path with an escaped dot", symbol: "gopkg.in/yaml%2ev3.Fn"},
		{name: "Success: method expression", symbol: "a/b.(*T).Method"},
		{name: "Success: generic function", symbol: "a/b.Generic[...]"},
		{name: "Success: method expression of a pointer method named like a function literal", symbol: "a/b.(*T).func1"},
		{name: "Success: method expression of a pointer method of a generic type named like a function literal", symbol: "a/b.(*G[...]).func2"},
		{name: "Error: method value", symbol: "a/b.(*T).Method-fm", want: true},
		{name: "Error: method value of a method named like a function literal", symbol: "a/b.(*T).func1-fm", want: true},
		{name: "Error: function literal", symbol: "a/b.Outer.func1", want: true},
		{name: "Error: function literal in a function literal", symbol: "a/b.Outer.func12.3", want: true},
		{name: "Error: function literal in init", symbol: "a/b.init.func1", want: true},
		{name: "Error: function literal in a package level variable", symbol: "a/b.glob..func1", want: true},
		{name: "Error: function literal in a generic function", symbol: "a/b.Gen[...].func1", want: true},
		{name: "Error: function literal in a method", symbol: "a/b.(*T).Method.func1", want: true},
		{name: "Error: function literal in a pointer method named like a function literal", symbol: "a/b.(*T).func1.func2", want: true},
		{name: "Error: value method named like a function literal, which looks the same as a function literal", symbol: "a/b.T.func1", want: true},
	}

	for _, test := range tests {
		if got := isClosure(test.symbol); got != test.want {
			t.Errorf("TestIsClosure(%s): isClosure(%q): got %v, want %v", test.name, test.symbol, got, test.want)
		}
	}
}

type tree struct {
	Left, Right *tree
	hidden      chan int
}

type badTree struct {
	Children map[string][]badTree
	C        chan int
}

func TestCheckType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		typ     reflect.Type
		wantErr bool
	}{
		{name: "Success: basic type", typ: reflect.TypeFor[int]()},
		{name: "Success: type that marshals itself", typ: reflect.TypeFor[time.Time]()},
		{name: "Success: interface", typ: reflect.TypeFor[any]()},
		{name: "Success: recursive type with an unexported channel", typ: reflect.TypeFor[tree]()},
		{name: "Error: channel", typ: reflect.TypeFor[chan int](), wantErr: true},
		{name: "Error: function", typ: reflect.TypeFor[func()](), wantErr: true},
		{name: "Error: map key", typ: reflect.TypeFor[map[chan int]int](), wantErr: true},
		{name: "Error: slice of channels", typ: reflect.TypeFor[[]chan int](), wantErr: true},
		{name: "Error: recursive type with a channel", typ: reflect.TypeFor[badTree](), wantErr: true},
	}

	for _, test := range tests {
		err := CheckType(test.typ)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestCheckType(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestCheckType(%s): got err == %s, want err == nil", test.name, err)
		}
	}
}
