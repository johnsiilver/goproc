// Package target says where a function or a type is in the executable, in a way that another process of the same
// executable can turn back into the function or type.
//
// A child process runs the same executable, so a function is in the same place in both. The executable is loaded at a
// different address in each process, so places are relative to something that every process can find, see anchor().
//
// This depends on how the Go compiler represents functions and interfaces, which the language does not promise to keep.
// reflect depends on the same. A wrong place for a function is caught by checking the name of the function that is
// there, which the runtime looks up without touching the code. The place of the type of a function must be one that the
// executable lists as that of a type (see typelinks()), so that one sent by another process cannot crash this one. A
// wrong place for any other type is not caught that way: what is there is read as a type description to learn its
// name, so a place that holds no type description can crash the process, and only a wrong type that happens to be there
// is reported as an error. Nothing in the executable ties a function to its type, so a process that sends a Target can
// pair a function with the type of another one: the receiving process must trust it. Before using any of this, a process
// must know that the other one runs the same executable, see Executable(), and a type must be one that is in the
// executable, not one made at runtime with reflect.
package target

import (
	"encoding"
	"encoding/gob"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"unsafe"

	"github.com/gostdlib/base/context"
)

// Target says where a function is.
type Target struct {
	// Name is the name of the function.
	Name string
	// Code is where the code of the function is.
	Code int64
	// Type is the type of the function.
	Type Type
}

// Type says where the description of a type is.
type Type struct {
	// Name is what the type is called.
	Name string
	// Data is where the description of the type is.
	Data int64
}

func (t Target) validate() error {
	switch {
	case t.Name == "":
		return fmt.Errorf("target.Target.Name cannot be empty")
	case t.Type.Name == "":
		return fmt.Errorf("target.Target.Type.Name cannot be empty")
	}
	return nil
}

// eface is how the runtime represents an any. A function is stored in it as is, without another pointer in between.
type eface struct {
	typ  unsafe.Pointer
	data unsafe.Pointer
}

// iface is how the runtime represents an interface that has methods, such as reflect.Type. The data of a reflect.Type
// is the description of the type.
type iface struct {
	tab  unsafe.Pointer
	data unsafe.Pointer
}

// closure is what a function value points to. After this come the captured variables, which our functions don't have.
type closure struct {
	code uintptr
}

// anchor returns the address of some code and of the description of some type.
func anchor() (code uintptr, typeData unsafe.Pointer) {
	return reflect.ValueOf(anchor).Pointer(), typeOf(0)
}

// typeOf returns the address of the description of the type of v.
func typeOf(v any) unsafe.Pointer {
	return (*eface)(unsafe.Pointer(&v)).typ
}

// New returns where fn is, after checking that it can be used in another process. fn must be a top level function, and
// values of the given types must be able to cross a process boundary.
func New(fn any, types ...reflect.Type) (Target, error) {
	name, err := FuncName(fn)
	if err != nil {
		return Target{}, err
	}
	for _, t := range types {
		if t.Kind() == reflect.Interface {
			return Target{}, fmt.Errorf("function %s: top-level interface type %s is not supported by the configured codec", name, t)
		}
		if err := CheckType(t); err != nil {
			return Target{}, fmt.Errorf("function %s: %w", name, err)
		}
	}

	code, _ := anchor()
	return Target{Name: name, Code: int64(reflect.ValueOf(fn).Pointer()) - int64(code), Type: TypeOf(fn)}, nil
}

// Func returns the function that is at t in this process.
func (t Target) Func() (reflect.Value, error) {
	if err := t.validate(); err != nil {
		return reflect.Value{}, err
	}

	base, _ := anchor()
	code := uintptr(int64(base) + t.Code)
	if f := runtime.FuncForPC(code); f == nil || f.Entry() != code || f.Name() != t.Name {
		return reflect.Value{}, fmt.Errorf("function %s is not where it should be", t.Name)
	}
	if !isLinkedType(t.Type.data()) {
		return reflect.Value{}, fmt.Errorf("function %s: there is no function type at the place of %s", t.Name, t.Type.Name)
	}
	typ, err := t.Type.Resolve()
	if err != nil {
		return reflect.Value{}, fmt.Errorf("function %s: %w", t.Name, err)
	}
	if typ.Kind() != reflect.Func {
		return reflect.Value{}, fmt.Errorf("function %s has type %s, which is not a function type", t.Name, typ)
	}
	e := eface{typ: t.Type.data(), data: unsafe.Pointer(&closure{code: code})}
	return reflect.ValueOf(*(*any)(unsafe.Pointer(&e))), nil
}

// typelinks returns where the descriptions of the types that reflect may need to find are: every type without a name
// that is not an interface, such as every function type, in the executable. offsets[i] are relative to sections[i].
//
//go:linkname typelinks reflect.typelinks
func typelinks() (sections []unsafe.Pointer, offsets [][]int32)

// linkedTypes holds the place of each type that typelinks() lists.
var linkedTypes = sync.OnceValue(func() map[unsafe.Pointer]struct{} {
	sections, offsets := typelinks()
	m := map[unsafe.Pointer]struct{}{}
	for i, section := range sections {
		for _, off := range offsets[i] {
			m[unsafe.Add(section, off)] = struct{}{}
		}
	}
	return m
})

// isLinkedType reports if p is the place of a type that typelinks() lists. Only then can what is there be read as a
// type description: anything else could crash the process. A function type is always listed.
func isLinkedType(p unsafe.Pointer) bool {
	_, ok := linkedTypes()[p]
	return ok
}

// TypeOf returns where the description of the type of v is. For an interface that is the type of what it holds.
func TypeOf(v any) Type {
	_, base := anchor()
	return Type{Name: reflect.TypeOf(v).String(), Data: int64(uintptr(typeOf(v))) - int64(uintptr(base))}
}

// TypeFor returns where the description of T is. Unlike TypeOf(), for an interface type that is the interface type,
// not the type of what it holds.
func TypeFor[T any]() Type {
	return TypeFrom(reflect.TypeFor[T]())
}

// TypeFrom returns where the description of t is. t must be in the executable, not made at runtime with reflect.
func TypeFrom(t reflect.Type) Type {
	_, base := anchor()
	data := (*iface)(unsafe.Pointer(&t)).data
	return Type{Name: t.String(), Data: int64(uintptr(data)) - int64(uintptr(base))}
}

// String implements fmt.Stringer. It is the name, which does not tell all types apart.
func (t Type) String() string {
	return t.Name
}

// Mismatch says that values are of type have, not of type want, also when the two types have the same name.
func Mismatch(have, want Type) string {
	if have.Name == want.Name {
		return fmt.Sprintf("are of a type named %s, not of another type with that name", have.Name)
	}
	return fmt.Sprintf("are of type %s, not %s", have.Name, want.Name)
}

// data returns the address of the description of the type.
func (t Type) data() unsafe.Pointer {
	_, base := anchor()
	return unsafe.Add(base, t.Data)
}

// Resolve returns the type that is at t in this process.
func (t Type) Resolve() (reflect.Type, error) {
	if t.Name == "" {
		return nil, fmt.Errorf("target.Type.Name cannot be empty")
	}
	// reflect.TypeOf() only looks at the type of an interface, so it does not matter that there is no value.
	e := eface{typ: t.data()}
	typ := reflect.TypeOf(*(*any)(unsafe.Pointer(&e)))
	if got := typ.String(); got != t.Name {
		return nil, fmt.Errorf("the type at the place of %s is %s", t.Name, got)
	}
	return typ, nil
}

// Zero returns the zero value of the type at t, which must be a T.
func Zero[T any](t Type) (T, error) {
	var zero T
	typ, err := t.Resolve()
	if err != nil {
		return zero, err
	}
	v, ok := reflect.Zero(typ).Interface().(T)
	if !ok {
		return zero, fmt.Errorf("type %s is not a %s", typ, reflect.TypeFor[T]())
	}
	return v, nil
}

// FuncName returns the name of a top level function or a method expression. Closures and method values are an error,
// because the state they capture does not exist in another process.
func FuncName(fn any) (string, error) {
	v := reflect.ValueOf(fn)
	if v.Kind() != reflect.Func || v.IsNil() {
		return "", fmt.Errorf("must be a non-nil function, got %T", fn)
	}
	rf := runtime.FuncForPC(v.Pointer())
	if rf == nil {
		return "", fmt.Errorf("the function has no symbol information")
	}
	name := rf.Name()
	if isClosure(name) {
		return "", fmt.Errorf("%s is a function literal or method value; only top level functions can run in another process", name)
	}
	if stubs[name] {
		return "", fmt.Errorf("%s is a function made with reflect; only top level functions can run in another process", name)
	}
	return name, nil
}

// stubs are the symbols of the code that functions made with reflect run, by reflect.MakeFunc() or as a method value of
// a reflect.Value. That code is shared by all such functions and needs state that does not exist in another process.
var stubs = map[string]bool{
	"reflect.makeFuncStub":    true,
	"reflect.methodValueCall": true,
}

// isClosure reports if a symbol name is one the compiler generates for a function literal, such as "pkg.Outer.func1",
// or for a method value, such as "pkg.(*T).Method-fm".
//
// A method expression of a method that is itself called like a function literal is told apart only for a pointer
// receiver: "pkg.(*T).func1" is a method, as a function literal in a method of *T is "pkg.(*T).Method.func1". For a
// value receiver the compiler emits "pkg.T.func1", which is also what a function literal in a top level function T
// is called. The type of the function does not settle it either, as a type declared inside a function can have the name
// of that function. So that case is reported as a closure, and such a method cannot be used.
func isClosure(symbol string) bool {
	if strings.HasSuffix(symbol, "-fm") {
		return true
	}
	// Type arguments are "[...]", whose dots are not separators.
	parts := strings.Split(strings.ReplaceAll(symbol[strings.LastIndex(symbol, "/")+1:], "[...]", ""), ".")
	// The first two parts are the package and the top level function or receiver, which is allowed to be called func1.
	for i := 2; i < len(parts); i++ {
		digits, ok := strings.CutPrefix(parts[i], "func")
		if !ok || digits == "" || strings.Trim(digits, "0123456789") != "" {
			continue
		}
		if i == 2 && len(parts) == 3 && strings.HasPrefix(parts[1], "(*") {
			continue // A method of a pointer receiver, see above.
		}
		return true
	}
	return false
}

var marshalers = []reflect.Type{
	reflect.TypeFor[gob.GobEncoder](),
	reflect.TypeFor[encoding.BinaryMarshaler](),
	reflect.TypeFor[encoding.TextMarshaler](),
}

// CheckType returns an error if values of type t can never cross a process boundary, because t is or contains a
// channel, function or unsafe.Pointer. Unexported fields and types that marshal themselves are not looked into.
// Interface types are accepted here because they can be nested in concrete values; top-level interfaces are rejected
// by New because a Codec.Append call cannot preserve their static type.
func CheckType(t reflect.Type) error {
	return checkType(t, map[reflect.Type]bool{})
}

func checkType(t reflect.Type, seen map[reflect.Type]bool) error {
	if seen[t] {
		return nil
	}
	seen[t] = true

	for _, m := range marshalers {
		if t.Implements(m) || reflect.PointerTo(t).Implements(m) {
			return nil
		}
	}

	switch t.Kind() {
	case reflect.Chan, reflect.Func, reflect.UnsafePointer:
		return fmt.Errorf("type %s cannot be sent to another process", t)
	case reflect.Pointer, reflect.Slice, reflect.Array:
		return checkType(t.Elem(), seen)
	case reflect.Map:
		if err := checkType(t.Key(), seen); err != nil {
			return err
		}
		return checkType(t.Elem(), seen)
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if !f.IsExported() {
				continue
			}
			if err := checkType(f.Type, seen); err != nil {
				return fmt.Errorf("field %s.%s: %w", t, f.Name, err)
			}
		}
	}
	return nil
}

// probe is what SelfTest() runs.
func probe(_ context.Context, i int) (int, error) {
	return i + 1, nil
}

// SelfTest checks that functions can be found with a Target in this process. If a Go release changes how functions or
// types are represented, this is what fails.
func SelfTest() error {
	t, err := New(probe)
	if err != nil {
		return selfTestErr(err)
	}
	return selfTest(t)
}

func selfTest(t Target) error {
	fn, err := t.Func()
	if err != nil {
		return selfTestErr(err)
	}
	p, ok := fn.Interface().(func(context.Context, int) (int, error))
	if !ok {
		return selfTestErr(fmt.Errorf("got a %s, want a %T", fn.Type(), probe))
	}
	if got, err := p(context.Background(), 2); got != 3 || err != nil {
		return selfTestErr(fmt.Errorf("got (%d, %v), want (3, nil)", got, err))
	}
	return nil
}

func selfTestErr(err error) error {
	return fmt.Errorf("goproc cannot find functions in an executable built with %s: %w", runtime.Version(), err)
}
