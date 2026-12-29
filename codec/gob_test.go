package codec

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"io"
	"os"
	"os/exec"
	"reflect"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"
	"github.com/kylelemons/godebug/pretty"
)

type small struct {
	A int
	B string
	C []int
}

type blob struct {
	Name string
	Data []byte
}

type node struct {
	V    int
	Next *node
}

type nested struct {
	S    small
	P    *small // Left nil in some values.
	M    map[string]small
	T    time.Time
	Arr  [2]uint16
	Opt  *int
	hide int //nolint:unused // gob skips it.
}

type namedInt int

type namedBytes []byte

type withChan struct {
	N  int
	Ch chan int // gob skips channel fields.
}

type noExported struct {
	a int //nolint:unused // That is the point.
}

// point marshals itself with encoding.BinaryMarshaler.
type point struct {
	x, y int8
}

func (p point) MarshalBinary() ([]byte, error) { return []byte{byte(p.x), byte(p.y)}, nil }

func (p *point) UnmarshalBinary(b []byte) error {
	if len(b) != 2 {
		return fmt.Errorf("point: want 2 bytes, got %d", len(b))
	}
	p.x, p.y = int8(b[0]), int8(b[1])
	return nil
}

type withPoint struct {
	P point
	Q *point
}

// ref marshals what it points to, so encoding its zero value panics, as it does for many types that are not meant to be
// zero. Plain gob round trips any other value.
type ref struct {
	p *int
}

func (r ref) GobEncode() ([]byte, error) { return []byte{byte(*r.p)}, nil }

func (r *ref) GobDecode(b []byte) error {
	if len(b) != 1 {
		return fmt.Errorf("ref: want 1 byte, got %d", len(b))
	}
	r.p = ptr(int(b[0]))
	return nil
}

// strict refuses to decode what its zero value encodes to, by panicking.
type strict struct {
	N uint8
}

func (s strict) MarshalBinary() ([]byte, error) {
	if s.N == 0 {
		return nil, nil
	}
	return []byte{s.N}, nil
}

func (s *strict) UnmarshalBinary(b []byte) error {
	s.N = b[0]
	return nil
}

// picky panics on its zero value only where pickyZeroPanics is set, as methods can that need state which only some
// processes set up.
type picky struct {
	N uint8
}

var pickyZeroPanics bool

func (p picky) GobEncode() ([]byte, error) {
	if pickyZeroPanics && p.N == 0 {
		panic("picky: zero value")
	}
	return []byte{p.N}, nil
}

func (p *picky) GobDecode(b []byte) error {
	if len(b) != 1 {
		return fmt.Errorf("picky: want 1 byte, got %d", len(b))
	}
	p.N = b[0]
	return nil
}

// choosy fails to encode its zero value only where choosyZeroFails is set, as methods can that need state which only
// some processes set up.
type choosy struct {
	N uint8
}

var choosyZeroFails bool

func (c choosy) MarshalBinary() ([]byte, error) {
	if choosyZeroFails && c.N == 0 {
		return nil, fmt.Errorf("choosy: zero value")
	}
	return []byte{c.N}, nil
}

func (c *choosy) UnmarshalBinary(b []byte) error {
	if len(b) != 1 {
		return fmt.Errorf("choosy: want 1 byte, got %d", len(b))
	}
	c.N = b[0]
	return nil
}

// panicky panics when a value that is not zero is encoded, and when any is decoded.
type panicky struct {
	N int
}

func (p panicky) GobEncode() ([]byte, error) {
	if p.N != 0 {
		panic("panicky: GobEncode")
	}
	return []byte{0}, nil
}

func (p *panicky) GobDecode([]byte) error { panic("panicky: GobDecode") }

type holder struct {
	V any
}

type textHolder struct {
	V any
}

func (textHolder) MarshalText() ([]byte, error) { return []byte("not used by Gob"), nil }

type registered struct {
	N int
}

func TestGobTextMarshalerWithInterface(t *testing.T) {
	in := textHolder{V: registered{N: 42}}
	enc, out, err := roundTrip(in)
	if err != nil {
		t.Fatal(err)
	}
	if flagOf(enc) != flagSelf || !reflect.DeepEqual(out, []any{in, in}) {
		t.Fatalf("Gob must carry the interface type description; flag=%d, decoded=%v", flagOf(enc), out)
	}
}

// box holds interfaces of types that are only described inside the interface values that hold them.
type box struct {
	Items []any
	M     map[string]any
}

// boxes is registered, but is not a struct, so the walk of a value does not know the types of the fields of a box in it.
type boxes []box

// holderExtra is a holder with a field that holder does not have, which gob would ignore when it decodes into a holder.
type holderExtra struct {
	V     any
	Extra []any
}

func init() {
	gob.Register(registered{})
	gob.Register(holder{})
	gob.Register(box{})
	gob.Register(boxes{})
}

func bigBytes(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i * 7)
	}
	return b
}

func ptr[T any](v T) *T { return &v }

// compare is pretty.Compare, which takes minutes to describe megabytes, for values that are mostly equal.
func compare(want, got any) string {
	if reflect.DeepEqual(want, got) {
		return ""
	}
	return pretty.Compare(want, got)
}

// flagOf returns the flag that b starts with, or 0 for no bytes.
func flagOf(b []byte) byte {
	if len(b) == 0 {
		return 0
	}
	return b[0]
}

// roundTrip encodes in twice, which the second time uses a pooled Encoder, and decodes both into new values of its type.
func roundTrip(in any) (enc []byte, out []any, err error) {
	for i := 0; i < 2; i++ {
		b, err := (Gob{}).Append(make([]byte, 0, 64), in)
		if err != nil {
			return nil, nil, err
		}
		enc = b
		v := reflect.New(reflect.TypeOf(in))
		if err := (Gob{}).Unmarshal(b, v.Interface()); err != nil {
			return nil, nil, err
		}
		out = append(out, v.Elem().Interface())
	}
	return enc, out, nil
}

// plainGob round trips in with a new gob Encoder and Decoder, as the Gob codec did before it primed them.
func plainGob(in any) (any, error) {
	buf := bytes.Buffer{}
	if err := gob.NewEncoder(&buf).Encode(in); err != nil {
		return nil, err
	}
	v := reflect.New(reflect.TypeOf(in))
	if err := gob.NewDecoder(&buf).Decode(v.Interface()); err != nil {
		return nil, err
	}
	return v.Elem().Interface(), nil
}

func TestGobRoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   any
		// flag is what the encoding starts with, 0 for none.
		flag byte
		// plain is false for values that gob without priming cannot round trip.
		plain   bool
		wantErr bool
	}{
		{name: "Success: int", in: 42, flag: flagPrimed, plain: true},
		{name: "Success: negative int", in: -7, flag: flagPrimed, plain: true},
		{name: "Success: string", in: "hello", flag: flagPrimed, plain: true},
		{name: "Success: bool", in: true, flag: flagPrimed, plain: true},
		{name: "Success: float64", in: 3.25, flag: flagPrimed, plain: true},
		{name: "Success: []byte goes raw", in: []byte("raw bytes"), flag: flagRaw, plain: true},
		{name: "Success: empty []byte goes raw", in: []byte{}, flag: flagRaw, plain: true},
		{name: "Success: named []byte", in: namedBytes("named"), flag: flagPrimed, plain: true},
		{name: "Success: named int", in: namedInt(9), flag: flagPrimed, plain: true},
		{name: "Success: small struct", in: small{A: 1, B: "b", C: []int{1, 2, 3}}, flag: flagPrimed, plain: true},
		{name: "Success: zero struct", in: small{}, flag: flagPrimed, plain: true},
		{name: "Success: struct with 4 KiB of bytes", in: blob{Name: "x", Data: bigBytes(4 * sizes.KiB)}, flag: flagPrimed, plain: true},
		{name: "Success: struct larger than an Encoder is kept for", in: blob{Name: "big", Data: bigBytes(2 * sizes.MiB)}, flag: flagPrimed, plain: true},
		{name: "Success: []byte larger than an Encoder is kept for", in: bigBytes(2 * sizes.MiB), flag: flagRaw, plain: true},
		{name: "Success: pointer to struct", in: &small{A: 5}, flag: flagPrimed, plain: true},
		{name: "Success: pointer to pointer to struct", in: ptr(&small{B: "pp"}), flag: flagPrimed, plain: true},
		{name: "Success: slice of structs", in: []small{{A: 1}, {B: "2"}}, flag: flagPrimed, plain: true},
		{name: "Success: map", in: map[string]int{"a": 1, "b": 2}, flag: flagPrimed, plain: true},
		{name: "Success: array", in: [3]int{1, 2, 3}, flag: flagPrimed, plain: true},
		{name: "Success: time.Time, a GobEncoder", in: time.Date(2026, 12, 19, 1, 2, 3, 4, time.UTC), flag: flagPrimed, plain: true},
		{
			name:  "Success: nested struct with nil pointers",
			in:    nested{S: small{A: 1}, M: map[string]small{"k": {B: "v"}}, T: time.Unix(5, 0).UTC(), Arr: [2]uint16{7, 8}},
			flag:  flagPrimed,
			plain: true,
		},
		{
			name:  "Success: nested struct with pointers set",
			in:    nested{P: &small{C: []int{4}}, Opt: ptr(3)},
			flag:  flagPrimed,
			plain: true,
		},
		{name: "Success: recursive type", in: node{V: 1, Next: &node{V: 2, Next: &node{V: 3}}}, flag: flagPrimed, plain: true},
		{name: "Success: BinaryMarshaler fields", in: withPoint{P: point{x: 1, y: -2}, Q: &point{x: 3}}, flag: flagPrimed, plain: true},
		{name: "Success: channel fields are skipped", in: withChan{N: 4}, flag: flagPrimed, plain: true},
		{name: "Success: interface field takes the self-contained path", in: holder{V: registered{N: 8}}, flag: flagSelf, plain: true},
		{name: "Success: nil interface field takes the self-contained path", in: holder{}, flag: flagSelf, plain: true},
		{name: "Success: slice of interfaces takes the self-contained path", in: []any{registered{N: 1}, "s", 2}, flag: flagSelf, plain: true},
		{name: "Success: empty struct is no bytes", in: struct{}{}, flag: 0},
		{name: "Error: channel", in: make(chan int), wantErr: true},
		{name: "Error: function", in: func() {}, wantErr: true},
		{name: "Error: struct without exported fields", in: noExported{}, wantErr: true},
		{name: "Success: nil pointer", in: (*small)(nil), flag: flagNilPointer},
		{name: "Success: a type that panics on its zero value goes with descriptions", in: ref{p: ptr(7)}, flag: flagSelf, plain: true},
		{name: "Success: pointer to a type that panics on its zero value", in: &ref{p: ptr(8)}, flag: flagSelf, plain: true},
		{name: "Success: a type that cannot decode its zero value", in: strict{N: 9}, flag: flagPrimed, plain: true},
	}

	for _, test := range tests {
		enc, out, err := roundTrip(test.in)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestGobRoundTrip(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestGobRoundTrip(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			continue
		}

		if got := flagOf(enc); got != test.flag {
			t.Errorf("TestGobRoundTrip(%s): encoding starts with flag %d, want %d", test.name, got, test.flag)
		}
		for i, got := range out {
			if diff := compare(test.in, got); diff != "" {
				t.Errorf("TestGobRoundTrip(%s): round trip %d: -want/+got:\n%s", test.name, i, diff)
			}
		}
		if !test.plain {
			continue
		}
		want, err := plainGob(test.in)
		if err != nil {
			t.Errorf("TestGobRoundTrip(%s): plain gob: got err == %s, want err == nil", test.name, err)
			continue
		}
		if diff := compare(want, out[0]); diff != "" {
			t.Errorf("TestGobRoundTrip(%s): differs from plain gob: -plain/+primed:\n%s", test.name, diff)
		}
	}
}

// A Pid decoded as a Pid of another type is how goproc tells that it is used with the wrong messages, so values of
// types of the same shape must decode into each other.
type sameShapeA struct {
	Name string
	N    int64
}

type sameShapeB struct {
	Name string
	N    int8
}

type reordered struct {
	N    int64
	Name string
}

type moreFields struct {
	Name  string
	N     int64
	Extra bool
}

func TestGobUnmarshal(t *testing.T) {
	t.Parallel()

	good, err := (Gob{}).Append(nil, sameShapeA{Name: "a", N: 7})
	if err != nil {
		t.Fatalf("TestGobUnmarshal: Append(): got err == %s, want err == nil", err)
	}
	// with returns good with byte i replaced by c.
	with := func(i int, c byte) []byte {
		b := bytes.Clone(good)
		b[i] = c
		return b
	}

	tests := []struct {
		name    string
		b       []byte
		into    func() any
		want    any
		wantErr bool
	}{
		{name: "Success: same type", b: good, into: func() any { return &sameShapeA{} }, want: &sameShapeA{Name: "a", N: 7}},
		{name: "Success: another type of the same shape", b: good, into: func() any { return &sameShapeB{} }, want: &sameShapeB{Name: "a", N: 7}},
		{name: "Success: into a pointer field of the destination", b: good, into: func() any { return ptr(&sameShapeA{}) }, want: ptr(&sameShapeA{Name: "a", N: 7})},
		{name: "Error: fields in another order", b: good, into: func() any { return &reordered{} }, wantErr: true},
		{name: "Error: another set of fields", b: good, into: func() any { return &moreFields{} }, wantErr: true},
		{name: "Error: not a pointer", b: good, into: func() any { return sameShapeA{} }, wantErr: true},
		{name: "Error: nil pointer", b: good, into: func() any { return (*sameShapeA)(nil) }, wantErr: true},
		{name: "Error: no bytes", b: nil, into: func() any { return &sameShapeA{} }, wantErr: true},
		{name: "Error: unknown flag", b: with(0, 99), into: func() any { return &sameShapeA{} }, wantErr: true},
		{name: "Error: cut off shape", b: good[:3], into: func() any { return &sameShapeA{} }, wantErr: true},
		{name: "Error: cut off value", b: good[:len(good)-2], into: func() any { return &sameShapeA{} }, wantErr: true},
		{name: "Error: raw bytes into a struct", b: []byte{flagRaw, 1, 2}, into: func() any { return &sameShapeA{} }, wantErr: true},
	}

	for _, test := range tests {
		got := test.into()
		err := (Gob{}).Unmarshal(test.b, got)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestGobUnmarshal(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestGobUnmarshal(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			continue
		}
		if diff := pretty.Compare(test.want, got); diff != "" {
			t.Errorf("TestGobUnmarshal(%s): -want/+got:\n%s", test.name, diff)
		}
	}

	// A Decoder that failed is not reused: the same type still decodes.
	var after sameShapeA
	if err := (Gob{}).Unmarshal(good, &after); err != nil || after.N != 7 {
		t.Errorf("TestGobUnmarshal: after the errors: got (%+v, %v), want ({a 7}, nil)", after, err)
	}
}

// TestRecover checks that Append() and Unmarshal() return a panic of a codec as an error, and that the Encoder or
// Decoder that panicked is not reused.
func TestRecover(t *testing.T) {
	t.Parallel()

	dst := []byte("dst")
	got, err := Append(Gob{}, dst, panicky{N: 1})
	if err == nil || string(got) != "dst" {
		t.Errorf("TestRecover: Append(): got (%q, %v), want (\"dst\", a panic)", got, err)
	}
	b, err := Append(Gob{}, nil, panicky{})
	if err != nil || flagOf(b) != flagPrimed {
		t.Fatalf("TestRecover: Append() after a panic: got (flag %d, %v), want (flag %d, nil)", flagOf(b), err, flagPrimed)
	}
	for i := 0; i < 2; i++ {
		if err := Unmarshal(Gob{}, b, &panicky{}); err == nil {
			t.Errorf("TestRecover: Unmarshal() %d: got err == nil, want a panic", i)
		}
	}
}

// token has no fields, but gob encodes and decodes it with its methods, so they must run.
type token struct{}

var tokenDecodes atomic.Int64

func (token) GobEncode() ([]byte, error) { return []byte("token"), nil }

func (*token) GobDecode(b []byte) error {
	if string(b) != "token" {
		return fmt.Errorf("token: got %q", b)
	}
	tokenDecodes.Add(1)
	return nil
}

// refused has no fields and refuses to be encoded.
type refused struct{}

func (refused) MarshalBinary() ([]byte, error) { return nil, fmt.Errorf("refused: not sent") }

func (*refused) UnmarshalBinary([]byte) error { return nil }

// sealed has no fields and refuses to be decoded.
type sealed struct{}

func (sealed) MarshalBinary() ([]byte, error) { return []byte{1}, nil }

func (*sealed) UnmarshalBinary([]byte) error { return fmt.Errorf("sealed: not received") }

// decodeOnly has no fields and only a method to decode itself, so gob encodes it as a struct, and refuses to decode that.
type decodeOnly struct{}

func (*decodeOnly) GobDecode([]byte) error { return nil }

func TestGobEmptyStructWithMethods(t *testing.T) {
	t.Parallel()

	before := tokenDecodes.Load()
	enc, out, err := roundTrip(token{})
	if err != nil || flagOf(enc) != flagPrimed || len(out) != 2 {
		t.Fatalf("TestGobEmptyStructWithMethods(token): got (flag %d, %d values, %v), want (flag %d, 2 values, nil)", flagOf(enc), len(out), err, flagPrimed)
	}
	if got := tokenDecodes.Load() - before; got != 2 {
		t.Errorf("TestGobEmptyStructWithMethods(token): GobDecode ran %d times, want 2", got)
	}
	if err := (Gob{}).Unmarshal(nil, &token{}); err == nil {
		t.Errorf("TestGobEmptyStructWithMethods(token): Unmarshal(no bytes): got err == nil, want err != nil")
	}

	if b, err := (Gob{}).Append(nil, refused{}); err == nil {
		t.Errorf("TestGobEmptyStructWithMethods(refused): Append(): got (%q, nil), want the MarshalBinary error", b)
	}

	b, err := (Gob{}).Append(nil, sealed{})
	if err != nil || len(b) == 0 {
		t.Fatalf("TestGobEmptyStructWithMethods(sealed): Append(): got (%q, %v), want bytes", b, err)
	}
	if err := (Gob{}).Unmarshal(b, &sealed{}); err == nil {
		t.Errorf("TestGobEmptyStructWithMethods(sealed): Unmarshal(): got err == nil, want the UnmarshalBinary error")
	}

	b, err = (Gob{}).Append(nil, decodeOnly{})
	if err != nil || len(b) == 0 {
		t.Fatalf("TestGobEmptyStructWithMethods(decodeOnly): Append(): got (%q, %v), want bytes", b, err)
	}
	if err := (Gob{}).Unmarshal(b, &decodeOnly{}); err == nil {
		t.Errorf("TestGobEmptyStructWithMethods(decodeOnly): Unmarshal(): got err == nil, want gob's error")
	}
}

// Pointer types that point to themselves, which gob refuses.
type (
	selfPointer *selfPointer
	loopA       *loopB
	loopB       *loopA

	withSelfPointer struct {
		N int
		P selfPointer
	}
)

// TestGobRecursivePointer checks that recursive pointer types return gob's error instead of never returning.
func TestGobRecursivePointer(t *testing.T) {
	t.Parallel()

	var p selfPointer
	p = &p
	var a loopA
	var lb loopB = &a
	a = &lb

	for _, v := range []any{(selfPointer)(nil), p, &p, (loopA)(nil), a, lb, withSelfPointer{N: 1}, &withSelfPointer{N: 2}} {
		if b, err := (Gob{}).Append(nil, v); err == nil {
			t.Errorf("TestGobRecursivePointer: Append(%T): got (%q, nil), want err != nil", v, b)
		}
	}

	good, err := (Gob{}).Append(nil, 1)
	if err != nil {
		t.Fatalf("TestGobRecursivePointer: Append(int): %v", err)
	}
	nilPointer := []byte{flagNilPointer, 0, 0, 0, 0}
	for _, into := range []any{new(selfPointer), new(loopA), &withSelfPointer{}} {
		for _, b := range [][]byte{good, nilPointer, {flagSelf}} {
			if err := (Gob{}).Unmarshal(b, into); err == nil {
				t.Errorf("TestGobRecursivePointer: Unmarshal(flag %d, %T): got err == nil, want err != nil", flagOf(b), into)
			}
		}
	}
}

type lateHolder struct {
	N int
	V any
}

// TestGobLateDescriptions checks what happens to a type that holds an interface if it is primed anyway: the type of what
// the interface holds is described in the middle of the stream, which primed Decoders have not seen. Append must notice
// and encode with the descriptions instead. newKind() never primes such types, this checks the safety net behind that.
func TestGobLateDescriptions(t *testing.T) {
	t.Parallel()

	typ := reflect.TypeFor[lateHolder]()
	k := prime(typ)
	if k.self {
		t.Fatalf("TestGobLateDescriptions: priming failed")
	}
	kinds.Store(typ, k)

	tests := []struct {
		name string
		in   lateHolder
		flag byte
	}{
		{name: "Success: nil interface is one message", in: lateHolder{N: 1}, flag: flagPrimed},
		{name: "Success: a type described late falls back", in: lateHolder{N: 2, V: registered{N: 3}}, flag: flagSelf},
		{name: "Success: the same type again still falls back", in: lateHolder{N: 4, V: registered{N: 5}}, flag: flagSelf},
		{name: "Success: nil interface after the fallbacks", in: lateHolder{N: 6}, flag: flagPrimed},
	}
	for _, test := range tests {
		b, err := (Gob{}).Append(nil, test.in)
		if err != nil {
			t.Errorf("TestGobLateDescriptions(%s): got err == %s, want err == nil", test.name, err)
			continue
		}
		if got := flagOf(b); got != test.flag {
			t.Errorf("TestGobLateDescriptions(%s): flag %d, want %d", test.name, got, test.flag)
		}
		var got lateHolder
		if err := (Gob{}).Unmarshal(b, &got); err != nil {
			t.Errorf("TestGobLateDescriptions(%s): Unmarshal(): got err == %s, want err == nil", test.name, err)
			continue
		}
		if diff := compare(test.in, got); diff != "" {
			t.Errorf("TestGobLateDescriptions(%s): -want/+got:\n%s", test.name, diff)
		}
	}
}

// TestGobConcurrent round trips values of several types from many goroutines at once, so that -race sees pooled Encoders
// and Decoders change hands.
func TestGobConcurrent(t *testing.T) {
	t.Parallel()

	values := []any{
		small{A: 1, B: "x", C: []int{1}},
		blob{Name: "b", Data: bigBytes(4 * sizes.KiB)},
		map[string]int{"z": 26},
		&node{V: 1, Next: &node{V: 2}},
		holder{V: registered{N: 1}},
		[]byte("raw"),
	}
	ctx := t.Context()
	g := context.Pool(ctx).Default().Group()
	for i := 0; i < 32; i++ {
		g.Go(
			ctx,
			func(ctx context.Context) error {
				for j := 0; j < 200; j++ {
					in := values[(i+j)%len(values)]
					_, out, err := roundTrip(in)
					if err != nil {
						return err
					}
					if diff := compare(in, out[1]); diff != "" {
						return fmt.Errorf("value %T: -want/+got:\n%s", in, diff)
					}
				}
				return nil
			},
		)
	}
	if err := g.Wait(ctx); err != nil {
		t.Errorf("TestGobConcurrent: got err == %s, want err == nil", err)
	}
}

// crossValues are what TestGobCrossProcess sends to another process and back.
func crossValues() []any {
	return []any{
		small{A: 1, B: "cross", C: []int{1, 2}},
		blob{Name: "blob", Data: bigBytes(300)},
		nested{P: &small{A: 2}, M: map[string]small{"m": {C: []int{3}}}, T: time.Unix(7, 0).UTC(), Opt: ptr(9)},
		node{V: 1, Next: &node{V: 2}},
		withPoint{P: point{x: 4, y: 5}},
		holder{V: registered{N: 10}},
		namedInt(77),
		picky{N: 11},
		choosy{N: 12},
	}
}

// crossShift are types that the other process primes first, so that every type in crossValues() has another gob type
// ID there than here.
type (
	crossShift1 struct{ A, B int }
	crossShift2 struct{ C []string }
	crossShift3 struct{ D map[int]crossShift1 }
)

const crossEnv = "GOPROC_CODEC_CROSS_CHILD"

// TestGobCrossProcess checks the premise of priming: another process that primed its own Decoders and Encoders, and
// whose gob type IDs differ, decodes what this one encoded, and the other way around.
func TestGobCrossProcess(t *testing.T) {
	t.Parallel()
	if os.Getenv(crossEnv) != "" {
		crossChild()
		os.Exit(0)
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestGobCrossProcess$")
	cmd.Env = append(os.Environ(), crossEnv+"=1")
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("TestGobCrossProcess: got err == %s, want err == nil", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("TestGobCrossProcess: got err == %s, want err == nil", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("TestGobCrossProcess: got err == %s, want err == nil", err)
	}
	defer cmd.Wait()

	values := crossValues()
	for _, v := range values {
		b, err := (Gob{}).Append(nil, v)
		if err != nil {
			t.Fatalf("TestGobCrossProcess: Append(%T): got err == %s, want err == nil", v, err)
		}
		if _, ok := v.(picky); ok && flagOf(b) != flagPrimed {
			t.Fatalf("TestGobCrossProcess: Append(picky): got flag %d, want %d", flagOf(b), flagPrimed)
		}
		if err := writeRecord(stdin, b); err != nil {
			t.Fatalf("TestGobCrossProcess: got err == %s, want err == nil", err)
		}
	}
	stdin.Close()

	r := bufio.NewReader(stdout)
	ids, err := readRecord(r)
	if err != nil {
		t.Fatalf("TestGobCrossProcess: reading the type IDs of the other process: got err == %s, want err == nil", err)
	}
	differ := false
	for i, v := range values {
		k := kindOf(reflect.TypeOf(v))
		if !k.self && int64(binary.LittleEndian.Uint64(ids[8*i:])) != k.id {
			differ = true
		}
	}
	if !differ {
		t.Errorf("TestGobCrossProcess: the other process has the same gob type IDs, so this proves nothing")
	}

	for _, v := range values {
		b, err := readRecord(r)
		if err != nil {
			t.Fatalf("TestGobCrossProcess(%T): got err == %s, want err == nil", v, err)
		}
		// The zero value of picky panics there, so it has no Encoders, and sends descriptions.
		if _, ok := v.(picky); ok && flagOf(b) != flagSelf {
			t.Errorf("TestGobCrossProcess(picky): got flag %d from the other process, want %d", flagOf(b), flagSelf)
		}
		got := reflect.New(reflect.TypeOf(v))
		if err := (Gob{}).Unmarshal(b, got.Interface()); err != nil {
			t.Errorf("TestGobCrossProcess(%T): got err == %s, want err == nil", v, err)
			continue
		}
		if diff := pretty.Compare(v, got.Elem().Interface()); diff != "" {
			t.Errorf("TestGobCrossProcess(%T): -want/+got:\n%s", v, diff)
		}
	}
}

// crossChild is the other process of TestGobCrossProcess. It decodes each value it receives and sends it back encoded
// by itself, after the gob type IDs of its kinds. The zero value of picky panics here only, so it decodes what a process
// that primed picky sent.
func crossChild() {
	pickyZeroPanics = true
	choosyZeroFails = true
	for _, v := range []any{crossShift1{}, crossShift2{}, crossShift3{}} {
		kindOf(reflect.TypeOf(v))
	}
	values := crossValues()
	ids := []byte{}
	for i := len(values) - 1; i >= 0; i-- { // The other order, too.
		kindOf(reflect.TypeOf(values[i]))
	}
	for _, v := range values {
		ids = binary.LittleEndian.AppendUint64(ids, uint64(kindOf(reflect.TypeOf(v)).id))
	}

	in := bufio.NewReader(os.Stdin)
	var out [][]byte
	for _, v := range values {
		b, err := readRecord(in)
		if err != nil {
			fmt.Fprintln(os.Stderr, "crossChild:", err)
			os.Exit(1)
		}
		got := reflect.New(reflect.TypeOf(v))
		if err := (Gob{}).Unmarshal(b, got.Interface()); err != nil {
			fmt.Fprintln(os.Stderr, "crossChild: decode:", err)
			os.Exit(1)
		}
		b, err = (Gob{}).Append(nil, got.Elem().Interface())
		if err != nil {
			fmt.Fprintln(os.Stderr, "crossChild: encode:", err)
			os.Exit(1)
		}
		out = append(out, b)
	}
	writeRecord(os.Stdout, ids)
	for _, b := range out {
		writeRecord(os.Stdout, b)
	}
}

func writeRecord(w io.Writer, b []byte) error {
	if _, err := w.Write(binary.LittleEndian.AppendUint32(nil, uint32(len(b)))); err != nil {
		return err
	}
	_, err := w.Write(b)
	return err
}

func readRecord(r io.Reader) ([]byte, error) {
	var n [4]byte
	if _, err := io.ReadFull(r, n[:]); err != nil {
		return nil, err
	}
	b := make([]byte, binary.LittleEndian.Uint32(n[:]))
	_, err := io.ReadFull(r, b)
	return b, err
}

// gobMessages splits a gob stream into its messages, each without its length.
func gobMessages(t *testing.T, b []byte) [][]byte {
	t.Helper()
	var msgs [][]byte
	for len(b) > 0 {
		n, w := gobUintForTest(b)
		if w == 0 || uint64(len(b)-w) < n {
			t.Fatalf("gobMessages: bad message length in %x", b)
		}
		msgs = append(msgs, b[w:w+int(n)])
		b = b[w+int(n):]
	}
	return msgs
}

func gobUintForTest(b []byte) (uint64, int) {
	if b[0] <= 0x7f {
		return uint64(b[0]), 1
	}
	n := -int(int8(b[0]))
	var x uint64
	for _, c := range b[1 : 1+n] {
		x = x<<8 | uint64(c)
	}
	return x, 1 + n
}

// gobUintBytes encodes x as gob does.
func gobUintBytes(x uint64) []byte {
	if x <= 0x7f {
		return []byte{byte(x)}
	}
	var be [8]byte
	binary.BigEndian.PutUint64(be[:], x)
	i := 0
	for be[i] == 0 {
		i++
	}
	return append([]byte{byte(-(8 - i))}, be[i:]...)
}

// TestGobRejectsHostileValues checks that values another process crafted to exhaust this one fail with an error: gob
// would recurse once per level of a recursive type until the stack overflows, which no recover() catches, and would
// allocate a map for as many entries of a zero sized type as a few bytes claim.
func TestGobRejectsHostileValues(t *testing.T) {
	const depth = 3_000_000
	// A node with Next set at every level: field delta 2 (Next) per level, then the zero delta that ends each struct.
	deep := append(bytes.Repeat([]byte{2}, depth), make([]byte, depth+1)...)

	k := kindOf(reflect.TypeFor[node]())
	primed := appendPrimedHead(nil, k.shape)
	primed = append(primed, deep...)

	var stream bytes.Buffer
	if err := gob.NewEncoder(&stream).Encode(node{}); err != nil {
		t.Fatalf("TestGobRejectsHostileValues: Encode(): %s", err)
	}
	msgs := gobMessages(t, stream.Bytes())
	value := msgs[len(msgs)-1]
	id := value[:len(value)-1] // The zero node is its type ID and the zero delta.
	self := []byte{flagSelf}
	self = append(self, stream.Bytes()[:stream.Len()-len(value)-1]...)
	self = append(self, gobUintBytes(uint64(len(id)+len(deep)))...)
	self = append(self, id...)
	self = append(self, deep...)

	tests := []struct {
		name string
		b    []byte
		into func() any
	}{
		{name: "deep recursion, primed", b: primed, into: func() any { return &node{} }},
		{name: "deep recursion, with descriptions", b: self, into: func() any { return &node{} }},
		{name: "deep recursion, into an interface", b: self, into: func() any { var v any; return &v }},
	}
	for _, test := range tests {
		if err := (Gob{}).Unmarshal(test.b, test.into()); err == nil {
			t.Errorf("TestGobRejectsHostileValues(%s): got err == nil, want err != nil", test.name)
		}
	}

	// A map[int]struct{} that claims 1<<30 entries in 10 bytes.
	mk := kindOf(reflect.TypeFor[map[int]struct{}]())
	huge := appendPrimedHead(nil, mk.shape)
	huge = append(huge, 0)
	huge = append(huge, gobUintBytes(1<<30)...)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	var m map[int]struct{}
	err := (Gob{}).Unmarshal(huge, &m)
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Errorf("TestGobRejectsHostileValues(huge map): got err == nil, want err != nil")
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > 16*sizes.MiB {
		t.Errorf("TestGobRejectsHostileValues(huge map): allocated %d bytes for %d, want at most %d", got, len(huge), 16*sizes.MiB)
	}

	// Values with descriptions inside nested interfaces still decode.
	var chain any = box{Items: []any{registered{N: 1}, "s", []int{2}}, M: map[string]any{"b": box{Items: []any{3.5}}}}
	for i := 0; i < 1_000; i++ {
		chain = holder{V: chain}
	}
	b, err := (Gob{}).Append(nil, holder{V: chain})
	if err != nil {
		t.Fatalf("TestGobRejectsHostileValues: Append(chain): %s", err)
	}
	var gotChain holder
	if err := (Gob{}).Unmarshal(b, &gotChain); err != nil || !reflect.DeepEqual(gotChain, holder{V: chain}) {
		t.Errorf("TestGobRejectsHostileValues(chain): got err == %v, want the chain", err)
	}

	// Legitimately deep values still decode.
	var list *node
	for i := 0; i < 10_000; i++ {
		list = &node{V: i, Next: list}
	}
	b, err = (Gob{}).Append(nil, list)
	if err != nil {
		t.Fatalf("TestGobRejectsHostileValues: Append(list): %s", err)
	}
	var got *node
	if err := (Gob{}).Unmarshal(b, &got); err != nil || got == nil || got.V != 9_999 {
		t.Errorf("TestGobRejectsHostileValues(list): got err == %v, want a decoded list", err)
	}
}

// TestGobRefusesIgnoredValues checks that a value is refused where gob would read it differently than the walk that
// checks it: gob skips an interface value in a field that it ignores by its count, and reads a type even for a nil one.
func TestGobRefusesIgnoredValues(t *testing.T) {
	if got, ok := registeredType([]byte("github.com/johnsiilver/goproc/codec.registered")); got != reflect.TypeFor[registered]() || !ok {
		t.Errorf("TestGobRefusesIgnoredValues: registeredType(registered): got (%v, %t), want (%v, true)", got, ok, reflect.TypeFor[registered]())
	}
	if got, ok := registeredType([]byte("not registered")); got != nil || ok {
		t.Errorf("TestGobRefusesIgnoredValues: registeredType(not registered): got (%v, %t), want (nil, false)", got, ok)
	}

	for _, test := range []struct {
		name    string
		in      holderExtra
		wantErr bool
	}{
		{name: "Success: field the destination does not have", in: holderExtra{V: registered{N: 1}, Extra: []any{registered{N: 2}}}},
		{name: "Error: nil interface in a field the destination does not have", in: holderExtra{V: registered{N: 1}, Extra: []any{nil}}, wantErr: true},
		{
			name:    "Error: descriptions inside an interface in a field the destination does not have",
			in:      holderExtra{V: registered{N: 1}, Extra: []any{holder{V: box{Items: []any{1.5}}}}},
			wantErr: true,
		},
	} {
		b, err := (Gob{}).Append(nil, test.in)
		if err != nil {
			t.Fatalf("TestGobRefusesIgnoredValues(%s): Append(): %s", test.name, err)
		}
		var got holder
		err = (Gob{}).Unmarshal(b, &got)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestGobRefusesIgnoredValues(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestGobRefusesIgnoredValues(%s): got err == %s, want err == nil", test.name, err)
		case err == nil && !reflect.DeepEqual(got, holder{V: test.in.V}):
			t.Errorf("TestGobRefusesIgnoredValues(%s): got %+v, want %+v", test.name, got, holder{V: test.in.V})
		}
	}

	tests := []struct {
		name    string
		in      holder
		wantErr bool
	}{
		// The walk finds the type registered for a slice, so it decodes what is in it as gob does, rather than
		// requiring what gob may ignore.
		{name: "Success: interfaces in a type that is not a struct", in: holder{V: boxes{{Items: []any{registered{N: 1}}}}}},
		{name: "Success: nil interface in a type that is not a struct", in: holder{V: boxes{{Items: []any{nil}}}}},
		{
			name: "Success: descriptions inside an interface in a type that is not a struct",
			in:   holder{V: boxes{{Items: []any{box{Items: []any{registered{N: 1}}}}}}},
		},
	}
	for _, test := range tests {
		b, err := (Gob{}).Append(nil, test.in)
		if err != nil {
			t.Fatalf("TestGobRefusesIgnoredValues(%s): Append(): %s", test.name, err)
		}
		var got holder
		err = (Gob{}).Unmarshal(b, &got)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestGobRefusesIgnoredValues(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestGobRefusesIgnoredValues(%s): got err == %s, want err == nil", test.name, err)
		case err == nil && !reflect.DeepEqual(got, test.in):
			t.Errorf("TestGobRefusesIgnoredValues(%s): got %+v, want %+v", test.name, got, test.in)
		}
	}
}
