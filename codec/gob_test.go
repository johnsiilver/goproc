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

type holder struct {
	V any
}

type registered struct {
	N int
}

func init() {
	gob.Register(registered{})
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
		{name: "Error: nil pointer", in: (*small)(nil), wantErr: true},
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
// by itself, after the gob type IDs of its kinds.
func crossChild() {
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
