package codec

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/gostdlib/base/values/sizes"
)

// Builders of gob streams that an Encoder would not write, for TestGobCheckRefuses.

func gu(b []byte, x uint64) []byte { return appendGobUint(b, x) }

func gi(b []byte, x int64) []byte { return appendGobInt(b, x) }

func gs(b []byte, v string) []byte { return append(gu(b, uint64(len(v))), v...) }

func gmsg(dst, m []byte) []byte { return append(gu(dst, uint64(len(m))), m...) }

func gcommon(b []byte, name string, id int64) []byte {
	b = gu(b, 1)
	b = gs(b, name)
	b = gu(b, 1)
	b = gi(b, id)
	return gu(b, 0)
}

type gfield struct {
	name string
	id   int64
}

func gStructDef(id int64, name string, fields ...gfield) []byte {
	b := gi(nil, -id)
	b = gu(b, 3) // wireType.StructT
	b = gu(b, 1) // structType.CommonType
	b = gcommon(b, name, id)
	b = gu(b, 1) // structType.Field
	b = gu(b, uint64(len(fields)))
	for _, f := range fields {
		b = gu(b, 1)
		b = gs(b, f.name)
		b = gu(b, 1)
		b = gi(b, f.id)
		b = gu(b, 0)
	}
	b = gu(b, 0)
	return gu(b, 0)
}

func gSliceDef(id, elem int64) []byte {
	b := gi(nil, -id)
	b = gu(b, 2) // wireType.SliceT
	b = gu(b, 1)
	b = gcommon(b, "S", id)
	b = gu(b, 1)
	b = gi(b, elem)
	b = gu(b, 0)
	return gu(b, 0)
}

func gArrayDef(id, elem int64, n int) []byte {
	b := gi(nil, -id)
	b = gu(b, 1) // wireType.ArrayT
	b = gu(b, 1)
	b = gcommon(b, "A", id)
	b = gu(b, 1)
	b = gi(b, elem)
	b = gu(b, 1)
	b = gi(b, int64(n))
	b = gu(b, 0)
	return gu(b, 0)
}

// gSliceAndEncoderDef describes a type as both a slice and a GobEncoder.
func gSliceAndEncoderDef(id, elem int64) []byte {
	b := gi(nil, -id)
	b = gu(b, 2) // SliceT
	b = gu(b, 1)
	b = gcommon(b, "X", id)
	b = gu(b, 1)
	b = gi(b, elem)
	b = gu(b, 0)
	b = gu(b, 3) // GobEncoderT
	b = gu(b, 1)
	b = gcommon(b, "X", id)
	b = gu(b, 0)
	return gu(b, 0)
}

type checkResult struct{ Name string }

type checkNode struct{ Next *checkNode }

type checkElem struct{ A [1024]int64 }

type checkBig struct{ Items []checkElem }

type checkTree struct {
	Kids []checkTree
	Pad  string
}

// hostileStreams returns streams with descriptions that another process could send, by name, with what to decode them
// into.
func hostileStreams() map[string]struct {
	b    []byte
	into func() any
} {
	out := map[string]struct {
		b    []byte
		into func() any
	}{}

	// A type that is a slice for gob, which recurses into it in a field that the destination does not have, and a
	// GobEncoder for a check that takes the last kind.
	const depth = 20_000_000
	b := []byte{flagSelf}
	b = gmsg(b, gStructDef(65, "Result", gfield{"Name", 6}, gfield{"X", 66}))
	b = gmsg(b, gSliceAndEncoderDef(66, 67))
	b = gmsg(b, gStructDef(67, "R", gfield{"N", 67}))
	v := gi(nil, 65)
	v = gu(v, 2)
	v = gu(v, depth)
	v = append(v, bytes.Repeat([]byte{1}, depth)...)
	v = gu(v, 0)
	out["several kinds"] = struct {
		b    []byte
		into func() any
	}{gmsg(b, v), func() any { return &checkResult{} }}

	// A message type ID that gob takes as int32 65, and a check as a description.
	const l = 0x01010101
	b = []byte{flagSelf}
	b = gmsg(b, gStructDef(65, "Result", gfield{"Name", 6}, gfield{"X", 66}))
	b = gmsg(b, gSliceDef(66, 67))
	b = gmsg(b, gStructDef(67, "R", gfield{"U", 3}, gfield{"N", 67}))
	v = gi(nil, -(1<<32)+65)
	v = append(v, 2, 1, 1)
	v = gu(v, l)
	v = append(v, 1)
	v = append(v, bytes.Repeat([]byte{2}, l-1)...)
	v = append(v, 0, 0, 0)
	b = gmsg(b, v)
	w := gi(nil, 65)
	w = append(w, 1)
	w = gs(w, "x")
	w = append(w, 0)
	out["type ID out of int32"] = struct {
		b    []byte
		into func() any
	}{gmsg(b, w), func() any { return &checkResult{} }}

	// Half a million types that gob compiles recursively for a recursive destination.
	const types = 500_000
	b = []byte{flagSelf}
	for k := range types {
		id := int64(65 + k)
		next := id + 1
		if k == types-1 {
			next = id
		}
		b = gmsg(b, gStructDef(id, "", gfield{"Next", next}))
	}
	out["too many types"] = struct {
		b    []byte
		into func() any
	}{gmsg(b, append(gi(nil, 65), 0)), func() any { return &checkNode{} }}

	return out
}

// TestGobCheckRefuses checks that streams that would end the process in gob are refused. Each is decoded in a process of
// its own, as gob would end it with a stack overflow.
func TestGobCheckRefuses(t *testing.T) {
	if name := os.Getenv("GOPROC_GOBCHECK_CASE"); name != "" {
		c := hostileStreams()[name]
		if err := (Gob{}).Unmarshal(c.b, c.into()); err == nil {
			fmt.Println("GOBCHECK: accepted")
		} else {
			fmt.Println("GOBCHECK: refused:", err)
		}
		return
	}
	for name := range hostileStreams() {
		cmd := exec.Command(os.Args[0], "-test.run=^TestGobCheckRefuses$", "-test.timeout=5m")
		cmd.Env = append(os.Environ(), "GOPROC_GOBCHECK_CASE="+name)
		out, err := cmd.CombinedOutput()
		if err != nil || !strings.Contains(string(out), "GOBCHECK: refused") {
			if len(out) > 600 {
				out = out[:600]
			}
			t.Errorf("TestGobCheckRefuses(%s): got (%v)\n%s\nwant the value refused", name, err, out)
		}
	}
}

// TestGobCheckBoundsAllocation checks that a small value cannot make gob allocate far more than it is: zero elements of
// a large type are one byte each, and structs at the end of the bytes need no terminator for gob.
func TestGobCheckBoundsAllocation(t *testing.T) {
	const n = 50_000
	b := []byte{flagSelf}
	b = gmsg(b, gStructDef(65, "Big", gfield{"Items", 66}))
	b = gmsg(b, gSliceDef(66, 67))
	b = gmsg(b, gStructDef(67, "Elem", gfield{"A", 68}))
	b = gmsg(b, gArrayDef(68, 2, 1024))
	v := gi(nil, 65)
	v = gu(v, 1)
	v = gu(v, n)
	v = append(v, make([]byte, n)...)
	v = gu(v, 0)
	big := gmsg(b, v)

	// A chain of slices, each claiming as many elements as there are bytes left. The structs past the end of the bytes,
	// which have no terminator, take none, so every level allocates for about all the bytes.
	b = []byte{flagSelf}
	b = gmsg(b, gStructDef(65, "Tree", gfield{"Kids", 66}, gfield{"Pad", 6}))
	b = gmsg(b, gSliceDef(66, 65))
	var chain []byte
	for range 3000 {
		level := gu(gu(nil, 1), uint64(len(chain)))
		chain = append(level, chain...)
	}
	tree := gmsg(b, append(gi(nil, 65), chain...))

	// Fields that the destination does not have, each of a long chain of slice types: gob compiles how to skip each
	// field by walking its chain again.
	const fields, links = 3000, 9000
	b = []byte{flagSelf}
	var fs []gfield
	for i := range fields {
		fs = append(fs, gfield{fmt.Sprintf("F%d", i), 66})
	}
	b = gmsg(b, gStructDef(65, "Result", fs...))
	for k := range links {
		elem := int64(66 + k + 1)
		if k == links-1 {
			elem = 2
		}
		b = gmsg(b, gSliceDef(int64(66+k), elem))
	}
	ignored := gmsg(b, append(gi(nil, 65), 0))

	// Descriptions of fields that take a byte each, without a name or a type.
	const empty = 4 << 20
	d := gi(nil, -65)
	d = gu(d, 3)
	d = gu(d, 1)
	d = gcommon(d, "Result", 65)
	d = gu(d, 1)
	d = gu(d, empty)
	d = append(d, make([]byte, empty)...)
	d = gu(d, 0)
	d = gu(d, 0)
	b = gmsg([]byte{flagSelf}, d)
	descriptions := gmsg(b, append(gi(nil, 65), 0))

	for _, test := range []struct {
		name string
		b    []byte
		into any
	}{
		{name: "zero elements of a large type", b: big, into: &checkBig{}},
		{name: "structs without terminators", b: tree, into: &checkTree{}},
		{name: "ignored fields of long chains of types", b: ignored, into: &checkResult{}},
		{name: "descriptions of empty fields", b: descriptions, into: &checkResult{}},
	} {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		err := (Gob{}).Unmarshal(test.b, test.into)
		runtime.ReadMemStats(&after)
		if err == nil {
			t.Errorf("TestGobCheckBoundsAllocation(%s): got err == nil, want err != nil", test.name)
		}
		if got := after.TotalAlloc - before.TotalAlloc; got > 64*sizes.MiB {
			t.Errorf("TestGobCheckBoundsAllocation(%s): allocated %d MiB for %d bytes", test.name, got>>20, len(test.b))
		}
	}

	// A value that is large where it decodes, from many bytes, still decodes.
	items := make([]checkElem, 64)
	for i := range items {
		items[i].A[0] = int64(i + 1)
	}
	enc, err := (Gob{}).Append(nil, checkBig{Items: items})
	if err != nil {
		t.Fatal(err)
	}
	var got checkBig
	if err := (Gob{}).Unmarshal(enc, &got); err != nil || len(got.Items) != 64 {
		t.Errorf("TestGobCheckBoundsAllocation(legitimate): got err == %v, want 64 items", err)
	}
}

type checkItem struct{ A, B int }

type checkHolder struct{ V []any }

// TestGobCheckAcceptsValuesSplitByDescriptions checks that a value that gob splits over messages, as it describes a type
// first used inside an interface in the middle of it, is accepted: the elements of a slice can be in later messages.
func TestGobCheckAcceptsValuesSplitByDescriptions(t *testing.T) {
	gob.Register(checkItem{})
	in := checkHolder{}
	for i := range 100 {
		in.V = append(in.V, checkItem{i, i})
	}
	b, err := (Gob{}).Append(nil, in)
	if err != nil {
		t.Fatal(err)
	}
	var out checkHolder
	if err := (Gob{}).Unmarshal(b, &out); err != nil || len(out.V) != 100 {
		t.Errorf("Unmarshal(): got (%d items, %v), want 100 items", len(out.V), err)
	}
}

// TestGobCheckForgetsUnknownNames checks that names of types in interfaces that are not registered are refused, without
// being remembered: a process could otherwise fill what all processes share with them.
func TestGobCheckForgetsUnknownNames(t *testing.T) {
	gob.Register(checkItem{})
	b, err := (Gob{}).Append(nil, checkHolder{V: []any{checkItem{}}})
	if err != nil {
		t.Fatal(err)
	}
	name := []byte("codec.checkItem")
	if !bytes.Contains(b, name) {
		t.Fatalf("the encoding does not name %s", name)
	}
	before := registeredTypesCount.Load()
	for i := range 10 {
		unknown := bytes.Replace(b, name, []byte(fmt.Sprintf("codec.checkIt%02d", i)), 1)
		var out checkHolder
		if err := (Gob{}).Unmarshal(unknown, &out); err == nil {
			t.Errorf("Unmarshal() of a value of a type that is not registered: got err == nil, want an error")
		}
	}
	if got := registeredTypesCount.Load(); got != before {
		t.Errorf("Unmarshal() of values of types that are not registered remembered %d names, want 0", got-before)
	}
}

type (
	acrossItem   struct{ A, B int }
	acrossHolder struct{ V []any }
)

// ignoredAcrossMessages returns a stream of a checkResult whose field X, which checkResult does not have, holds an
// interface value that continues in a later message: gob skips its size in the current one, so it reads other bytes
// than a walk through the value.
func ignoredAcrossMessages() []byte {
	gob.RegisterName("acrossItem", acrossItem{})
	gob.RegisterName("acrossHolder", acrossHolder{})
	var b []byte
	b = gmsg(b, gStructDef(65, "Result", gfield{"Name", 6}, gfield{"X", 8}))
	b = gmsg(b, gStructDef(66, "acrossHolder", gfield{"V", 67}))
	b = gmsg(b, gSliceDef(67, 8))
	b = gmsg(b, gStructDef(68, "acrossItem", gfield{"A", 2}, gfield{"B", 2}))
	// Result{X: checkHolder{V: []any{checkItem{A: 1}}}}, with checkHolder in the next message, and checkItem in the one
	// after.
	v := gi(nil, 65)
	v = gu(v, 2) // Field X.
	v = gs(v, "acrossHolder")
	b = gmsg(b, v)
	inner := gu(nil, 1) // Field V.
	inner = gu(inner, 1)
	inner = gs(inner, "acrossItem")
	// What the walk leaves of the next message when it is back in the outer interface is the terminator of Result, so
	// it takes the size of the outer value to be what it read of this message, less that byte.
	outer := gi(nil, 66)
	outer = gu(outer, uint64(len(inner)-1))
	b = gmsg(b, append(outer, inner...))
	last := gi(nil, 68)
	last = gu(last, 3)
	last = append(last, 1, 2, 0) // checkItem{A: 1}.
	last = append(last, 0, 0)    // The ends of checkHolder and Result.
	return gmsg(b, last)
}

// TestGobCheckRefusesIgnoredValuesAcrossMessages checks that an interface value that gob may skip by its size is refused
// if it continues in another message, where the size is not of what the walk read.
func TestGobCheckRefusesIgnoredValuesAcrossMessages(t *testing.T) {
	if err := checkGob(ignoredAcrossMessages(), reflect.TypeFor[checkResult]()); err == nil {
		t.Errorf("checkGob() of an ignored interface value that continues in another message: got err == nil, want an error")
	}
}

type (
	pairPoint struct{ A int }
	pairDest  struct{ From, To []pairPoint }
)

// TestGobCheckRefusesTypeOfSeveralWireTypes checks that a Go type that values of two described types decode into is
// refused: gob decodes all of them by the first, where it shares how to decode the type (decode.go decOpFor), so it
// reads other bytes than a walk through the value.
func TestGobCheckRefusesTypeOfSeveralWireTypes(t *testing.T) {
	var b []byte
	b = gmsg(b, gStructDef(65, "pairDest", gfield{"From", 66}, gfield{"To", 67}))
	b = gmsg(b, gSliceDef(66, 68))
	b = gmsg(b, gSliceDef(67, 69))
	b = gmsg(b, gStructDef(68, "P", gfield{"A", 2}))
	b = gmsg(b, gStructDef(69, "Q", gfield{"A", 2}))
	v := gi(nil, 65)
	v = append(v, 1, 1, 1, 2, 0) // From: []pairPoint{{A: 1}}.
	v = append(v, 1, 1, 1, 2, 0) // To: []pairPoint{{A: 1}}.
	b = gmsg(b, append(v, 0))
	if err := checkGob(b, reflect.TypeFor[pairDest]()); err == nil {
		t.Errorf("checkGob() of one Go type from two described types: got err == nil, want an error")
	}
	// The same described type for both is fine.
	b = nil
	b = gmsg(b, gStructDef(65, "pairDest", gfield{"From", 66}, gfield{"To", 66}))
	b = gmsg(b, gSliceDef(66, 68))
	b = gmsg(b, gStructDef(68, "P", gfield{"A", 2}))
	b = gmsg(b, append(v, 0))
	if err := checkGob(b, reflect.TypeFor[pairDest]()); err != nil {
		t.Errorf("checkGob() of one Go type from one described type: got err == %v, want nil", err)
	}
}

// bypassDest is what the streams of TestGobCheckBoundsAllocationInInterfaces decode into. What its interfaces hold is
// up to the stream.
type bypassDest struct{ V []any }

// Structs that lack all but one field of the struct that the streams describe, so gob ignores the others.
type (
	bypassStructA struct{ Name string }
	bypassStructB struct{ Name string }
	bypassStructC struct{ Name string }
)

// bypassElem takes 8 KiB in memory. The streams describe it as a struct without fields.
type bypassElem struct{ A [1024]int64 }

type (
	bypassSlice []bypassElem
	bypassMap   map[int]bypassElem
	bypassArray [64]bypassElem
)

// bypassAny appends an interface value of the type registered under name. descs are descriptions sent in the interface,
// before the ID of the type of value.
func bypassAny(b []byte, name string, descs [][]byte, id int64, value []byte) []byte {
	b = gs(b, name)
	for _, d := range descs {
		b = append(b, d...)
		b = gu(b, 0) // A length, which gob skips after a description in an interface.
	}
	b = gi(b, id)
	b = gu(b, uint64(len(value)))
	return append(b, value...)
}

// bypassStream returns a stream of a bypassDest that holds anys, after the descriptions descs.
func bypassStream(descs [][]byte, anys ...[]byte) []byte {
	b := []byte{flagSelf}
	b = gmsg(b, gStructDef(65, "bypassDest", gfield{"V", 66}))
	b = gmsg(b, gSliceDef(66, 8)) // 8 is the interface type.
	for _, d := range descs {
		b = gmsg(b, d)
	}
	v := gi(nil, 65)
	v = gu(v, 1) // The field V.
	v = gu(v, uint64(len(anys)))
	for _, a := range anys {
		v = append(v, a...)
	}
	return gmsg(b, gu(v, 0))
}

// bypassChain describes a struct, 67, with a field Name and as many more as fields says of type 68, and 68 as a chain
// of links slices.
func bypassChain(fields, links int) (def []byte, chain [][]byte) {
	fs := []gfield{{"Name", 6}}
	for i := range fields {
		fs = append(fs, gfield{fmt.Sprintf("F%d", i), 68})
	}
	for i := range links {
		elem := int64(68 + i + 1)
		if i == links-1 {
			elem = 2 // int
		}
		chain = append(chain, gSliceDef(int64(68+i), elem))
	}
	return gStructDef(67, "S", fs...), chain
}

// gMapDef is gSliceDef for a map.
func gMapDef(id, key, elem int64) []byte {
	b := gi(nil, -id)
	b = gu(b, 4) // wireType.MapT
	b = gu(b, 1)
	b = gcommon(b, "M", id)
	b = gu(b, 1)
	b = gi(b, key)
	b = gu(b, 1)
	b = gi(b, elem)
	b = gu(b, 0)
	return gu(b, 0)
}

// TestGobCheckBoundsAllocationInInterfaces checks the allocation budget for what is in interfaces: types described after
// the structs that have them, structs that gob compiles for several Go types, and registered types that are not
// structs, whose elements the stream describes as smaller than they are.
func TestGobCheckBoundsAllocationInInterfaces(t *testing.T) {
	gob.RegisterName("bypassStructA", bypassStructA{})
	gob.RegisterName("bypassStructB", bypassStructB{})
	gob.RegisterName("bypassStructC", bypassStructC{})
	gob.RegisterName("bypassSlice", bypassSlice{})
	gob.RegisterName("bypassMap", bypassMap{})
	gob.RegisterName("bypassArray", bypassArray{})

	noFields := []byte{0} // A struct without any field set is only its terminator.

	def, chain := bypassChain(2000, 1000)
	late := bypassStream([][]byte{def}, bypassAny(nil, "bypassStructA", chain, 67, noFields))

	def, chain = bypassChain(500, 900)
	repeated := bypassStream(
		append([][]byte{def}, chain...),
		bypassAny(nil, "bypassStructA", nil, 67, noFields),
		bypassAny(nil, "bypassStructB", nil, 67, noFields),
		bypassAny(nil, "bypassStructC", nil, 67, noFields),
	)

	elem := gStructDef(67, "E")
	const n = 10_000
	v := gu(nil, 0) // What is not a struct follows a zero delta.
	v = gu(v, n)
	v = append(v, make([]byte, n)...)
	slice := bypassStream([][]byte{elem, gSliceDef(68, 67)}, bypassAny(nil, "bypassSlice", nil, 68, v))

	v = gu(nil, 0)
	v = gu(v, 2*n)
	for i := range 2 * n {
		v = gi(v, int64(i))
		v = gu(v, 0)
	}
	maps := bypassStream([][]byte{elem, gMapDef(68, 2, 67)}, bypassAny(nil, "bypassMap", nil, 68, v))

	size := len(bypassArray{})
	v = gu(nil, 0)
	v = gu(v, uint64(size))
	v = append(v, make([]byte, size)...)
	var arrays [][]byte
	for range 300 { // Of 512 KiB each.
		arrays = append(arrays, bypassAny(nil, "bypassArray", nil, 68, v))
	}
	array := bypassStream([][]byte{elem, gArrayDef(68, 67, size)}, arrays...)

	for _, test := range []struct {
		name string
		b    []byte
	}{
		{name: "chain described after the struct that has it", b: late},
		{name: "struct compiled for several registered types", b: repeated},
		{name: "registered slice of structs described as empty", b: slice},
		{name: "registered map of structs described as empty", b: maps},
		{name: "registered arrays of structs described as empty", b: array},
	} {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		err := (Gob{}).Unmarshal(test.b, &bypassDest{})
		runtime.ReadMemStats(&after)
		if got := after.TotalAlloc - before.TotalAlloc; got > 64*sizes.MiB {
			t.Errorf("TestGobCheckBoundsAllocationInInterfaces(%s): allocated %d MiB for %d bytes (err == %v)", test.name, got>>20, len(test.b), err)
		}
	}
}

type emptyMaps struct{ M []map[int][1 << 20]byte }

// TestGobCheckChargesEmptyMaps checks that maps without entries are charged for what gob allocates for each map to
// decode into, a key and an element (decode.go decodeMap), which is as large as their types.
func TestGobCheckChargesEmptyMaps(t *testing.T) {
	in := emptyMaps{M: make([]map[int][1 << 20]byte, 200)}
	for i := range in.M {
		in.M[i] = map[int][1 << 20]byte{}
	}
	b, err := (Gob{}).Append(nil, in)
	if err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	err = (Gob{}).Unmarshal(b, &emptyMaps{})
	runtime.ReadMemStats(&after)
	if got := after.TotalAlloc - before.TotalAlloc; got > 64*sizes.MiB {
		t.Errorf("Unmarshal() of %d empty maps: allocated %d MiB for %d bytes (err == %v)", len(in.M), got>>20, len(b), err)
	}
}

type timesHolder struct{ V any }

type twoTimes [2]time.Time

// TestGobCheckAcceptsRegisteredArraysOfMarshalers checks that a registered array of a type that encodes itself, in an
// interface, decodes: the walk cannot find its type with values without elements, which do not decode, but what such
// elements take is their bytes, which are charged.
func TestGobCheckAcceptsRegisteredArraysOfMarshalers(t *testing.T) {
	gob.RegisterName("twoTimes", twoTimes{})
	in := timesHolder{V: twoTimes{time.Unix(1, 0).UTC(), time.Unix(2, 0).UTC()}}
	b, err := (Gob{}).Append(nil, in)
	if err != nil {
		t.Fatal(err)
	}
	var out timesHolder
	if err := (Gob{}).Unmarshal(b, &out); err != nil || out.V != in.V {
		t.Errorf("Unmarshal(): got (%v, %v), want (%v, nil)", out.V, err, in.V)
	}
}

type (
	pointXY  struct{ X, Y int }
	manyXY   [70000]pointXY
	xyHolder struct{ V any }
)

// TestGobCheckAcceptsLargeRegisteredArrays checks that a registered array of structs in an interface decodes when it is
// larger than a fixed probe: each of its elements takes a byte at least, so the probe can be as large as the value.
func TestGobCheckAcceptsLargeRegisteredArrays(t *testing.T) {
	gob.RegisterName("manyXY", manyXY{})
	var in manyXY
	for i := range in {
		in[i] = pointXY{i + 1, i + 2}
	}
	b, err := (Gob{}).Append(nil, xyHolder{V: in})
	if err != nil {
		t.Fatal(err)
	}
	var out xyHolder
	if err := (Gob{}).Unmarshal(b, &out); err != nil || out.V != in {
		t.Errorf("Unmarshal() of a registered [70000]struct in an interface: got err == %v, want the value", err)
	}
}

type gridXY [300][300]pointXY

// TestGobCheckAcceptsNestedRegisteredArrays checks that a probe for a registered array of arrays counts what the inner
// arrays take once.
func TestGobCheckAcceptsNestedRegisteredArrays(t *testing.T) {
	gob.RegisterName("gridXY", gridXY{})
	b, err := (Gob{}).Append(nil, xyHolder{V: gridXY{}})
	if err != nil {
		t.Fatal(err)
	}
	var out xyHolder
	if err := (Gob{}).Unmarshal(b, &out); err != nil || out.V != (gridXY{}) {
		t.Errorf("Unmarshal() of a registered [300][300]struct in an interface: got err == %v, want the value", err)
	}
}

type selfArray [0]*selfArray

// TestGobCheckAcceptsEmptyArrayOfItself checks that a probe for a registered array of no elements that is of itself, which
// gob encodes, does not describe its elements forever.
func TestGobCheckAcceptsEmptyArrayOfItself(t *testing.T) {
	gob.RegisterName("selfArray", selfArray{})
	b, err := (Gob{}).Append(nil, xyHolder{V: selfArray{}})
	if err != nil {
		t.Fatal(err)
	}
	var out xyHolder
	if err := (Gob{}).Unmarshal(b, &out); err != nil || out.V != (selfArray{}) {
		t.Errorf("Unmarshal() of a registered [0]*itself in an interface: got (%v, err == %v), want the value", out.V, err)
	}
}
