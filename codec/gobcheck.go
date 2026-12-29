package codec

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"io"
	"math"
	"reflect"
	"strings"
	gosync "sync"
	"sync/atomic"
	"unicode"
	"unicode/utf8"
)

/*
Why values are checked before gob decodes them.

encoding/gob trusts the counts and the nesting of what it decodes in ways that another process can use to end this one:

  - It recurses once per level of a value of a recursive type, such as a linked list, without a limit (it only limits the
    nesting of values that it ignores). A few MiB of nesting overflow the stack, which is fatal and no recover() catches.
  - It allocates a map for as many entries as the value claims, which is only limited by the size of an entry; a map of a
    zero sized type, such as map[K]struct{}, allocates hundreds of MiB for a count in a few bytes.

So before gob sees a value, checkGob walks it as gob's Decoder would (decoder.go decodeTypeSequence, recvType;
decode.go decodeStruct, decodeSingle, decodeInterface), by the descriptions of its types, and refuses one that nests
deeper than maxGobDepth, or that has a count that is larger than the bytes that are left: every element of an array,
slice or map takes at least a byte.

The walk must read the bytes that gob reads, and gob reads an interface value that it ignores, as it does a field that
the struct it decodes into does not have, differently than one that it decodes: it skips as many bytes as the count in
front of the value says, where it decodes the value and does not look at the count, which is not the size of the value
when types are described inside it (encoder.go writeMessage moves what was encoded so far in front of it), and it reads
a type even for a nil one. So the walk follows the type that gob decodes into, and where gob may ignore a value, in a
field that this type does not have or in a struct of a type that the walk does not know, it requires interface values to
be the size that their count says, and not nil. Then gob reads the same bytes either way. The type in an interface is the
one registered with gob under its name, which gob does not tell, so registeredType() asks gob to decode an empty struct
into it. That fails for a type that is not a struct, the fields of structs in which the walk then does not know.
*/

// maxGobDepth is how deep a value may nest. gob uses less than 1 KiB of stack per level, and a goroutine has 1 GiB.
const maxGobDepth = 100_000

// maxGobTypes is how many types a stream may describe. gob compiles a decoder for a type recursively through the types of
// its fields, also those that it ignores, so a long chain of descriptions overflows the stack as deep values do.
const maxGobTypes = 10_000

// minAllocBudget and allocPerByte bound what gob may allocate to decode a value: the larger of minAllocBudget and
// allocPerByte times the size of the value. A value of a type with large zero parts, such as a slice of structs with
// arrays in them, would otherwise make gob allocate thousands of times its own size.
const (
	minAllocBudget = 64 << 20
	allocPerByte   = 16
)

// typeCost and fieldCost are about what gob and the walk allocate for the description of a type and of each of its
// fields: a field takes a byte to describe, but tens of bytes to hold.
const (
	typeCost  = 512
	fieldCost = 128
)

// compileOpCost is about what gob allocates for each step of how it skips a field that the type it decodes into does
// not have (decode.go decIgnoreOpFor). It walks the type of the field anew for each such field, through slices, arrays
// and maps until a struct, whose skipping it compiles once. So a struct with many fields of a long chain of types takes
// fields times the length of the chain.
const compileOpCost = 128

// IDs of the types that gob knows without descriptions (type.go). IDs of described types start at firstUserID.
const (
	idBool      = 1
	idInt       = 2
	idUint      = 3
	idFloat     = 4
	idBytes     = 5
	idString    = 6
	idComplex   = 7
	idInterface = 8
	firstUserID = 64

	// maxInterfaceName is the longest name of a type in an interface that gob accepts (decode.go decodeInterface).
	maxInterfaceName = 1024
)

type wireKind uint8

const (
	wireArray wireKind = iota + 1
	wireSlice
	wireStruct
	wireMap
	// wireMarshaled is a type that encodes itself (GobEncoder, BinaryMarshaler, TextMarshaler): its value is its bytes.
	wireMarshaled
)

// wireDef is what checkGob needs of a description of a type (type.go wireType).
type wireDef struct {
	kind      wireKind
	elem, key int64
	len       uint64
	fields    []wireField
	// marshal is the field of wireType that describes a wireMarshaled type: GobEncoderT, BinaryMarshalerT or
	// TextMarshalerT.
	marshal int
}

type wireField struct {
	name string
	id   int64
}

// dest is the type that gob decodes a value into, as far as the walk knows it.
type dest struct {
	// t is the type, or nil if it is not known.
	t reflect.Type
	// mayIgnore is true if gob may ignore the value, as it is in a struct of a type that is not known.
	mayIgnore bool
}

// gobCheck walks gob messages.
type gobCheck struct {
	// base are descriptions that this process wrote, which are not changed.
	base map[int64]*wireDef
	// types are the descriptions that came with the value.
	types map[int64]*wireDef
	// stream is what follows the current message.
	stream []byte
	// b is what is left of the current message.
	b []byte
	// fieldTypes caches the types of the fields of a struct type that gob decodes a struct of a description into.
	fieldTypes map[fieldsKey][]reflect.Type
	// alloc is about how much gob allocates for what was walked so far, which must stay within budget.
	alloc, budget uint64
	// sizes caches wireSize(), and holds sizeInProgress for a type that it is working out.
	sizes map[int64]uint64
	// structs are the structs whose compiling chargeCompile() has not charged in full: those described since it last
	// ran, and those with fields of types that were not described then.
	structs []int64
	// charged is what chargeCompile() charged for each struct in structs.
	charged map[int64]uint64
	// described is true if types were described since chargeCompile() last ran.
	described bool
	// chains caches chainCost() of types whose chains were all described, and holds chainInProgress for a type that it
	// is working out.
	chains map[int64]uint64
	// wireOf is the described type that values of a Go slice, array or map type decode from. gob decodes all of them
	// by the first one it compiles, see value().
	wireOf map[reflect.Type]int64
}

type fieldsKey struct {
	w *wireDef
	t reflect.Type
}

// parseWires parses descs, messages of descriptions that an Encoder of this process wrote.
func parseWires(descs []byte) (map[int64]*wireDef, error) {
	c := &gobCheck{stream: descs, budget: allocBudget(len(descs))}
	for len(c.stream) > 0 {
		if err := c.recvMessage(); err != nil {
			return nil, err
		}
		id, err := c.int()
		if err != nil {
			return nil, err
		}
		if id >= 0 {
			return nil, fmt.Errorf("gob: a value among the descriptions")
		}
		if err := c.recvType(-id); err != nil {
			return nil, err
		}
		if len(c.b) > 0 {
			return nil, fmt.Errorf("gob: extra data in buffer")
		}
	}
	return c.types, nil
}

// checkGob checks a stream that an Encoder wrote, descriptions included, as far as a Decoder reads for one value, which
// it decodes into a t.
func checkGob(stream []byte, t reflect.Type) error {
	c := &gobCheck{stream: stream, budget: allocBudget(len(stream))}
	id, err := c.typeSequence(false)
	if err != nil {
		return err
	}
	return c.top(id, dest{t: t}, 0)
}

// checkPrimed checks body, a value of type id, described in base, without its length and type ID, which gob decodes into
// a t. The shape of the value was checked, so gob decodes every field of it, and it holds no interfaces.
func checkPrimed(base map[int64]*wireDef, id int64, body []byte, t reflect.Type) error {
	c := &gobCheck{base: base, b: body, budget: allocBudget(len(body))}
	return c.top(id, dest{t: t}, 0)
}

func allocBudget(size int) uint64 {
	return max(minAllocBudget, allocPerByte*uint64(size))
}

// charge counts n allocations of size bytes, and fails past the budget.
func (c *gobCheck) charge(n int, size uint64) error {
	if n == 0 || size == 0 {
		return nil
	}
	if size > (c.budget-c.alloc)/uint64(n) {
		return fmt.Errorf("gob: the value would take more than %d bytes to decode", c.budget)
	}
	c.alloc += uint64(n) * size
	return nil
}

// sizeInProgress marks a type in gobCheck.sizes whose size wireSize() is working out, which a recursive type meets.
const sizeInProgress = math.MaxUint64

// wireSize returns about how large a value of type id is in memory, for a value whose Go type is not known. It saturates
// at maxWireSize.
func (c *gobCheck) wireSize(id int64) uint64 {
	const maxWireSize = 1 << 40
	switch id {
	case idBool:
		return 1
	case idInt, idUint, idFloat:
		return 8
	case idString, idComplex, idInterface:
		return 16
	case idBytes:
		return 24
	}
	if size, ok := c.sizes[id]; ok {
		if size == sizeInProgress {
			return 8 // A recursive type holds itself through a pointer, slice or map.
		}
		return size
	}
	w := c.lookup(id)
	if w == nil {
		return 8
	}
	if c.sizes == nil {
		c.sizes = map[int64]uint64{}
	}
	c.sizes[id] = sizeInProgress
	var size uint64
	switch w.kind {
	case wireArray:
		size = min(maxWireSize, c.wireSize(w.elem)*min(w.len, maxWireSize))
	case wireSlice, wireMarshaled:
		size = 24
	case wireMap:
		size = 8
	case wireStruct:
		for _, f := range w.fields {
			size = min(maxWireSize, size+c.wireSize(f.id))
		}
	}
	c.sizes[id] = size
	return size
}

// sizeOf returns the size of a t in memory, or of a value of type id if t is nil.
func (c *gobCheck) sizeOf(t reflect.Type, id int64) uint64 {
	if t != nil {
		return uint64(t.Size())
	}
	return c.wireSize(id)
}

func (c *gobCheck) lookup(id int64) *wireDef {
	if w, ok := c.types[id]; ok {
		return w
	}
	return c.base[id]
}

func (c *gobCheck) uint() (uint64, error) {
	if len(c.b) == 0 {
		return 0, io.ErrUnexpectedEOF
	}
	b := c.b[0]
	if b <= 0x7f {
		c.b = c.b[1:]
		return uint64(b), nil
	}
	n := -int(int8(b))
	if n > 8 || len(c.b) < 1+n {
		return 0, fmt.Errorf("gob: invalid uint")
	}
	var x uint64
	for _, b := range c.b[1 : 1+n] {
		x = x<<8 | uint64(b)
	}
	c.b = c.b[1+n:]
	return x, nil
}

func (c *gobCheck) int() (int64, error) {
	x, err := c.uint()
	if x&1 != 0 {
		return ^int64(x >> 1), err
	}
	return int64(x >> 1), err
}

// count reads a count of elements or bytes, which each take at least a byte of what is left.
func (c *gobCheck) count() (int, error) {
	n, err := c.uint()
	if err != nil {
		return 0, err
	}
	if n > uint64(len(c.b)) {
		return 0, fmt.Errorf("gob: count %d exceeds the %d bytes left", n, len(c.b))
	}
	return int(n), nil
}

// elems reads a count of elements, which each take at least a byte of what is left of the stream. An element can be in
// a later message than the count: gob continues a value in another message after describing a type that is first used
// in an interface in it.
func (c *gobCheck) elems() (int, error) {
	n, err := c.uint()
	if err != nil {
		return 0, err
	}
	if left := uint64(len(c.b) + len(c.stream)); n > left {
		return 0, fmt.Errorf("gob: count %d exceeds the %d bytes left", n, left)
	}
	return int(n), nil
}

func (c *gobCheck) skip() error {
	n, err := c.count()
	if err != nil {
		return err
	}
	c.b = c.b[n:]
	return c.charge(n, 1)
}

// typeID reads a type ID. gob keeps them as int32, and would read one that does not fit as another.
func (c *gobCheck) typeID() (int64, error) {
	id, err := c.int()
	if err == nil && (id < math.MinInt32 || id > math.MaxInt32) {
		err = fmt.Errorf("gob: type ID %d out of range", id)
	}
	return id, err
}

// recvMessage makes the next message of the stream the current one (decoder.go recvMessage).
func (c *gobCheck) recvMessage() error {
	c.b = c.stream
	n, err := c.count()
	if err != nil {
		return err
	}
	c.b, c.stream = c.b[:n], c.b[n:]
	return nil
}

// typeSequence reads descriptions up to the ID of the type of a value, which it returns (decoder.go
// decodeTypeSequence).
func (c *gobCheck) typeSequence(isInterface bool) (int64, error) {
	for {
		if len(c.b) == 0 {
			if len(c.stream) == 0 {
				return 0, io.ErrUnexpectedEOF
			}
			if err := c.recvMessage(); err != nil {
				return 0, err
			}
		}
		id, err := c.typeID()
		if err != nil {
			return 0, err
		}
		if id >= 0 {
			return id, c.chargeCompile()
		}
		if err := c.recvType(-id); err != nil {
			return 0, err
		}
		if len(c.b) > 0 {
			if !isInterface {
				return 0, fmt.Errorf("gob: extra data in buffer")
			}
			if _, err := c.uint(); err != nil {
				return 0, err
			}
		}
	}
}

// fields reads the fields of a struct, and calls f with the number of each (decode.go decodeStruct). gob also takes the
// end of the bytes as the end of a struct, but an Encoder always ends one with a zero delta, which fields requires: as a
// struct without it takes no bytes, a slice of them could otherwise claim as many as are left again and again.
func (c *gobCheck) fields(n int, f func(field int) error) error {
	num := -1
	for {
		delta, err := c.uint()
		if err != nil {
			return err
		}
		if delta == 0 {
			return nil
		}
		if delta > uint64(n-1-num) {
			return fmt.Errorf("gob: field number out of range")
		}
		num += int(delta)
		if err := f(num); err != nil {
			return err
		}
	}
}

// recvType reads a description of the type id (type.go wireType).
func (c *gobCheck) recvType(id int64) error {
	if id < firstUserID || id > math.MaxInt32 || c.lookup(id) != nil {
		return fmt.Errorf("gob: duplicate type received")
	}
	if len(c.types) >= maxGobTypes {
		return fmt.Errorf("gob: more than %d types described", maxGobTypes)
	}
	if err := c.charge(1, typeCost); err != nil {
		return err
	}
	w := &wireDef{}
	// CommonType{Name string; Id typeId}.
	common := func() error {
		return c.fields(2, func(field int) error {
			if field == 0 {
				return c.skip()
			}
			_, err := c.typeID()
			return err
		})
	}
	typeID := func(dst *int64) error {
		var err error
		*dst, err = c.typeID()
		return err
	}
	// gob takes one kind of a description that sets several, and not always the same one: it must set exactly one.
	kinds := 0
	err := c.fields(7, func(field int) error {
		if kinds++; kinds > 1 {
			return fmt.Errorf("gob: type description of several kinds")
		}
		switch field {
		case 0: // arrayType{CommonType; Elem typeId; Len int}
			w.kind = wireArray
			return c.fields(3, func(field int) error {
				switch field {
				case 0:
					return common()
				case 1:
					return typeID(&w.elem)
				}
				n, err := c.int()
				if n < 0 {
					return fmt.Errorf("gob: negative array length")
				}
				w.len = uint64(n)
				return err
			})
		case 1: // sliceType{CommonType; Elem typeId}
			w.kind = wireSlice
			return c.fields(2, func(field int) error {
				if field == 0 {
					return common()
				}
				return typeID(&w.elem)
			})
		case 2: // structType{CommonType; Field []fieldType{Name string; Id typeId}}
			w.kind = wireStruct
			return c.fields(2, func(field int) error {
				if field == 0 {
					return common()
				}
				n, err := c.count()
				if err != nil {
					return err
				}
				if err := c.charge(n, fieldCost); err != nil {
					return err
				}
				w.fields = make([]wireField, n)
				for i := range w.fields {
					err := c.fields(2, func(field int) error {
						if field == 0 {
							n, err := c.count()
							if err != nil {
								return err
							}
							w.fields[i].name, c.b = string(c.b[:n]), c.b[n:]
							return nil
						}
						return typeID(&w.fields[i].id)
					})
					if err != nil {
						return err
					}
					// A Go field has a name, so an Encoder never writes one without.
					if w.fields[i].name == "" {
						return fmt.Errorf("gob: struct field without a name")
					}
				}
				return nil
			})
		case 3: // mapType{CommonType; Key typeId; Elem typeId}
			w.kind = wireMap
			return c.fields(3, func(field int) error {
				switch field {
				case 0:
					return common()
				case 1:
					return typeID(&w.key)
				}
				return typeID(&w.elem)
			})
		}
		// gobEncoderType{CommonType}
		w.kind, w.marshal = wireMarshaled, field
		return c.fields(1, func(int) error { return common() })
	})
	if err != nil {
		return err
	}
	if w.kind == 0 {
		return fmt.Errorf("gob: empty type description")
	}
	if c.types == nil {
		c.types = map[int64]*wireDef{}
	}
	c.types[id] = w
	if w.kind == wireStruct {
		c.structs = append(c.structs, id)
	}
	c.described = true
	clear(c.sizes) // A size may have been worked out without this type.
	return nil
}

// chainInProgress marks a type in gobCheck.chains whose cost chainCost() is working out, which a recursive type meets.
const chainInProgress = math.MaxUint64

// maxChainCost is where chainCost() saturates, far past any budget.
const maxChainCost = 1 << 40

// chainCost returns how many steps gob takes to compile how to skip a value of type id (decode.go decIgnoreOpFor),
// which it does again for every field that it skips. complete is false if a type in the chain was not described yet,
// which may make it longer once it is.
func (c *gobCheck) chainCost(id int64) (cost uint64, complete bool) {
	if id < firstUserID {
		return 1, true
	}
	w := c.lookup(id)
	if w == nil {
		return 1, false
	}
	if w.kind == wireStruct || w.kind == wireMarshaled {
		return 1, true
	}
	if cost, ok := c.chains[id]; ok {
		if cost == chainInProgress {
			return 1, true // gob stops at a type that it is compiling already.
		}
		return cost, true
	}
	if c.chains == nil {
		c.chains = map[int64]uint64{}
	}
	c.chains[id] = chainInProgress
	cost, complete = c.chainCost(w.elem)
	cost++
	if w.kind == wireMap {
		key, keyComplete := c.chainCost(w.key)
		cost, complete = cost+key, complete && keyComplete
	}
	cost = min(cost, maxChainCost)
	if complete {
		c.chains[id] = cost
	} else {
		delete(c.chains, id)
	}
	return cost, complete
}

// fieldsCost returns how many steps gob takes to compile how to skip the fields of the struct w that ignored says, all
// if it is nil, and if the types of those were all described.
func (c *gobCheck) fieldsCost(w *wireDef, ignored []reflect.Type) (steps uint64, complete bool) {
	complete = true
	for i, f := range w.fields {
		if ignored != nil && ignored[i] != nil {
			continue
		}
		cost, ok := c.chainCost(f.id)
		steps, complete = min(steps+cost, maxChainCost), complete && ok
	}
	return steps, complete
}

// chargeCompile charges what gob may allocate to compile how to skip the fields of the structs that were described,
// once. That is only for the fields that the type it decodes into does not have, which are not known for structs in
// interfaces, so all count. A struct with fields of types that are not described yet is charged again once they are, for
// what they add: they can be described later, in an interface, before a value of the struct that makes gob compile it.
func (c *gobCheck) chargeCompile() error {
	if !c.described {
		return nil
	}
	c.described = false
	pending := c.structs[:0]
	for _, id := range c.structs {
		steps, complete := c.fieldsCost(c.types[id], nil)
		if c.charged == nil {
			c.charged = map[int64]uint64{}
		}
		if steps > c.charged[id] {
			if err := c.charge(1, (steps-c.charged[id])*compileOpCost); err != nil {
				return err
			}
			c.charged[id] = steps
		}
		if !complete {
			pending = append(pending, id)
		}
	}
	c.structs = pending
	return nil
}

// top reads a value of type id that is not in another (decode.go decodeValue): a struct is its fields, anything else
// follows a zero field delta.
func (c *gobCheck) top(id int64, d dest, depth int) error {
	if w := c.lookup(id); w != nil && w.kind == wireStruct {
		return c.value(id, d, depth)
	}
	delta, err := c.uint()
	if err != nil {
		return err
	}
	if delta != 0 {
		return fmt.Errorf("gob: corrupted data: non-zero delta for singleton")
	}
	return c.value(id, d, depth)
}

// value reads a value of type id into d, at depth in the value at the top.
func (c *gobCheck) value(id int64, d dest, depth int) error {
	if depth > maxGobDepth {
		return fmt.Errorf("gob: value nested more than %d deep", maxGobDepth)
	}
	if d.t != nil {
		if _, ok := pointerBase(d.t); !ok {
			return fmt.Errorf("gob: can't decode into recursive pointer type %s", d.t)
		}
		// gob allocates what each pointer points to.
		for d.t.Kind() == reflect.Pointer {
			d.t = d.t.Elem()
			if err := c.charge(1, uint64(d.t.Size())); err != nil {
				return err
			}
		}
	}
	switch id {
	case idBool, idInt, idUint, idFloat:
		_, err := c.uint()
		return err
	case idBytes, idString:
		return c.skip()
	case idComplex:
		if _, err := c.uint(); err != nil {
			return err
		}
		_, err := c.uint()
		return err
	case idInterface:
		if d.t != nil && d.t.Kind() != reflect.Interface {
			return fmt.Errorf("gob: interface value into %s", d.t)
		}
		return c.iface(d, depth)
	}
	w := c.lookup(id)
	if w == nil {
		return fmt.Errorf("gob: unknown type id %d", id)
	}
	switch w.kind {
	case wireMarshaled:
		return c.skip()
	case wireStruct:
		types, err := c.fieldTypesOf(w, d.t)
		if err != nil {
			return err
		}
		return c.fields(len(w.fields), func(field int) error {
			fd := dest{t: types[field], mayIgnore: d.mayIgnore || types[field] == nil}
			return c.value(w.fields[field].id, fd, depth+1)
		})
	}
	var key, elem dest
	key.mayIgnore, elem.mayIgnore = d.mayIgnore, d.mayIgnore
	if d.t != nil {
		// gob compiles how to decode a slice, array or map type once for the struct that has it, by the first described
		// type that it meets (decode.go compileDec, decOpFor), and decodes values of the others by that one. An Encoder
		// describes a Go type once, so values of one type of the receiver are of one described type.
		if first, ok := c.wireOf[d.t]; ok && first != id {
			return fmt.Errorf("gob: values of %s of several described types", d.t)
		}
		if c.wireOf == nil {
			c.wireOf = map[reflect.Type]int64{}
		}
		c.wireOf[d.t] = id
		switch {
		case w.kind == wireMap && d.t.Kind() == reflect.Map:
			key.t, elem.t = d.t.Key(), d.t.Elem()
		case w.kind == wireSlice && d.t.Kind() == reflect.Slice, w.kind == wireArray && d.t.Kind() == reflect.Array:
			elem.t = d.t.Elem()
		default:
			return fmt.Errorf("gob: cannot decode a value of another kind into %s", d.t)
		}
	}
	n, err := c.elems()
	if err != nil {
		return err
	}
	switch w.kind {
	case wireArray:
		if uint64(n) != w.len {
			return fmt.Errorf("gob: array of length %d with %d elements", w.len, n)
		}
	case wireSlice:
		err = c.charge(n, c.sizeOf(elem.t, w.elem))
	case wireMap:
		const entryOverhead = 16
		// gob allocates a key and an element to decode into for every map, also one without entries.
		entry := c.sizeOf(key.t, w.key) + c.sizeOf(elem.t, w.elem)
		err = c.charge(n+1, entry+entryOverhead)
	}
	if err != nil {
		return err
	}
	for range n {
		if w.kind == wireMap {
			if err := c.value(w.key, key, depth+1); err != nil {
				return err
			}
		}
		if err := c.value(w.elem, elem, depth+1); err != nil {
			return err
		}
	}
	return nil
}

// fieldTypesOf returns the types of the fields of t that gob decodes the fields of a struct described by w into, nil for
// one that gob ignores as t does not have it (decode.go compileDec), and all nil if t is nil.
func (c *gobCheck) fieldTypesOf(w *wireDef, t reflect.Type) ([]reflect.Type, error) {
	key := fieldsKey{w: w, t: t}
	if types, ok := c.fieldTypes[key]; ok {
		return types, nil
	}
	types := make([]reflect.Type, len(w.fields))
	if t != nil {
		if t.Kind() != reflect.Struct {
			return nil, fmt.Errorf("gob: cannot decode a struct into %s", t)
		}
		for i, f := range w.fields {
			if field, ok := t.FieldByName(f.name); ok && isExportedName(f.name) {
				types[i] = field.Type
			}
		}
	}
	if t != nil {
		// gob compiles how to decode the struct for each type that it decodes it into, which skips the fields that
		// the type does not have as chargeCompile() says.
		steps, _ := c.fieldsCost(w, types)
		if err := c.charge(1, steps*compileOpCost); err != nil {
			return nil, err
		}
	}
	if c.fieldTypes == nil {
		c.fieldTypes = map[fieldsKey][]reflect.Type{}
	}
	c.fieldTypes[key] = types
	return types, nil
}

func isExportedName(name string) bool {
	r, _ := utf8.DecodeRuneInString(name)
	return unicode.IsUpper(r)
}

// iface reads an interface value into d (decode.go decodeInterface).
func (c *gobCheck) iface(d dest, depth int) error {
	n, err := c.count()
	if err != nil {
		return err
	}
	if n == 0 {
		if d.mayIgnore {
			return fmt.Errorf("gob: nil interface value in a struct of a type that is not known")
		}
		return nil
	}
	if n > maxInterfaceName {
		return fmt.Errorf("gob: interface type name too long (%d bytes)", n)
	}
	name := c.b[:n]
	c.b = c.b[n:]
	id, err := c.typeSequence(true)
	if err != nil {
		return err
	}
	size, err := c.count()
	if err != nil {
		return err
	}
	left, stream := len(c.b), len(c.stream)
	concrete, registered := registeredType(name)
	if !registered {
		return fmt.Errorf("gob: name not registered for interface: %q", name)
	}
	if concrete == nil {
		concrete = c.shapeType(name, id)
	}
	if concrete == nil && c.hasOpaqueElems(id, map[int64]bool{}) {
		return fmt.Errorf("gob: cannot tell the size of the elements of the type registered as %q", name)
	}
	if err := c.charge(1, c.sizeOf(concrete, id)); err != nil {
		return err
	}
	if err := c.top(id, dest{t: concrete}, depth+1); err != nil {
		return err
	}
	// gob skips size bytes of the current message. A value that continues in another one is not what it skips.
	if d.mayIgnore && len(c.stream) != stream {
		return fmt.Errorf("gob: interface value continues in another message, in a struct of a type that is not known")
	}
	if d.mayIgnore && left-len(c.b) != size {
		return fmt.Errorf("gob: interface value of %d bytes in %d, in a struct of a type that is not known", left-len(c.b), size)
	}
	return nil
}

// maxRegistered is how many names registeredType() remembers.
const maxRegistered = 4096

var (
	// registeredTypes maps names of types in interfaces to what registeredType() found, a reflect.Type or nil.
	registeredTypes      gosync.Map
	registeredTypesCount atomic.Int64
	// probeDescs and probeID are how a new Encoder describes a probe and the ID of its type.
	probeOnce  gosync.Once
	probeDescs []byte
	probeID    int64
)

// probe holds a value of a type registered with gob, which registeredType() has gob decode.
type probe struct {
	V any
}

// registeredType returns the type registered with gob under name, if it is a struct or pointer to one without methods to
// decode itself, else nil. registered is false if gob has no type under name, which gob would refuse to decode. It has
// gob decode an interface value with that name, and a struct without fields as the value. Only names that are registered
// are remembered, so what another process sends cannot fill registeredTypes.
func registeredType(name []byte) (t reflect.Type, registered bool) {
	if t, ok := registeredTypes.Load(string(name)); ok {
		t, _ := t.(reflect.Type)
		return t, true
	}
	t, registered = probeType(name)
	if registered && registeredTypesCount.Load() < maxRegistered {
		if _, loaded := registeredTypes.LoadOrStore(string(name), t); !loaded {
			registeredTypesCount.Add(1)
		}
	}
	return t, registered
}

// rememberType remembers t for name, which registeredType() found registered without knowing its type.
func rememberType(name []byte, t reflect.Type) {
	registeredTypes.CompareAndSwap(string(name), nil, t)
}

// probeEmpty is an ID that the descriptions of the probe do not use, and the first of those that probes describe.
const probeEmpty = 1 << 30

func initProbe() {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(probe{}); err != nil {
		return
	}
	msgs, ok := messages(buf.Bytes())
	if !ok || len(msgs) < 2 {
		return
	}
	last := msgs[len(msgs)-1]
	probeDescs, probeID = buf.Bytes()[:last.start], last.id
}

func probeType(name []byte) (t reflect.Type, registered bool) {
	probeOnce.Do(initProbe)
	if probeDescs == nil {
		return nil, true // Not known, which is safe.
	}
	const empty = probeEmpty

	// wireType{StructT: &structType{CommonType: CommonType{Name: "probe", Id: empty}}}
	def := appendGobInt(nil, -empty)
	def = append(def, 3, 1, 1)
	def = appendGobUint(def, uint64(len("empty")))
	def = append(def, "empty"...)
	def = append(def, 1)
	def = appendGobInt(def, empty)
	def = append(def, 0, 0, 0)

	// probe{V: <a value of the type named name, of type empty>}
	val := appendGobInt(nil, probeID)
	val = append(val, 1)
	val = appendGobUint(val, uint64(len(name)))
	val = append(val, name...)
	val = appendGobInt(val, empty)
	val = append(val, 1, 0, 0)

	stream := append([]byte(nil), probeDescs...)
	stream = appendGobUint(stream, uint64(len(def)))
	stream = append(stream, def...)
	stream = appendGobUint(stream, uint64(len(val)))
	stream = append(stream, val...)

	var p probe
	err := gob.NewDecoder(bytes.NewReader(stream)).Decode(&p)
	if err != nil && strings.Contains(err.Error(), "name not registered for interface") {
		return nil, false
	}
	if err != nil || p.V == nil {
		return nil, true
	}
	return reflect.TypeOf(p.V), true
}

// hasOpaqueElems reports if values of type id have elements, of a slice, array or map, that are structs. Those take as
// little as a byte in a stream, and are as large in memory as the Go type that gob decodes them into says, which the
// stream does not tell: an empty struct can be decoded into a struct of any size. Elements that encode themselves are
// charged for their bytes, which is what they decode from.
func (c *gobCheck) hasOpaqueElems(id int64, seen map[int64]bool) bool {
	w := c.lookup(id)
	if w == nil || seen[id] {
		return false
	}
	seen[id] = true
	switch w.kind {
	case wireSlice, wireArray, wireMap:
		for _, e := range []int64{w.elem, w.key} {
			if ew := c.lookup(e); ew != nil && ew.kind == wireStruct {
				return true
			}
			if c.hasOpaqueElems(e, seen) {
				return true
			}
		}
	}
	return false
}

// minShapeProbe is the largest value that shapeType() has gob decode, in bytes, unless the value whose type it finds is
// larger: each element of an array takes a byte at least there, as it does in the probe.
const minShapeProbe = 64 << 10

// shapeType returns the type registered with gob under name, for a value of type id that is a slice, array or map,
// or nil if it cannot tell. registeredType() only finds structs. It has gob decode a value like the one of type id, with
// no elements, or zero ones for an array, and every struct in it without fields, which gob decodes into a struct of any
// type. What it finds is remembered for name, as it does not depend on id.
func (c *gobCheck) shapeType(name []byte, id int64) reflect.Type {
	if w := c.lookup(id); w == nil || w.kind != wireSlice && w.kind != wireArray && w.kind != wireMap {
		return nil
	}
	probeOnce.Do(initProbe)
	if probeDescs == nil {
		return nil
	}
	m := shapeMirror{c: c, ids: map[int64]int64{}, next: probeEmpty + 1, max: max(minShapeProbe, len(c.b)+len(c.stream))}
	root, ok := m.mirror(id)
	if !ok {
		return nil
	}
	value, ok := m.zero(id, true)
	if !ok {
		return nil
	}
	// probe{V: <the value, of type root>}
	val := appendGobInt(nil, probeID)
	val = append(val, 1)
	val = appendGobUint(val, uint64(len(name)))
	val = append(val, name...)
	val = appendGobInt(val, root)
	val = appendGobUint(val, uint64(len(value)))
	val = append(val, value...)
	val = append(val, 0)

	stream := append([]byte(nil), probeDescs...)
	for _, def := range m.defs {
		stream = appendGobUint(stream, uint64(len(def)))
		stream = append(stream, def...)
	}
	stream = appendGobUint(stream, uint64(len(val)))
	stream = append(stream, val...)
	var p probe
	if err := gob.NewDecoder(bytes.NewReader(stream)).Decode(&p); err != nil || p.V == nil {
		return nil
	}
	t := reflect.TypeOf(p.V)
	rememberType(name, t)
	return t
}

// shapeMirror describes types like those that a stream described, for shapeType().
type shapeMirror struct {
	c    *gobCheck
	ids  map[int64]int64 // The IDs of the descriptions for those of the stream.
	next int64
	defs [][]byte
	size int
	max  int // The largest that size can be.
	// empty is the ID of the description of a struct without fields, once it is described.
	empty int64
	// zeroing are the arrays that zero() is making an element of.
	zeroing map[int64]bool
}

// mirror describes a type like id, and returns the ID of the description.
func (m *shapeMirror) mirror(id int64) (int64, bool) {
	if id < firstUserID {
		return id, true
	}
	if mid, ok := m.ids[id]; ok {
		return mid, true
	}
	w := m.c.lookup(id)
	if w == nil || len(m.defs) >= maxGobTypes {
		return 0, false
	}
	common := func(def []byte, mid int64) []byte {
		def = append(def, 1, 1)
		def = appendGobUint(def, uint64(len("T")))
		def = append(def, "T"...)
		def = append(def, 1)
		def = appendGobInt(def, mid)
		return append(def, 0)
	}
	if w.kind == wireStruct {
		if m.empty == 0 {
			m.empty = m.next
			m.next++
			def := appendGobInt(nil, -m.empty)
			def = common(append(def, 3), m.empty) // wireType.StructT, structType.CommonType.
			m.defs = append(m.defs, append(def, 0, 0))
		}
		m.ids[id] = m.empty
		return m.empty, true
	}
	mid := m.next
	m.next++
	m.ids[id] = mid
	def := appendGobInt(nil, -mid)
	switch w.kind {
	case wireMarshaled:
		def = common(append(def, byte(w.marshal+1)), mid)
		m.defs = append(m.defs, append(def, 0, 0))
		return mid, true
	case wireArray:
		def = common(append(def, 1), mid)
	case wireSlice:
		def = common(append(def, 2), mid)
	case wireMap:
		def = common(append(def, 4), mid)
		key, ok := m.mirror(w.key)
		if !ok {
			return 0, false
		}
		def = appendGobInt(append(def, 1), key)
	}
	elem, ok := m.mirror(w.elem)
	if !ok {
		return 0, false
	}
	def = appendGobInt(append(def, 1), elem)
	if w.kind == wireArray {
		def = appendGobInt(append(def, 1), int64(w.len))
	}
	m.defs = append(m.defs, append(def, 0, 0))
	return mid, true
}

// zero returns the encoding of a value of type id with no elements, as it is at the top of a value if top.
func (m *shapeMirror) zero(id int64, top bool) ([]byte, bool) {
	var b []byte
	if top {
		b = append(b, 0) // What is not a struct at the top follows a zero delta.
	}
	switch id {
	case idBool, idInt, idUint, idFloat, idBytes, idString, idInterface:
		return append(b, 0), true
	case idComplex:
		return append(b, 0, 0), true
	}
	w := m.c.lookup(id)
	if w == nil {
		return nil, false
	}
	switch w.kind {
	case wireStruct:
		return append(b[:0], 0), true // A struct is its fields, at the top too.
	case wireSlice, wireMap:
		return append(b, 0), true
	case wireArray:
		if w.len == 0 {
			return appendGobUint(b, 0), true // No element, which may be of this array, as of a type [0]*T.
		}
		if m.zeroing[id] {
			return nil, false // An array of itself, which no value can be.
		}
		if m.zeroing == nil {
			m.zeroing = map[int64]bool{}
		}
		m.zeroing[id] = true
		defer delete(m.zeroing, id)
		// The size counts what is in the probe once: the element that zero() made is in this array only.
		before := m.size
		elem, ok := m.zero(w.elem, false)
		if !ok || w.len > uint64(m.max) || uint64(len(elem))*w.len > uint64(m.max-before) {
			return nil, false
		}
		m.size = before + len(elem)*int(w.len)
		b = appendGobUint(b, w.len)
		for range w.len {
			b = append(b, elem...)
		}
		return b, true
	}
	return nil, false // What encodes itself may not decode from no bytes.
}
