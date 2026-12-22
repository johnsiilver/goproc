package codec

import (
	"bytes"
	"encoding"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"hash/fnv"
	"io"
	"math/bits"
	"reflect"
	"strconv"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"
)

/*
How Gob leaves out type descriptions.

What gob writes, read from encoding/gob in GOROOT (encoder.go, decoder.go, type.go):

  - A stream is a sequence of messages, each a gob unsigned integer with the length of the rest, followed by the rest
    (Encoder.writeMessage). A message is written with one Write call to the Encoder's writer.
  - A message starts with a gob signed integer: a negative one is the ID of a type whose description (wireType)
    follows, a non-negative one the ID of the type of the value that follows (Encoder.sendActualType, sendTypeId,
    Decoder.decodeTypeSequence).
  - An Encoder describes the type of a value, and all types that its fields, elements and keys have, the first time it
    encodes a value of that type, whatever the value is (Encoder.sendTypeDescriptor and sendType follow the type, not the
    value). Types held in an interface are the exception: they are described when a value holds them, and their ID is
    written inside the value (encodeInterface).
  - Type IDs are given out per process in the order in which gob first meets a type (type.go setTypeId), so the same type
    has different IDs in different processes. Inside a value, only interface values carry IDs.
  - A Decoder reads one message per Read of a length (Decoder.recvMessage), and only reads ahead if its reader is not an
    io.ByteReader, which it then wraps in a bufio.Reader (NewDecoder). It copies each message into a new slice
    (readMessage, saferio.ReadData).

So once an Encoder encoded one value of a type, every further value of that type is a single message: its length, the
type ID and the value. The type ID is the only part that differs between processes. Here, each process primes an
Encoder for a type by encoding the zero value of the type, and keeps what that wrote (the descriptions and a value). It
primes a Decoder by feeding it those bytes. To encode, a primed Encoder encodes the value, and what crosses is only
what follows the type ID. To decode, a primed Decoder is fed a message made of a length, this process's type ID and
those bytes. A type that holds an interface anywhere is always encoded with a new Encoder and decoded with a new
Decoder, descriptions included. So is a value whose encoding by a primed Encoder was anything else than exactly one
message with the expected type ID, which is checked every time.

What Append produces, after the flag byte:

	flagPrimed  4 bytes shape (little endian), the value as a primed Encoder wrote it, after the type ID
	flagSelf    everything a new Encoder wrote: descriptions and the value
	flagRaw     the bytes of a []byte, which needs no gob at all

A value of an empty struct, such as struct{}, is no bytes at all: gob refuses those types, but they are the natural way to
write a function without an input or output.

The shape is a hash of how gob sees the type (shape()). The decoding process checks it, as a primed Decoder only knows
its own type, and would decode the bytes of a type of another shape to nonsense where gob, which has the description,
returns an error.
*/

const (
	flagPrimed byte = 1
	flagSelf   byte = 2
	flagRaw    byte = 3

	// shapeLen is the length of the shape after flagPrimed.
	shapeLen = 4
	// primedHead is the length of what comes before the value with flagPrimed.
	primedHead = 1 + shapeLen

	// keepMax is the largest message after which an Encoder or Decoder goes back to its pool. An Encoder keeps a buffer
	// as large as the largest message it wrote, and a Decoder the last message it read.
	keepMax = sizes.MiB
)

var (
	bytesType = reflect.TypeFor[[]byte]()
	// marshalers are the interfaces with which a type encodes itself in gob. gob checks them in this order.
	marshalers = []reflect.Type{
		reflect.TypeFor[gob.GobEncoder](),
		reflect.TypeFor[encoding.BinaryMarshaler](),
		reflect.TypeFor[encoding.TextMarshaler](),
	}
)

// appendGob implements Gob.Append.
func appendGob(dst []byte, v any) ([]byte, error) {
	t := reflect.TypeOf(v)
	switch {
	case t == nil:
		return dst, fmt.Errorf("gob: cannot encode nil value")
	case isEmptyStruct(t):
		return dst, nil
	case t == bytesType:
		dst = append(dst, flagRaw)
		return append(dst, v.([]byte)...), nil
	case t.Kind() == reflect.Pointer && reflect.ValueOf(v).IsNil():
		// gob panics on these.
		return dst, fmt.Errorf("gob: cannot encode nil pointer of type %s", t)
	}

	k := kindOf(t)
	if k.self {
		return appendSelf(dst, v)
	}
	e := k.encoders.Get(context.Background())
	if e == nil {
		return appendSelf(dst, v)
	}
	e.out.reset()
	if err := e.enc.Encode(v); err != nil {
		return dst, err // The state of e is not known, so it is dropped.
	}
	body, start, ok := e.out.value(k.id)
	if !ok {
		// Unexpected type descriptions: e is dropped, as it described something that primed Decoders do not know.
		return appendSelf(dst, v)
	}
	if len(body) > keepMax {
		// e is dropped, so its buffer can become the result without a copy. The bytes in front of the value are its
		// length and type ID, which are not needed anymore.
		if len(dst) == 0 && start >= primedHead {
			out := e.out.p[start-primedHead:]
			putPrimedHead(out, k.shape)
			return out, nil
		}
	}
	dst = appendPrimedHead(dst, k.shape)
	dst = append(dst, body...)
	if len(body) <= keepMax {
		k.encoders.Put(context.Background(), e)
	}
	return dst, nil
}

func appendPrimedHead(dst []byte, shape uint32) []byte {
	dst = append(dst, flagPrimed)
	return binary.LittleEndian.AppendUint32(dst, shape)
}

func putPrimedHead(b []byte, shape uint32) {
	b[0] = flagPrimed
	binary.LittleEndian.PutUint32(b[1:primedHead], shape)
}

// appendSelf appends v with the descriptions of its types, from a new Encoder.
func appendSelf(dst []byte, v any) ([]byte, error) {
	buf := bytes.NewBuffer(append(dst, flagSelf))
	if err := gob.NewEncoder(buf).Encode(v); err != nil {
		return dst, err
	}
	return buf.Bytes(), nil
}

// unmarshalGob implements Gob.Unmarshal.
func unmarshalGob(b []byte, v any) error {
	t := reflect.TypeOf(v)
	if t == nil || t.Kind() != reflect.Pointer || reflect.ValueOf(v).IsNil() {
		return fmt.Errorf("gob: attempt to decode into %T, which is not a non-nil pointer", v)
	}
	if isEmptyStruct(t.Elem()) {
		return nil
	}
	if len(b) == 0 {
		return fmt.Errorf("gob: no data to decode into %s: %w", t.Elem(), io.ErrUnexpectedEOF)
	}

	switch b[0] {
	case flagRaw:
		ev := reflect.ValueOf(v).Elem()
		if ev.Kind() != reflect.Slice || ev.Type().Elem().Kind() != reflect.Uint8 {
			return fmt.Errorf("gob: cannot decode a []byte into %s", ev.Type())
		}
		// gob reuses the array of the destination if it is large enough, and leaves a nil one nil for no bytes.
		ev.SetBytes(append(ev.Bytes()[:0], b[1:]...))
		return nil
	case flagSelf:
		in := &feed{}
		in.reset(nil, b[1:])
		return gob.NewDecoder(in).Decode(v)
	case flagPrimed:
		return unmarshalPrimed(b, t.Elem(), v)
	}
	return fmt.Errorf("gob: the data was not encoded by codec.Gob (flag %d)", b[0])
}

func unmarshalPrimed(b []byte, t reflect.Type, v any) error {
	if len(b) < primedHead {
		return fmt.Errorf("gob: no data to decode into %s: %w", t, io.ErrUnexpectedEOF)
	}
	k := kindOf(t)
	if shape := binary.LittleEndian.Uint32(b[1:primedHead]); k.self || shape != k.shape {
		return fmt.Errorf("gob: cannot decode into %s, the value was encoded from a type of another shape", t)
	}
	d := k.decoders.Get(context.Background())
	if d == nil {
		return fmt.Errorf("gob: could not prepare a decoder for %s", t)
	}
	body := b[primedHead:]
	d.in.resetMessage(k.id, body)
	if err := d.dec.Decode(v); err != nil {
		return err // The state of d is not known, so it is dropped.
	}
	if len(body) <= keepMax {
		k.decoders.Put(context.Background(), d)
	}
	return nil
}

// isEmptyStruct reports if t is a struct without fields, like struct{}. Gob refuses these, but they are the natural way
// to write a function that has no input or output.
func isEmptyStruct(t reflect.Type) bool {
	return t != nil && t.Kind() == reflect.Struct && t.NumField() == 0
}

// kind holds what is needed to encode and decode values of one type without descriptions.
type kind struct {
	// self is true if values of the type are always encoded with their descriptions. Nothing below is set then.
	self bool
	// shape identifies how gob sees the type, see shape().
	shape uint32
	// prime is what an Encoder wrote for the zero value of the type: the descriptions and the value.
	prime []byte
	// id is the ID of the type in this process, which a value message starts with.
	id int64

	encoders *sync.Pool[*encoder] // Gives nil if priming failed, which it did not for the first one.
	decoders *sync.Pool[*decoder] // Same.
}

// kinds holds a *kind per reflect.Type.
var kinds sync.Map

// kindOf returns the kind of t, which is made the first time it is asked for.
func kindOf(t reflect.Type) *kind {
	if k, ok := kinds.Load(t); ok {
		return k.(*kind)
	}
	k, _ := kinds.LoadOrStore(t, newKind(t))
	return k.(*kind)
}

// newKind primes an Encoder and a Decoder for t. If any of that fails, values of t take the self-contained path, which
// then reports whatever error encoding them has.
func newKind(t reflect.Type) *kind {
	if hasInterface(t) {
		return &kind{self: true}
	}
	return prime(t)
}

// prime primes an Encoder and a Decoder for t, which must not hold interfaces, see newKind().
func prime(t reflect.Type) *kind {
	k := &kind{shape: shape(t)}

	e := &encoder{}
	e.out.priming = true
	e.enc = gob.NewEncoder(&e.out)
	if err := e.enc.Encode(zero(t).Interface()); err != nil {
		return &kind{self: true}
	}
	k.prime = e.out.all
	e.out.priming, e.out.all = false, nil
	id, ok := lastID(k.prime)
	if !ok {
		return &kind{self: true}
	}
	k.id = id
	d, err := k.newDecoder(t)
	if err != nil {
		return &kind{self: true}
	}

	ctx := context.Background()
	k.encoders = sync.NewPool(ctx, "codec.gob.encoders", func() *encoder { return k.newEncoder(t) })
	k.decoders = sync.NewPool(
		ctx,
		"codec.gob.decoders",
		func() *decoder {
			d, err := k.newDecoder(t)
			if err != nil {
				return nil
			}
			return d
		},
	)
	k.encoders.Put(ctx, e)
	k.decoders.Put(ctx, d)
	return k
}

// newEncoder returns a primed Encoder, or nil if priming failed.
func (k *kind) newEncoder(t reflect.Type) *encoder {
	e := &encoder{}
	e.enc = gob.NewEncoder(&e.out)
	if err := e.enc.Encode(zero(t).Interface()); err != nil {
		return nil
	}
	return e
}

// newDecoder returns a Decoder primed with k.prime.
func (k *kind) newDecoder(t reflect.Type) (*decoder, error) {
	d := &decoder{}
	d.in.reset(nil, k.prime)
	d.dec = gob.NewDecoder(&d.in)
	if err := d.dec.Decode(reflect.New(t).Interface()); err != nil {
		return nil, err
	}
	if d.in.Len() != 0 {
		return nil, fmt.Errorf("gob: priming a decoder for %s left %d bytes", t, d.in.Len())
	}
	return d, nil
}

// zero returns the zero value of t, except that pointers point to the zero value of what they point to: gob cannot
// encode a nil pointer at the top.
func zero(t reflect.Type) reflect.Value {
	if t.Kind() != reflect.Pointer {
		return reflect.New(t).Elem()
	}
	p := reflect.New(t.Elem())
	p.Elem().Set(zero(t.Elem()))
	return p
}

// encoder is a primed gob.Encoder and what it writes to. Used by one goroutine at a time.
type encoder struct {
	enc *gob.Encoder
	out capture
}

// capture is the writer of an encoder. While priming it keeps a copy of everything. Otherwise it keeps the last
// message, which belongs to the Encoder: the Encoder overwrites its length once Write returns and reuses all of it for
// the next message.
type capture struct {
	priming bool
	all     []byte // Everything written while priming.

	writes int    // Messages written since reset().
	p      []byte // The last message.
	// lenLen and msgLen are the length of the length of p and the length itself, read before the Encoder overwrote them.
	lenLen, msgLen int
}

// Write implements io.Writer.
func (c *capture) Write(p []byte) (int, error) {
	if c.priming {
		c.all = append(c.all, p...)
		return len(p), nil
	}
	c.writes++
	c.p = p
	n, l, ok := gobUint(p)
	if !ok || n > uint64(len(p)) {
		c.lenLen, c.msgLen = 0, -1
		return len(p), nil
	}
	c.lenLen, c.msgLen = l, int(n)
	return len(p), nil
}

func (c *capture) reset() {
	c.writes, c.p, c.lenLen, c.msgLen = 0, nil, 0, 0
}

// value returns the value that was encoded, after its type ID, and where it starts in c.p. ok is false unless exactly one
// message of a value of type id was written.
func (c *capture) value(id int64) (body []byte, start int, ok bool) {
	if c.writes != 1 || c.msgLen < 0 || c.lenLen+c.msgLen != len(c.p) {
		return nil, 0, false
	}
	got, l, ok := gobInt(c.p[c.lenLen:])
	if !ok || got != id {
		return nil, 0, false
	}
	start = c.lenLen + l
	return c.p[start:], start, true
}

// decoder is a primed gob.Decoder and what it reads from. Used by one goroutine at a time.
type decoder struct {
	dec *gob.Decoder
	in  feed
}

// feed is what a Decoder reads from: a few bytes made here, then a body. It is an io.ByteReader, so that the Decoder
// does not wrap it in a bufio.Reader, which would read ahead.
type feed struct {
	scratch [2 * (1 + 8)]byte // A message length and a type ID, each at most 9 bytes in gob.
	head    []byte
	body    []byte
}

// reset makes f read head and then body.
func (f *feed) reset(head, body []byte) {
	f.head, f.body = head, body
}

// resetMessage makes f read a gob message of a value of type id, whose encoding is body.
func (f *feed) resetMessage(id int64, body []byte) {
	idBytes := appendGobInt(f.scratch[9:9], id)
	head := appendGobUint(f.scratch[:0], uint64(len(idBytes)+len(body)))
	head = append(head, idBytes...) // head is at most 9 bytes long, so this copies within scratch.
	f.reset(head, body)
}

// Len returns how many bytes are left.
func (f *feed) Len() int {
	return len(f.head) + len(f.body)
}

// Read implements io.Reader.
func (f *feed) Read(p []byte) (int, error) {
	if len(f.head) > 0 {
		n := copy(p, f.head)
		f.head = f.head[n:]
		return n, nil
	}
	if len(f.body) == 0 {
		return 0, io.EOF
	}
	n := copy(p, f.body)
	f.body = f.body[n:]
	return n, nil
}

// ReadByte implements io.ByteReader.
func (f *feed) ReadByte() (byte, error) {
	var b [1]byte
	if _, err := f.Read(b[:]); err != nil {
		return 0, err
	}
	return b[0], nil
}

// appendGobUint appends x as gob encodes an unsigned integer: one byte below 128, otherwise the negated count of bytes
// followed by that many bytes, big endian (encoding/gob encode.go encodeUint).
func appendGobUint(b []byte, x uint64) []byte {
	if x < 0x80 {
		return append(b, byte(x))
	}
	n := 8 - bits.LeadingZeros64(x)/8
	b = append(b, byte(-n))
	for i := n - 1; i >= 0; i-- {
		b = append(b, byte(x>>(8*i)))
	}
	return b
}

// appendGobInt appends i as gob encodes a signed integer (encode.go encodeInt).
func appendGobInt(b []byte, i int64) []byte {
	x := uint64(i) << 1
	if i < 0 {
		x = uint64(^i<<1) | 1
	}
	return appendGobUint(b, x)
}

// gobUint reads an unsigned integer that appendGobUint wrote, and returns how many bytes it took.
func gobUint(b []byte) (x uint64, n int, ok bool) {
	if len(b) == 0 {
		return 0, 0, false
	}
	if b[0] < 0x80 {
		return uint64(b[0]), 1, true
	}
	n = int(-int8(b[0]))
	if n > 8 || len(b) < 1+n {
		return 0, 0, false
	}
	for _, c := range b[1 : 1+n] {
		x = x<<8 | uint64(c)
	}
	return x, 1 + n, true
}

// gobInt reads a signed integer that appendGobInt wrote (decoder.go toInt).
func gobInt(b []byte) (i int64, n int, ok bool) {
	x, n, ok := gobUint(b)
	if !ok {
		return 0, 0, false
	}
	i = int64(x >> 1)
	if x&1 != 0 {
		i = ^i
	}
	return i, n, true
}

// lastID returns the type ID of the last message in b, which must be a sequence of whole messages.
func lastID(b []byte) (int64, bool) {
	var last []byte
	for len(b) > 0 {
		n, l, ok := gobUint(b)
		if !ok || uint64(len(b)-l) < n {
			return 0, false
		}
		last = b[l : l+int(n)]
		b = b[l+int(n):]
	}
	id, _, ok := gobInt(last)
	return id, ok && id >= 0
}

// marshals reports if gob encodes t with one of its methods.
func marshals(t reflect.Type) bool {
	for _, m := range marshalers {
		if t.Implements(m) || reflect.PointerTo(t).Implements(m) {
			return true
		}
	}
	return false
}

// hasInterface reports if a value of t can hold an interface value that gob encodes: t is an interface, or has one in
// an exported field, an element, a key, or behind a pointer. What gob does not look into is skipped: types that encode
// themselves, unexported fields, and fields that are channels or functions.
func hasInterface(t reflect.Type) bool {
	return walkInterface(t, map[reflect.Type]bool{})
}

func walkInterface(t reflect.Type, seen map[reflect.Type]bool) bool {
	if seen[t] {
		return false
	}
	seen[t] = true
	if marshals(t) {
		return false
	}
	switch t.Kind() {
	case reflect.Interface:
		return true
	case reflect.Pointer, reflect.Slice, reflect.Array:
		return walkInterface(t.Elem(), seen)
	case reflect.Map:
		return walkInterface(t.Key(), seen) || walkInterface(t.Elem(), seen)
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if f.IsExported() && walkInterface(f.Type, seen) {
				return true
			}
		}
	}
	return false
}

// shape returns a hash of t as gob sees it: pointers do not count, the names of types do not count, integers of any
// size are one kind (as are unsigned integers, floats and complex numbers), and only exported fields that are not
// channels or functions count, by name and in their order. Types that encode themselves are opaque. Two types of the
// same shape encode their values to the same bytes.
func shape(t reflect.Type) uint32 {
	h := fnv.New32a()
	writeShape(h, t, map[reflect.Type]int{})
	return h.Sum32()
}

func writeShape(w io.Writer, t reflect.Type, seen map[reflect.Type]int) {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if at, ok := seen[t]; ok {
		io.WriteString(w, "@"+strconv.Itoa(at)) // A recursive type.
		return
	}
	seen[t] = len(seen)
	if marshals(t) {
		io.WriteString(w, "M")
		return
	}

	switch t.Kind() {
	case reflect.Bool:
		io.WriteString(w, "b")
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		io.WriteString(w, "i")
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		io.WriteString(w, "u")
	case reflect.Float32, reflect.Float64:
		io.WriteString(w, "f")
	case reflect.Complex64, reflect.Complex128:
		io.WriteString(w, "c")
	case reflect.String:
		io.WriteString(w, "s")
	case reflect.Interface:
		io.WriteString(w, "I")
	case reflect.Slice:
		io.WriteString(w, "[]")
		writeShape(w, t.Elem(), seen)
	case reflect.Array:
		io.WriteString(w, "["+strconv.Itoa(t.Len())+"]")
		writeShape(w, t.Elem(), seen)
	case reflect.Map:
		io.WriteString(w, "map[")
		writeShape(w, t.Key(), seen)
		io.WriteString(w, "]")
		writeShape(w, t.Elem(), seen)
	case reflect.Struct:
		io.WriteString(w, "{")
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if !f.IsExported() || f.Type.Kind() == reflect.Chan || f.Type.Kind() == reflect.Func {
				continue
			}
			io.WriteString(w, f.Name+":")
			writeShape(w, f.Type, seen)
			io.WriteString(w, ";")
		}
		io.WriteString(w, "}")
	default:
		io.WriteString(w, "?"+t.Kind().String())
	}
}
