// Package codec defines how function arguments and results are encoded to cross a process boundary.
package codec

import (
	"fmt"
	"reflect"
	"runtime/debug"
)

// Codec encodes and decodes values. Implementations must be safe for concurrent use.
//
// A Runtime uses one Codec for everything, see goproc.WithCodec(). Other processes make their own from the type of the
// Codec, so its zero value must be usable and is the only value that can be used. A pointer type does not work, as its
// zero value is nil. Both ends always run the same executable.
//
// goproc pools the buffers it gives to a Codec, so neither method may keep a buffer, or anything that shares its memory,
// after it returns. A Codec that also implements Retainer can keep the buffers it decodes from. goproc calls them with Append() and Unmarshal(), so a panic in either fails the value with an error
// instead of the process.
type Codec interface {
	// Append appends the encoding of v to dst and returns the extended buffer. Like the append built-in it may return a
	// new array, and the caller uses only the returned slice from then on. dst is usually empty, with room to spare.
	Append(dst []byte, v any) ([]byte, error)
	// Unmarshal decodes b, which Append made from a value of the same type in another process, into v, which is always a
	// non-nil pointer. b is reused once Unmarshal returns, so v must not refer to it.
	Unmarshal(b []byte, v any) error
}

// Append calls c.Append(). If that panics, as a codec or a method of v can, it returns dst and an error with the panic
// and its stack instead.
func Append(c Codec, dst []byte, v any) (b []byte, err error) {
	defer func() {
		if p := recover(); p != nil {
			b, err = dst, panicErr(c, "encoding", v, p)
		}
	}()
	return c.Append(dst, v)
}

// Unmarshal calls c.Unmarshal(). If that panics, as a codec or a method of v can, it returns an error with the panic and
// its stack instead. What v holds then is not known. A recover() cannot catch everything that ends a process, such as a
// stack overflow or running out of memory, so a codec must check what it decodes against those itself, as Gob does.
func Unmarshal(c Codec, b []byte, v any) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = panicErr(c, "decoding", v, p)
		}
	}()
	return c.Unmarshal(b, v)
}

func panicErr(c Codec, what string, v, p any) error {
	if err, ok := p.(error); ok {
		return fmt.Errorf("codec %T panicked %s %T: %w\n\n%s", c, what, v, err, debug.Stack())
	}
	return fmt.Errorf("codec %T panicked %s %T: %v\n\n%s", c, what, v, p, debug.Stack())
}

// Gob is a Codec that uses encoding/gob. It needs no setup, but has gob's semantics: unexported struct fields are not
// sent, and concrete types held in interface values must be registered with gob.Register() in a package init.
//
// As both processes run the same executable, a value usually goes without the description of its type that gob puts in
// front of the first value of a type on a stream. Each process primes the codec for a type by encoding its zero value
// to get the description; the zero value is not decoded. A type that holds an interface anywhere is
// sent with its description, as what an interface holds is only known per value. Unmarshal returns an error, instead of
// decoding to nonsense, if the value was encoded from a type of another shape: a different struct field order, field
// set or kind of field. gob would decode some of those.
//
// Unmarshal checks a value before gob decodes it, as what another process sends could end this one in gob (see
// gobcheck.go): it refuses one nested more than 100,000 deep, that claims more elements than it has bytes, that describes
// more than 10,000 types, or that would take more than the larger of 64 MiB and 16 times its size to decode, which
// includes what gob builds from the descriptions of its types. For a value in an interface, it finds the type registered
// for it by having gob decode an empty value of that name. If that fails for a slice, array or map, such as an array of
// values that decode themselves from no bytes only with an error, a value of it whose elements are structs is refused,
// as their size is not known; so are, inside structs of types that are not known, interfaces that are nil or that hold
// a type first described there.
type Gob struct{}

// Append implements Codec.
func (Gob) Append(dst []byte, v any) ([]byte, error) {
	return appendGob(dst, v)
}

// Unmarshal implements Codec.
func (Gob) Unmarshal(b []byte, v any) error {
	return unmarshalGob(b, v)
}

// Retainer is a Codec that can decode without copying, such as one for Cap'n Proto or FlatBuffers, whose decoded
// values read the encoded bytes in place. goproc calls UnmarshalRetained instead of Unmarshal to decode what it
// received from another process.
type Retainer interface {
	Codec
	// UnmarshalRetained decodes b into v, like Unmarshal, and reports if it kept b. If it did, b is the codec's from
	// then on: goproc does not reuse or change it, so v may refer to it for as long as v is in use. If it did not, goproc
	// reuses b once this returns, as it does after Unmarshal.
	UnmarshalRetained(b []byte, v any) (retained bool, err error)
}

// UnmarshalRetained calls c.UnmarshalRetained(). If that panics, it returns an error with the panic and its stack
// instead, and reports that b was kept, as the codec may have kept it before it panicked.
func UnmarshalRetained(c Retainer, b []byte, v any) (retained bool, err error) {
	defer func() {
		if p := recover(); p != nil {
			retained, err = true, panicErr(c, "decoding", v, p)
		}
	}()
	return c.UnmarshalRetained(b, v)
}

// Handler is a Codec that only handles some types, such as one for Protocol Buffers, which handles messages. Either uses
// it to pick a codec.
type Handler interface {
	Codec
	// Handles reports if the codec encodes and decodes values of type t. It must give the same answer in every process.
	Handles(t reflect.Type) bool
}

// Either is a Codec that uses First for the types it handles, and Second for all others. First must implement Handler;
// if it does not, Second is used for everything. A value is decoded with the codec that its type selects, which is
// the one that encoded it, as both ends use the same type. Like any codec, the zero values of First and Second must be
// usable. For example, Either[protobuf.Codec, Gob] encodes protocol buffer messages as such, and everything else with
// gob.
//
// If the selected codec is a Retainer, decoding goes through its UnmarshalRetained.
type Either[First, Second Codec] struct{}

// codec returns the codec for values of type t.
func (Either[First, Second]) codec(t reflect.Type) Codec {
	var first First
	if h, ok := any(first).(Handler); ok && t != nil && h.Handles(t) {
		return first
	}
	var second Second
	return second
}

// Append implements Codec.
func (e Either[First, Second]) Append(dst []byte, v any) ([]byte, error) {
	return e.codec(reflect.TypeOf(v)).Append(dst, v)
}

// Unmarshal implements Codec.
func (e Either[First, Second]) Unmarshal(b []byte, v any) error {
	return e.codec(elemOf(v)).Unmarshal(b, v)
}

// UnmarshalRetained implements Retainer.
func (e Either[First, Second]) UnmarshalRetained(b []byte, v any) (bool, error) {
	c := e.codec(elemOf(v))
	if r, ok := c.(Retainer); ok {
		return r.UnmarshalRetained(b, v)
	}
	return false, c.Unmarshal(b, v)
}

// elemOf returns the type that v points to, or nil if v is not a pointer.
func elemOf(v any) reflect.Type {
	t := reflect.TypeOf(v)
	if t == nil || t.Kind() != reflect.Pointer {
		return nil
	}
	return t.Elem()
}
