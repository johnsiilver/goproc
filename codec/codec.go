// Package codec defines how function arguments and results are encoded to cross a process boundary.
package codec

// Codec encodes and decodes values. Implementations must be safe for concurrent use.
//
// A Runtime uses one Codec for everything, see goproc.WithCodec(). Other processes make their own from the type of the
// Codec, so its zero value must be usable and is the only value that can be used. A pointer type does not work, as its
// zero value is nil. Both ends always run the same executable.
//
// goproc pools the buffers it gives to a Codec, so neither method may keep a buffer, or anything that shares its memory,
// after it returns.
type Codec interface {
	// Append appends the encoding of v to dst and returns the extended buffer. Like the append built-in it may return a
	// new array, and the caller uses only the returned slice from then on. dst is usually empty, with room to spare.
	Append(dst []byte, v any) ([]byte, error)
	// Unmarshal decodes b, which Append made from a value of the same type in another process, into v, which is always a
	// non-nil pointer. b is reused once Unmarshal returns, so v must not refer to it.
	Unmarshal(b []byte, v any) error
}

// Gob is a Codec that uses encoding/gob. It needs no setup, but has gob's semantics: unexported struct fields are not
// sent, and concrete types held in interface values must be registered with gob.Register() in a package init.
//
// As both processes run the same executable, a value usually goes without the description of its type that gob puts in
// front of the first value of a type on a stream. Each process describes every type to itself once, by encoding and
// decoding its zero value, and afterwards only the value itself crosses. A type that holds an interface anywhere is
// sent with its description, as what an interface holds is only known per value. Unmarshal returns an error, instead of
// decoding to nonsense, if the value was encoded from a type of another shape: a different struct field order, field
// set or kind of field. gob would decode some of those.
type Gob struct{}

// Append implements Codec.
func (Gob) Append(dst []byte, v any) ([]byte, error) {
	return appendGob(dst, v)
}

// Unmarshal implements Codec.
func (Gob) Unmarshal(b []byte, v any) error {
	return unmarshalGob(b, v)
}
