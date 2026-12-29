// Package protobuf is a goproc codec for protocol buffer messages. Use it with codec.Either to encode messages with it
// and everything else with another codec:
//
//	goproc.New(ctx, goproc.WithCodec(codec.Either[protobuf.Codec, codec.Gob]{}))
//
// It is a separate module, so that goproc does not depend on protocol buffers.
package protobuf

import (
	"fmt"
	"reflect"

	"google.golang.org/protobuf/proto"
)

// Codec encodes values whose type implements proto.Message, which are pointers to generated message structs. A nil
// message stays nil. It implements codec.Handler.
type Codec struct{}

var messageType = reflect.TypeFor[proto.Message]()

// Prefixes that tell a nil message from an empty one, as both encode to nothing.
const (
	isNil byte = iota
	isMessage
)

// Handles reports if t is a protocol buffer message. A type that only implements proto.Message by embedding one is not:
// encoding it as one would lose its other fields.
func (Codec) Handles(t reflect.Type) (ok bool) {
	if t == nil || t.Kind() != reflect.Pointer || !t.Implements(messageType) {
		return false
	}
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	m := reflect.New(t.Elem()).Interface().(proto.Message)
	return reflect.TypeOf(m.ProtoReflect().Interface()) == t
}

// Append implements codec.Codec.
func (Codec) Append(dst []byte, v any) ([]byte, error) {
	m, ok := v.(proto.Message)
	if !ok {
		return dst, fmt.Errorf("protobuf.Codec: %T is not a proto.Message", v)
	}
	if reflect.ValueOf(m).IsNil() {
		return append(dst, isNil), nil
	}
	return proto.MarshalOptions{Deterministic: true}.MarshalAppend(append(dst, isMessage), m)
}

// Unmarshal implements codec.Codec. v is a pointer to a message, which it sets to a new message.
func (c Codec) Unmarshal(b []byte, v any) error {
	p := reflect.ValueOf(v)
	if p.Kind() != reflect.Pointer || p.IsNil() || !c.Handles(p.Type().Elem()) {
		return fmt.Errorf("protobuf.Codec: cannot decode into %T, which is not a pointer to a proto.Message", v)
	}
	if len(b) == 0 {
		return fmt.Errorf("protobuf.Codec: empty encoding")
	}
	switch b[0] {
	case isNil:
		p.Elem().SetZero()
		return nil
	case isMessage:
		m := reflect.New(p.Type().Elem().Elem())
		if err := proto.Unmarshal(b[1:], m.Interface().(proto.Message)); err != nil {
			return fmt.Errorf("protobuf.Codec: %w", err)
		}
		p.Elem().Set(m)
		return nil
	default:
		return fmt.Errorf("protobuf.Codec: unknown prefix %d", b[0])
	}
}
