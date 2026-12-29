package codec

import (
	"reflect"
	"strings"
	"testing"
)

// upperCodec handles strings only, which it stores in upper case, and keeps the buffer it decodes from.
type upperCodec struct{}

func (upperCodec) Handles(t reflect.Type) bool { return t == reflect.TypeFor[string]() }

func (upperCodec) Append(dst []byte, v any) ([]byte, error) {
	return append(dst, strings.ToUpper(v.(string))...), nil
}

func (upperCodec) Unmarshal(b []byte, v any) error {
	*v.(*string) = string(b)
	return nil
}

func (upperCodec) UnmarshalRetained(b []byte, v any) (bool, error) {
	*v.(*string) = "retained:" + string(b)
	return true, nil
}

// panicRetainer panics while decoding in place.
type panicRetainer struct{ upperCodec }

func (panicRetainer) UnmarshalRetained([]byte, any) (bool, error) { panic("boom") }

func TestEither(t *testing.T) {
	type mixed = Either[upperCodec, Gob]

	b, err := mixed{}.Append(nil, "abc")
	if err != nil || string(b) != "ABC" {
		t.Fatalf("Append(string): got (%q, %v), want the first codec's encoding", b, err)
	}
	var s string
	if retained, err := (mixed{}).UnmarshalRetained(b, &s); err != nil || !retained || s != "retained:ABC" {
		t.Errorf("UnmarshalRetained(string): got (%t, %v, %q), want the first codec to keep the buffer", retained, err, s)
	}

	b, err = mixed{}.Append(nil, 42)
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if retained, err := (mixed{}).UnmarshalRetained(b, &n); err != nil || retained || n != 42 {
		t.Errorf("UnmarshalRetained(int): got (%t, %v, %d), want gob to decode it without keeping the buffer", retained, err, n)
	}

	// A first codec that does not implement Handler is never selected.
	type plain = Either[Gob, upperCodec]
	b, err = plain{}.Append(nil, "abc")
	if err != nil || string(b) != "ABC" {
		t.Errorf("Either without a Handler: got (%q, %v), want the second codec's encoding", b, err)
	}
}

func TestUnmarshalRetainedRecoversPanic(t *testing.T) {
	var s string
	retained, err := UnmarshalRetained(panicRetainer{}, []byte("x"), &s)
	if err == nil || !retained || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("UnmarshalRetained with a panicking codec: got (%t, %v), want an error and the buffer counted as kept", retained, err)
	}
}
