package protobuf_test

import (
	"os"
	"reflect"
	"testing"

	"github.com/gostdlib/base/context"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/johnsiilver/goproc"
	"github.com/johnsiilver/goproc/codec"
	"github.com/johnsiilver/goproc/codec/protobuf"
)

func TestMain(m *testing.M) {
	goproc.Main()
	os.Exit(m.Run())
}

type mixed = codec.Either[protobuf.Codec, codec.Gob]

func TestRoundTrip(t *testing.T) {
	s, err := structpb.NewStruct(map[string]any{"name": "goproc", "n": 3.0, "tags": []any{"a", "b"}})
	if err != nil {
		t.Fatal(err)
	}
	for name, in := range map[string]proto.Message{
		"message": s,
		"empty":   &structpb.Struct{},
		"nil":     (*structpb.Struct)(nil),
	} {
		b, err := mixed{}.Append(nil, in)
		if err != nil {
			t.Fatalf("TestRoundTrip(%s): Append(): got err == %s, want err == nil", name, err)
		}
		out := &structpb.Struct{Fields: map[string]*structpb.Value{"stale": structpb.NewNullValue()}}
		if err := (mixed{}).Unmarshal(b, &out); err != nil {
			t.Fatalf("TestRoundTrip(%s): Unmarshal(): got err == %s, want err == nil", name, err)
		}
		if (out == nil) != (in.(*structpb.Struct) == nil) || !proto.Equal(in, out) {
			t.Errorf("TestRoundTrip(%s): got %v, want %v", name, out, in)
		}
	}
}

func TestRejects(t *testing.T) {
	for name, b := range map[string][]byte{"empty": nil, "unknown prefix": {9}, "bad message": {1, 0xff}} {
		var out *structpb.Struct
		if err := (protobuf.Codec{}).Unmarshal(b, &out); err == nil {
			t.Errorf("TestRejects(%s): got err == nil, want an error", name)
		}
	}
	if _, err := (protobuf.Codec{}).Append(nil, 3); err == nil {
		t.Errorf("TestRejects(Append(int)): got err == nil, want an error")
	}
}

// greet runs in another process, which decodes its input and encodes its output with protobuf.Codec.
func greet(ctx context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
	return wrapperspb.String("hello " + in.GetValue()), nil
}

// count runs in another process, where Gob still encodes ints.
func count(ctx context.Context, in []string) (int, error) { return len(in), nil }

func TestCrossProcess(t *testing.T) {
	ctx := context.Attach(t.Context())
	r, err := goproc.New(ctx, goproc.WithCodec(mixed{}))
	if err != nil {
		t.Fatalf("New(): got err == %s, want err == nil", err)
	}
	defer r.Close(context.Background())
	ctx = goproc.Attach(ctx, r)

	if res := <-goproc.Go(ctx, greet, wrapperspb.String("world")); res.Err != nil || res.V.GetValue() != "hello world" {
		t.Errorf("Go(greet): got (%v, %v), want (hello world, nil)", res.V, res.Err)
	}
	if res := <-goproc.Go(ctx, count, []string{"a", "b"}); res.Err != nil || res.V != 2 {
		t.Errorf("Go(count): got (%d, %v), want (2, nil)", res.V, res.Err)
	}
}

// embedding is a struct that embeds a message, which makes it implement proto.Message, but encoding it as one would
// lose its other fields.
type embedding struct {
	*wrapperspb.StringValue
	Extra int
}

// TestHandlesOnlyMessages checks that Handles claims generated messages, and not types that only implement
// proto.Message by embedding one, which gob is to encode.
func TestHandlesOnlyMessages(t *testing.T) {
	if !(protobuf.Codec{}).Handles(reflect.TypeFor[*wrapperspb.StringValue]()) {
		t.Errorf("Handles(*wrapperspb.StringValue): got false, want true")
	}
	if (protobuf.Codec{}).Handles(reflect.TypeFor[*embedding]()) {
		t.Errorf("Handles(*embedding): got true, want false")
	}
}
