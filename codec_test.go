package goproc

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/gostdlib/base/context"
	"github.com/kylelemons/godebug/pretty"
)

// jsonPrefix starts everything jsonCodec encodes, so that something encoded with another codec cannot be decoded.
const jsonPrefix = "json:"

// jsonCodec encodes with encoding/json. Its zero value works, so it can be used with WithCodec().
type jsonCodec struct{}

func (jsonCodec) Append(dst []byte, v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return dst, err
	}
	dst = append(dst, jsonPrefix...)
	return append(dst, b...), nil
}

func (jsonCodec) Unmarshal(b []byte, v any) error {
	rest, ok := bytes.CutPrefix(b, []byte(jsonPrefix))
	if !ok {
		return fmt.Errorf("not encoded by jsonCodec")
	}
	return json.Unmarshal(rest, v)
}

// tagCodec has configuration, which other processes would not have. It cannot be used with WithCodec().
type tagCodec struct {
	jsonCodec

	Tag string
}

func TestCodec(t *testing.T) {
	t.Parallel()

	isolated, _ := newRuntime(t, WithCodec(jsonCodec{}))
	shared, _ := newRuntime(t, WithCodec(jsonCodec{}), WithShared(2))

	for mode, ctx := range map[string]context.Context{"isolated": isolated, "shared": shared} {
		if r := <-Go(ctx, doubleFn, 21); r.Err != nil || r.V != 42 {
			t.Errorf("TestCodec(%s): Go(): got (%d, %v), want (42, nil)", mode, r.V, r.Err)
		}

		// The process sends its reply itself, so this also checks that it uses the codec.
		pid, err := Spawn(ctx, workerFn, "")
		if err != nil {
			t.Errorf("TestCodec(%s): Spawn(): got err == %s, want err == nil", mode, err)
			continue
		}
		if err := pid.Send(ctx, command{Append: 5}); err != nil {
			t.Errorf("TestCodec(%s): Send(): got err == %s, want err == nil", mode, err)
		}
		r := <-pid.Ask(ctx, list)
		if r.Err != nil {
			t.Errorf("TestCodec(%s): Ask(): got err == %s, want err == nil", mode, r.Err)
			continue
		}
		if diff := pretty.Compare([]int{5}, r.V); diff != "" {
			t.Errorf("TestCodec(%s): Ask(): -want/+got:\n%s", mode, diff)
		}
	}
}
