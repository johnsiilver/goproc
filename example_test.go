package goproc_test

import (
	"fmt"
	"strings"

	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/goproc"
)

func shout(ctx context.Context, s string) (string, error) {
	return strings.ToUpper(s) + "!", nil
}

// The program must have called goproc.Main() first. This has no Output comment, because base logs to stdout.
func ExampleGo() {
	ctx := context.Background()
	rt, err := goproc.New(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer rt.Close(ctx)
	ctx = goproc.Attach(ctx, rt)

	resp := <-goproc.Go(ctx, shout, "hello from another process")
	if resp.Err != nil {
		fmt.Println(resp.Err)
		return
	}
	fmt.Println(resp.V) // HELLO FROM ANOTHER PROCESS!
}

// upper is a codec.Codec that stores strings in upper case. A codec appends to the buffer it is given and must not keep
// it, nor the bytes it decodes from.
type upper struct{}

func (upper) Append(dst []byte, v any) ([]byte, error) {
	s, ok := v.(string)
	if !ok {
		return dst, fmt.Errorf("upper: cannot encode %T", v)
	}
	return append(dst, strings.ToUpper(s)...), nil
}

func (upper) Unmarshal(b []byte, v any) error {
	p, ok := v.(*string)
	if !ok {
		return fmt.Errorf("upper: cannot decode into %T", v)
	}
	*p = string(b) // Copies b, which goproc reuses.
	return nil
}

// echo returns its input.
func echo(ctx context.Context, s string) (string, error) {
	return s, nil
}

// A Runtime can encode with another codec. Other processes use its zero value, so it must not need any setup.
func ExampleWithCodec() {
	ctx := context.Background()
	rt, err := goproc.New(ctx, goproc.WithCodec(upper{}))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer rt.Close(ctx)
	ctx = goproc.Attach(ctx, rt)

	resp := <-goproc.Go(ctx, echo, "encoded in upper case")
	if resp.Err != nil {
		fmt.Println(resp.Err)
		return
	}
	fmt.Println(resp.V) // ENCODED IN UPPER CASE
}
