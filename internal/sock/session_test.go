package sock

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/gostdlib/base/values/sizes"
	"github.com/johnsiilver/goproc/internal/wire"
)

func TestFinish(t *testing.T) {
	t.Parallel()

	const timeout = 5 * time.Second
	ctx := t.Context()
	a, b := net.Pipe()
	t.Cleanup(func() { a.Close(); b.Close() })

	client, err := newSession(ctx, a, true)
	if err != nil {
		t.Fatal(err)
	}
	server, err := newSession(ctx, b, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close(); server.Close() })

	out, err := client.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	in, err := server.Accept()
	if err != nil {
		t.Fatal(err)
	}
	if err := out.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte{0xab}, 64*sizes.KiB)
	if err := out.Send(wire.Item{Payload: want}); err != nil {
		t.Fatal(err)
	}

	Finish([]*wire.Conn{out}, timeout)
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-server.Done():
	case <-time.After(timeout):
		t.Fatal("peer session did not shut down after the connection closed")
	}

	got, err := in.Recv[wire.Item]()
	if err != nil {
		t.Fatal(err)
	}
	defer got.Release()
	if !bytes.Equal(got.Payload, want) {
		t.Fatalf("received payload differs from the %d bytes sent", len(want))
	}
	if _, err := in.Recv[wire.Item](); !errors.Is(err, io.EOF) {
		t.Fatalf("after the last message: got %v, want EOF", err)
	}
}
