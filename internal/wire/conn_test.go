package wire_test

import (
	"bytes"
	"net"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/goproc/internal/sock"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
	splat "github.com/johnsiilver/splat"
)

// socketPair returns the two ends of a Unix socket pair, closed when the test ends.
func socketPair(t *testing.T) (a, b *net.UnixConn) {
	t.Helper()
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("socketPair: got err == %s, want err == nil", err)
	}
	var conns [2]*net.UnixConn
	for i, fd := range fds {
		f := os.NewFile(uintptr(fd), "pair")
		c, err := net.FileConn(f)
		f.Close()
		if err != nil {
			t.Fatalf("socketPair: got err == %s, want err == nil", err)
		}
		conns[i] = c.(*net.UnixConn)
		t.Cleanup(func() { conns[i].Close() })
	}
	return conns[0], conns[1]
}

// unixStream is a wire.Stream on a plain connection: no vectored writes, no owned reads.
type unixStream struct {
	*net.UnixConn
}

// Reset implements wire.Stream.
func (s unixStream) Reset() error {
	return s.Close()
}

// plainPair returns two Conns on a plain connection.
func plainPair(t *testing.T) (a, b *wire.Conn) {
	t.Helper()
	ua, ub := socketPair(t)
	return wire.NewConn(unixStream{UnixConn: ua}), wire.NewConn(unixStream{UnixConn: ub})
}

// muxPair returns two Conns on a stream of a muxer session, which has vectored writes and owned reads.
func muxPair(t *testing.T) (a, b *wire.Conn) {
	t.Helper()
	ua, ub := socketPair(t)
	config := splat.DefaultConfig()
	config.EnableKeepAlive = false
	config.MaxMessageSize = 256 * sizes.KiB
	config.InitialStreamWindowSize = 16 * sizes.MiB
	config.MaxStreamWindowSize = 16 * sizes.MiB
	client, err := splat.Client(t.Context(), ua, config, nil)
	if err != nil {
		t.Fatalf("muxPair: got err == %s, want err == nil", err)
	}
	server, err := splat.Server(t.Context(), ub, config, nil)
	if err != nil {
		t.Fatalf("muxPair: got err == %s, want err == nil", err)
	}
	t.Cleanup(func() { client.Close(); server.Close() })

	sa, err := client.OpenStream(t.Context())
	if err != nil {
		t.Fatalf("muxPair: got err == %s, want err == nil", err)
	}
	sb, err := server.AcceptStream()
	if err != nil {
		t.Fatalf("muxPair: got err == %s, want err == nil", err)
	}
	return wire.NewConn(sock.Stream{Stream: sa}), wire.NewConn(sock.Stream{Stream: sb})
}

func data(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i * 13)
	}
	return b
}

// got is what a test received, with payloads as their length and whether they were as sent.
type got struct {
	Msg     any
	Len     int
	Payload bool
}

// item receives an Item and checks its payload against want.
func item(c *wire.Conn, want []byte) (got, error) {
	m, err := c.Recv[wire.Item]()
	if err != nil {
		return got{}, err
	}
	defer m.Release()
	return got{Len: len(m.Payload), Payload: bytes.Equal(m.Payload, want)}, nil
}

func TestConn(t *testing.T) {
	t.Parallel()

	small, vec, huge := data(64), data(64*sizes.KiB), data(2*sizes.MiB)
	open := wire.Open{Func: target.Target{Name: "f"}, Deadline: time.Unix(10, 0).UTC(), Nested: true}

	tests := []struct {
		name    string
		send    func(c *wire.Conn) error
		recv    func(c *wire.Conn) ([]got, error)
		want    []got
		wantErr bool
	}{
		{
			name: "Success: a message without a payload",
			send: func(c *wire.Conn) error { return c.Send(wire.Ack{Failed: true}) },
			recv: func(c *wire.Conn) ([]got, error) {
				a, err := c.Recv[wire.Ack]()
				return []got{{Msg: a}}, err
			},
			want: []got{{Msg: wire.Ack{Failed: true}}},
		},
		{
			name: "Success: a small payload goes next to its header",
			send: func(c *wire.Conn) error { return c.Send(wire.Item{Payload: small}) },
			recv: func(c *wire.Conn) ([]got, error) {
				g, err := item(c, small)
				return []got{g}, err
			},
			want: []got{{Len: len(small), Payload: true}},
		},
		{
			name: "Success: a payload goes behind its header",
			send: func(c *wire.Conn) error { return c.Send(wire.Item{Payload: vec}) },
			recv: func(c *wire.Conn) ([]got, error) {
				g, err := item(c, vec)
				return []got{g}, err
			},
			want: []got{{Len: len(vec), Payload: true}},
		},
		{
			name: "Success: a payload larger than a pool keeps",
			send: func(c *wire.Conn) error { return c.Send(wire.Item{Payload: huge}) },
			recv: func(c *wire.Conn) ([]got, error) {
				g, err := item(c, huge)
				return []got{g}, err
			},
			want: []got{{Len: len(huge), Payload: true}},
		},
		{
			name: "Success: an empty payload",
			send: func(c *wire.Conn) error { return c.Send(wire.Item{}) },
			recv: func(c *wire.Conn) ([]got, error) {
				g, err := item(c, nil)
				return []got{g}, err
			},
			want: []got{{Payload: true}},
		},
		{
			name: "Success: queued messages go out with the next one, payloads too",
			send: func(c *wire.Conn) error {
				if err := c.Queue(wire.Hello{Role: wire.RoleSession}); err != nil {
					return err
				}
				if err := c.Queue(open); err != nil {
					return err
				}
				if err := c.Queue(wire.Item{Payload: vec}); err != nil {
					return err
				}
				return c.Send(wire.Item{Payload: small})
			},
			recv: func(c *wire.Conn) ([]got, error) {
				h, err := c.Recv[wire.Hello]()
				if err != nil {
					return nil, err
				}
				o, err := c.Recv[wire.Open]()
				if err != nil {
					return nil, err
				}
				first, err := item(c, vec)
				if err != nil {
					return nil, err
				}
				second, err := item(c, small)
				return []got{{Msg: h}, {Msg: o}, first, second}, err
			},
			want: []got{{Msg: wire.Hello{Role: wire.RoleSession}}, {Msg: open}, {Len: len(vec), Payload: true}, {Len: len(small), Payload: true}},
		},
		{
			name: "Success: Flush sends what was queued",
			send: func(c *wire.Conn) error {
				if err := c.Queue(wire.Hello{Role: wire.RoleWatch, NodeID: 3}); err != nil {
					return err
				}
				return c.Flush()
			},
			recv: func(c *wire.Conn) ([]got, error) {
				h, err := c.Recv[wire.Hello]()
				return []got{{Msg: h}}, err
			},
			want: []got{{Msg: wire.Hello{Role: wire.RoleWatch, NodeID: 3}}},
		},
		{
			name: "Error: a payload for a message that cannot carry one",
			send: func(c *wire.Conn) error { return c.Send(wire.Item{Payload: small}) },
			recv: func(c *wire.Conn) ([]got, error) {
				_, err := c.Recv[wire.Ack]()
				return nil, err
			},
			wantErr: true,
		},
		{
			name: "Error: the other side closed the stream",
			send: func(c *wire.Conn) error { return c.CloseWrite() },
			recv: func(c *wire.Conn) ([]got, error) {
				_, err := c.Recv[wire.Ack]()
				return nil, err
			},
			wantErr: true,
		},
	}

	pairs := []struct {
		name string
		make func(t *testing.T) (a, b *wire.Conn)
	}{
		{name: "plain", make: plainPair},
		{name: "mux", make: muxPair},
	}
	for _, pair := range pairs {
		for _, test := range tests {
			a, b := pair.make(t)
			b.SetDeadline(time.Now().Add(20 * time.Second))
			// The sender runs on its own, as a large message is only written while the other side reads.
			sent := make(chan error, 1)
			context.Pool(t.Context()).Default().Submit(t.Context(), func() { sent <- test.send(a) })

			g, err := test.recv(b)
			if sendErr := <-sent; sendErr != nil {
				t.Errorf("TestConn(%s, %s): send: got err == %s, want err == nil", pair.name, test.name, sendErr)
				continue
			}
			switch {
			case err == nil && test.wantErr:
				t.Errorf("TestConn(%s, %s): got err == nil, want err != nil", pair.name, test.name)
				continue
			case err != nil && !test.wantErr:
				t.Errorf("TestConn(%s, %s): got err == %s, want err == nil", pair.name, test.name, err)
				continue
			case err != nil:
				continue
			}
			if diff := pretty.Compare(test.want, g); diff != "" {
				t.Errorf("TestConn(%s, %s): -want/+got:\n%s", pair.name, test.name, diff)
			}
		}
	}
}
