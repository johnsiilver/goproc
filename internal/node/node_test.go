package node

import (
	"net"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/wire"
)

// unixStream is a wire.Stream on one end of a socket pair.
type unixStream struct {
	*net.UnixConn
}

// Reset implements wire.Stream.
func (s unixStream) Reset() error {
	return s.Close()
}

// pair returns the two ends of a stream.
func pair(t *testing.T) (asker, node *wire.Conn) {
	t.Helper()

	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("pair: got err == %s, want err == nil", err)
	}
	var conns [2]*wire.Conn
	for i, fd := range fds {
		f := os.NewFile(uintptr(fd), "pair")
		c, err := net.FileConn(f)
		f.Close()
		if err != nil {
			t.Fatalf("pair: got err == %s, want err == nil", err)
		}
		u := c.(*net.UnixConn)
		u.SetDeadline(time.Now().Add(10 * time.Second))
		conns[i] = wire.NewConn(unixStream{UnixConn: u})
		t.Cleanup(func() { u.Close() })
	}
	return conns[0], conns[1]
}

func TestAnswer(t *testing.T) {
	t.Parallel()

	const id = 7
	answer := wire.Answer{ReplyID: id, Payload: []byte("reply")}
	tests := []struct {
		name string
		// before prepares n, whose question id has the stream to the asker in node, before Answer() is called.
		before  func(t *testing.T, n *node, asker, node *wire.Conn)
		wantErr bool
	}{
		{
			name:   "Success: the reply goes to the asker",
			before: func(*testing.T, *node, *wire.Conn, *wire.Conn) {},
		},
		{
			name: "Error: the question was already answered",
			before: func(t *testing.T, n *node, _, _ *wire.Conn) {
				if err := n.Answer(t.Context(), answer); err != nil {
					t.Fatalf("TestAnswer: first answer: got err == %s, want err == nil", err)
				}
			},
			wantErr: true,
		},
		{
			name: "Error: the asker gave up, which withdrew the question",
			before: func(_ *testing.T, n *node, _, _ *wire.Conn) {
				n.takeQuestion(id) // What handle() does when the stream to the asker ends.
			},
			wantErr: true,
		},
		{
			name: "Error: the stream to the asker is gone",
			before: func(_ *testing.T, _ *node, _, node *wire.Conn) {
				node.Close()
			},
			wantErr: true,
		},
	}

	for _, test := range tests {
		asker, conn := pair(t)
		n := &node{replies: map[uint64]*question{id: {conn: conn}}}
		test.before(t, n, asker, conn)

		err := n.Answer(t.Context(), answer)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestAnswer(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestAnswer(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			// ReplyTo.Send() promises this type to its callers, so that they can tell that a reply was not wanted.
			if !errors.IsType(err, errors.TypeNoReply) {
				t.Errorf("TestAnswer(%s): got err == %s, want errors.TypeNoReply", test.name, err)
			}
			continue
		}
		got, err := asker.Recv[wire.Reply]()
		if err != nil {
			t.Errorf("TestAnswer(%s): Recv(): got err == %s, want err == nil", test.name, err)
			continue
		}
		if diff := pretty.Compare(answer.Payload, got.Payload); diff != "" {
			t.Errorf("TestAnswer(%s): -want/+got:\n%s", test.name, diff)
		}
		got.Release()
	}
}
