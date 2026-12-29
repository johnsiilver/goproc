package call

import (
	"os"
	"testing"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/sock"
	"github.com/johnsiilver/goproc/internal/wire"
)

// testToken is the token of the runtime in these tests.
const testToken = "token"

// fakeNode is a node that records the messages it gets. These make it behave in a special way:
//
//	"refuse"  answers with an error
//	"silent"  does not answer
//	"hangup"  resets the stream instead of answering
type fakeNode struct {
	token string // The token it admits sessions with.

	mu       sync.Mutex // Protects everything below.
	admitted int        // Counted before the dialer learns about it, unlike sessions.
	sessions []*sock.Session
	streams  int
	open     int
	msgs     []string
	// silenced receives when a "silent" message was not answered.
	silenced chan struct{}
}

// newFakeNode starts a fakeNode that is node id in dir and admits sessions with token.
func newFakeNode(t *testing.T, ctx context.Context, dir string, id uint64, token string) *fakeNode {
	t.Helper()

	ln, err := sock.Listen(sock.Node(dir, id))
	if err != nil {
		t.Fatalf("newFakeNode: got err == %s, want err == nil", err)
	}
	f := &fakeNode{token: token, silenced: make(chan struct{}, 1)}
	pool := context.Pool(ctx).Default()
	pool.Submit(
		ctx,
		func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				pool.Submit(context.WithoutCancel(ctx), func() { f.admit(ctx, conn) })
			}
		},
	)
	t.Cleanup(
		func() {
			ln.Close()
			f.drop()
		},
	)
	return f
}

func (f *fakeNode) admit(ctx context.Context, conn *sock.Conn) {
	pre, err := conn.Preface(time.Now().Add(10 * time.Second))
	if err != nil || pre.Token != f.token {
		conn.Close()
		return
	}
	// f.mu is held from before the dialer learns that it is admitted until the session is listed, so a drop() that
	// follows the admission always finds the session to close.
	f.mu.Lock()
	f.admitted++
	sess, err := conn.Admit(ctx, wire.Welcome{}, nil)
	if err != nil {
		f.mu.Unlock()
		return
	}
	f.sessions = append(f.sessions, sess)
	f.mu.Unlock()
	sess.Serve(ctx, f.serve)
}

func (f *fakeNode) serve(c *wire.Conn) {
	f.mu.Lock()
	f.streams++
	f.open++
	f.mu.Unlock()
	defer func() {
		c.Close()
		f.mu.Lock()
		defer f.mu.Unlock()
		f.open--
	}()

	if _, err := c.Recv[wire.Hello](); err != nil {
		return
	}
	for {
		msg, err := c.Recv[wire.Message]()
		if err != nil {
			return
		}
		payload := string(msg.Payload)
		msg.Release()
		f.mu.Lock()
		f.msgs = append(f.msgs, payload)
		f.mu.Unlock()

		ack := wire.Ack{}
		switch payload {
		case "refuse":
			ack = wire.NewAck(errors.New("refused"))
		case "silent":
			select {
			case f.silenced <- struct{}{}:
			default:
			}
			continue
		case "hangup":
			c.Reset()
			return
		}
		if err := c.Send(ack); err != nil {
			return
		}
	}
}

// drop ends all sessions.
func (f *fakeNode) drop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range f.sessions {
		s.Close()
	}
}

// stats returns how many sessions and streams were ever made, how many streams are open, and the messages received.
func (f *fakeNode) stats() (sessions, streams, open int, msgs []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.admitted, f.streams, f.open, append([]string{}, f.msgs...)
}

// waitOpen waits until n streams are open.
func (f *fakeNode) waitOpen(t *testing.T, name string, n int) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for {
		_, _, open, _ := f.stats()
		switch {
		case open == n:
			return
		case time.Now().After(deadline):
			t.Fatalf("%s: got %d open streams, want %d", name, open, n)
		}
		time.Sleep(time.Millisecond)
	}
}

// waitClosed waits until s has ended.
func waitClosed(t *testing.T, name string, s NodeSession) {
	t.Helper()

	select {
	case <-s.Done():
	case <-time.After(10 * time.Second):
		t.Fatalf("%s: the session did not end", name)
	}
}

// newPeers returns Peers whose Router is a Mesh, which is also returned, for nodes in a new directory.
func newPeers(t *testing.T, ctx context.Context) (Peers, *Mesh, string) {
	t.Helper()

	dir, err := sock.MkdirTemp("") // t.TempDir() is too long for a socket.
	if err != nil {
		t.Fatalf("newPeers: got err == %s, want err == nil", err)
	}
	m, err := NewMesh(ctx, MeshArgs{Dir: dir, Token: testToken, NodeID: 1 << 62, Exe: "exe", Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("newPeers: got err == %s, want err == nil", err)
	}
	p := Peers{Router: m, CancelGrace: time.Second, Pool: NewPool()} // Nothing talks to the spawner in these tests.
	t.Cleanup(
		func() {
			p.Pool.Close()
			if err := os.RemoveAll(dir); err != nil {
				t.Errorf("newPeers: got err == %s, want err == nil", err)
			}
		},
	)
	return p, m, dir
}

// fakeExit is how fakeSpawner says the process of a lost lease exited.
const fakeExit = "exit status 3"

// fakeSpawner is a spawner that grants node 7 to every lease and reports how each lease ended on outcomes. It reads
// the Release only once gate is closed, and answers it like the spawner does: with Released for OutcomeLost, with
// nothing otherwise.
type fakeSpawner struct {
	gate     chan struct{}
	outcomes chan wire.Outcome
}

// newFakeSpawner starts a fakeSpawner in a new directory and returns a session with it, as a node has.
func newFakeSpawner(t *testing.T, ctx context.Context) (*fakeSpawner, *sock.Session) {
	t.Helper()

	dir, err := sock.MkdirTemp("") // t.TempDir() is too long for a socket.
	if err != nil {
		t.Fatalf("newFakeSpawner: got err == %s, want err == nil", err)
	}
	ln, err := sock.Listen(sock.Spawner(dir))
	if err != nil {
		t.Fatalf("newFakeSpawner: got err == %s, want err == nil", err)
	}
	f := &fakeSpawner{gate: make(chan struct{}), outcomes: make(chan wire.Outcome, 1)}
	served := make(chan *sock.Session, 1)
	pool := context.Pool(ctx).Default()
	pool.Submit(
		ctx,
		func() {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			if _, err := conn.Preface(time.Now().Add(10 * time.Second)); err != nil {
				conn.Close()
				return
			}
			sess, err := conn.Admit(ctx, wire.Welcome{}, nil)
			if err != nil {
				return
			}
			served <- sess
			sess.Serve(ctx, f.serve)
		},
	)

	root, _, err := sock.DialSession(ctx, sock.Spawner(dir), wire.Preface{Token: testToken, Role: wire.RoleNode, NodeID: 7, Exe: "exe"}, nil)
	if err != nil {
		t.Fatalf("newFakeSpawner: got err == %s, want err == nil", err)
	}
	server := <-served
	t.Cleanup(
		func() {
			root.Close()
			server.Close()
			ln.Close()
			if err := os.RemoveAll(dir); err != nil {
				t.Errorf("newFakeSpawner: got err == %s, want err == nil", err)
			}
		},
	)
	return f, root
}

func (f *fakeSpawner) serve(c *wire.Conn) {
	defer c.Close()

	if _, err := c.Recv[wire.Hello](); err != nil {
		return
	}
	if err := c.Send(wire.Grant{Node: 7}); err != nil {
		return
	}
	<-f.gate
	r, err := c.Recv[wire.Release]()
	if err != nil {
		r.Outcome = wire.OutcomeAbandoned
	}
	f.outcomes <- r.Outcome
	if r.Outcome == wire.OutcomeLost {
		c.Send(wire.Released{Exit: fakeExit})
	}
}
