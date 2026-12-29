package call

import (
	"testing"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/sock"
)

func TestNode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// token is what the fake node admits sessions with. There is no node if it is empty.
		token string
		// before runs before Node() is called.
		before       func(*testing.T, *Mesh, *fakeNode)
		wantErr      bool
		wantNoProc   bool
		wantSessions int
	}{
		{
			name:         "Success: a node is dialed on first use",
			token:        testToken,
			before:       func(*testing.T, *Mesh, *fakeNode) {},
			wantSessions: 1,
		},
		{
			name:  "Success: a session is used again",
			token: testToken,
			before: func(t *testing.T, m *Mesh, _ *fakeNode) {
				if _, err := m.Node(t.Context(), 1); err != nil {
					t.Fatalf("TestNode: got err == %s, want err == nil", err)
				}
			},
			wantSessions: 1,
		},
		{
			name:  "Success: a session that ended is replaced",
			token: testToken,
			before: func(t *testing.T, m *Mesh, f *fakeNode) {
				s, err := m.Node(t.Context(), 1)
				if err != nil {
					t.Fatalf("TestNode: got err == %s, want err == nil", err)
				}
				f.drop()
				waitClosed(t, "TestNode", s)
			},
			wantSessions: 2,
		},
		{
			name:       "Error: the node does not exist",
			before:     func(*testing.T, *Mesh, *fakeNode) {},
			wantErr:    true,
			wantNoProc: true,
		},
		{
			name:    "Error: the node refuses the token",
			token:   "other",
			before:  func(*testing.T, *Mesh, *fakeNode) {},
			wantErr: true,
		},
	}

	for _, test := range tests {
		ctx := context.Attach(t.Context())
		_, m, dir := newPeers(t, ctx)
		var f *fakeNode
		if test.token != "" {
			f = newFakeNode(t, ctx, dir, 1, test.token)
		}
		test.before(t, m, f)

		s, err := m.Node(ctx, 1)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestNode(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestNode(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			// Peers.Stop() and Pid.Monitor() treat a missing node as an actor that is gone.
			if test.wantNoProc && !errors.IsType(err, errors.TypeNoProc) {
				t.Errorf("TestNode(%s): got err == %s, want errors.TypeNoProc", test.name, err)
			}
			continue
		}
		if s.Closed() {
			t.Errorf("TestNode(%s): got a session that ended", test.name)
		}
		if sessions, _, _, _ := f.stats(); sessions != test.wantSessions {
			t.Errorf("TestNode(%s): got %d sessions, want %d", test.name, sessions, test.wantSessions)
		}
	}
}

// TestNodeConcurrent tests that concurrent first uses of a node share one dial.
func TestNodeConcurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Attach(t.Context())
	_, m, dir := newPeers(t, ctx)
	f := newFakeNode(t, ctx, dir, 1, testToken)

	const callers = 50
	got := make([]*sock.Session, callers)
	g := sync.Group{}
	for i := 0; i < callers; i++ {
		g.Go(
			ctx,
			func(ctx context.Context) error {
				s, err := m.Node(ctx, 1)
				got[i] = s
				return err
			},
		)
	}
	if err := g.Wait(ctx); err != nil {
		t.Fatalf("TestNodeConcurrent: got err == %s, want err == nil", err)
	}
	for i, s := range got {
		if s != got[0] {
			t.Errorf("TestNodeConcurrent: caller %d got another session than caller 0", i)
		}
	}
	if sessions, _, _, _ := f.stats(); sessions != 1 {
		t.Errorf("TestNodeConcurrent: got %d sessions, want 1", sessions)
	}
}

func TestNodeKeepsRefusalType(t *testing.T) {
	t.Parallel()

	ctx := context.Attach(t.Context())
	_, m, dir := newPeers(t, ctx)
	ln, err := sock.Listen(sock.Node(dir, 1))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		if _, err := conn.Preface(time.Now().Add(10 * time.Second)); err != nil {
			conn.Close()
			return
		}
		mismatch := errors.E(ctx, errors.CatProcess, errors.TypeExecutableMismatch, errors.Permanent(errors.New("other executable")))
		conn.Refuse(mismatch)
	}()

	_, err = m.Node(ctx, 1)
	if !errors.IsType(err, errors.TypeExecutableMismatch) {
		t.Fatalf("Node() after a refusal = %v, want TypeExecutableMismatch", err)
	}
}
