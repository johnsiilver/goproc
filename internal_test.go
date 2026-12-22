package goproc

import (
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/goproc/codec"
	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/call"
	"github.com/johnsiilver/goproc/internal/sock"
	"github.com/johnsiilver/goproc/internal/spawner"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
)

// TestLease is here and not in the spawner package because it needs a test binary that calls Main().
func TestLease(t *testing.T) {
	t.Parallel()

	exe, err := target.Executable()
	if err != nil {
		t.Fatalf("TestLease: got err == %s, want err == nil", err)
	}
	other := exe
	other.ID += "1" // As if the file was replaced after this process started.

	// Where a replaced executable is noticed depends on the system. On macOS it is when New() copies the file, which
	// must still be the one that this process runs. On Linux children are started from /proc/self/exe, which cannot be
	// replaced, so it is when the child reports an ID that is not what the spawner expects.

	tests := []struct {
		name    string
		exe     target.Exe
		shared  int
		wantErr bool
	}{
		{name: "Success: own process", exe: exe},
		{name: "Success: shared process", exe: exe, shared: 1},
		{name: "Error: own process runs another executable", exe: other, wantErr: true},
		{name: "Error: shared process runs another executable", exe: other, shared: 1, wantErr: true},
	}

	for _, test := range tests {
		ctx := context.Attach(t.Context())
		args := spawner.Args{Exe: test.exe, Codec: target.TypeOf(codec.Gob{}), Shared: test.shared, CancelGrace: time.Second, StartTimeout: 20 * time.Second}
		s, err := spawner.New(ctx, args)
		var l call.Lease
		if err == nil {
			l, err = s.Lease(ctx)
		}
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestLease(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestLease(%s): got err == %s, want err == nil", test.name, err)
		case err != nil:
			// Spawner.leaseShared() and its retry loop stop on ErrPermanent.
			if !errors.Is(err, errors.ErrPermanent) {
				t.Errorf("TestLease(%s): got err == %s, want it to be permanent", test.name, err)
			}
		default:
			l.Release(wire.OutcomeAbandoned)
		}
		if s == nil {
			continue
		}
		if err := s.Close(ctx); err != nil {
			t.Errorf("TestLease(%s): Close(): got err == %s, want err == nil", test.name, err)
		}
	}
}

func TestToken(t *testing.T) {
	t.Parallel()

	ctx, r := newRuntime(t, WithShared(1))
	nothing, err := target.New(nothingFn)
	if err != nil {
		t.Fatalf("TestToken: got err == %s, want err == nil", err)
	}
	exe := r.spawner.Exe()                               // On macOS processes run a copy, which has an ID of its own.
	if resp := <-Go(ctx, doubleFn, 1); resp.Err != nil { // The process with ID 1 is now ready.
		t.Fatalf("TestToken: got err == %s, want err == nil", resp.Err)
	}
	dir := r.spawner.Dir()
	const stranger = 1 << 62 // The ID of a node that does not exist.

	// The spawner answers a Preface with the right token, here with a refusal as there is no such node.
	spawnerPreface := func(token string) func(context.Context) error {
		return func(ctx context.Context) error {
			c, err := sock.Dial(ctx, sock.Spawner(dir))
			if err != nil {
				return err
			}
			defer c.Close()
			_, err = sock.Handshake(ctx, c, wire.Preface{Token: token, Role: wire.RoleNode, NodeID: stranger, Exe: exe.ID})
			return err
		}
	}
	nodeSession := func(token string) func(context.Context) error {
		return func(ctx context.Context) error {
			sess, _, err := sock.DialSession(ctx, sock.Node(dir, 1), wire.Preface{Token: token, Role: wire.RolePeer, NodeID: stranger, Exe: exe.ID})
			if err != nil {
				return err
			}
			defer sess.Close()
			c, err := sess.Open(ctx)
			if err != nil {
				return err
			}
			defer c.Close()
			c.SetDeadline(time.Now().Add(20 * time.Second))
			if err := c.Send(wire.Hello{Role: wire.RoleSession}); err != nil {
				return err
			}
			if err := c.Send(wire.Open{Func: nothing}); err != nil {
				return err
			}
			if err := c.Send(wire.Item{}); err != nil {
				return err
			}
			_, err = c.Recv[wire.Result]()
			return err
		}
	}

	tests := []struct {
		name    string
		talk    func(context.Context) error
		wantErr bool
	}{
		{name: "Success: spawner answers the preface", talk: spawnerPreface(r.spawner.Token())},
		{name: "Success: node runs a function", talk: nodeSession(r.spawner.Token())},
		{name: "Error: spawner with wrong token", talk: spawnerPreface("x"), wantErr: true},
		{name: "Error: node with wrong token", talk: nodeSession("x"), wantErr: true},
	}

	for _, test := range tests {
		talkCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := test.talk(talkCtx)
		cancel()
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestToken(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestToken(%s): got err == %s, want err == nil", test.name, err)
		}
	}
}

// TestDeliver tests that a process takes any number of messages on one stream.
func TestDeliver(t *testing.T) {
	t.Parallel()

	for mode, ctx := range modes(t) {
		r, err := runtimeOf(ctx)
		if err != nil {
			t.Fatalf("TestDeliver(%s): got err == %s, want err == nil", mode, err)
		}
		pid := mustSpawn(t, ctx)
		sess, err := r.spawner.Node(ctx, pid.Node)
		if err != nil {
			t.Fatalf("TestDeliver(%s): Node(): got err == %s, want err == nil", mode, err)
		}
		c, err := sess.Open(ctx)
		if err != nil {
			t.Fatalf("TestDeliver(%s): Open(): got err == %s, want err == nil", mode, err)
		}
		defer c.Close()
		c.SetDeadline(time.Now().Add(20 * time.Second))
		if err := c.Send(wire.Hello{Role: wire.RoleDeliver}); err != nil {
			t.Fatalf("TestDeliver(%s): Hello: got err == %s, want err == nil", mode, err)
		}

		tests := []struct {
			name    string
			id      uint64
			msg     target.Type
			append  int
			wantErr bool
		}{
			{name: "Success: first message", id: pid.ID, msg: pid.Msg, append: 1},
			{name: "Success: second message", id: pid.ID, msg: pid.Msg, append: 2},
			{name: "Error: no such process", id: pid.ID + 1000, msg: pid.Msg, append: 3, wantErr: true},
			{name: "Success: message after one that was refused", id: pid.ID, msg: pid.Msg, append: 4},
			{name: "Error: message of another type", id: pid.ID, msg: target.TypeFor[int](), append: 5, wantErr: true},
			{name: "Success: message after one of another type", id: pid.ID, msg: pid.Msg, append: 6},
		}

		var want []int
		for _, test := range tests {
			_, payload, err := pid.encode(ctx, command{Append: test.append})
			if err != nil {
				t.Fatalf("TestDeliver(%s, %s): encode(): got err == %s, want err == nil", mode, test.name, err)
			}
			err = c.Send(wire.Message{ID: test.id, Msg: test.msg, Payload: payload.Bytes()})
			payload.Free()
			if err != nil {
				t.Fatalf("TestDeliver(%s, %s): Send(): got err == %s, want err == nil", mode, test.name, err)
			}
			ack, err := c.Recv[wire.Ack]()
			if err != nil {
				t.Fatalf("TestDeliver(%s, %s): Recv(): got err == %s, want err == nil", mode, test.name, err)
			}
			err = ack.Error(ctx)
			switch {
			case err == nil && test.wantErr:
				t.Errorf("TestDeliver(%s, %s): got err == nil, want err != nil", mode, test.name)
				continue
			case err != nil && !test.wantErr:
				t.Errorf("TestDeliver(%s, %s): got err == %s, want err == nil", mode, test.name, err)
				continue
			case err != nil:
				continue
			}
			want = append(want, test.append)
		}

		resp := <-pid.Ask(ctx, list)
		if resp.Err != nil {
			t.Errorf("TestDeliver(%s): Ask(): got err == %s, want err == nil", mode, resp.Err)
			continue
		}
		if diff := pretty.Compare(want, resp.V); diff != "" {
			t.Errorf("TestDeliver(%s): -want/+got:\n%s", mode, diff)
		}
	}
}

// newSpawner returns a Spawner with shared processes (0 gives each lease its own), and the ID of a process that was
// ready.
func newSpawner(t *testing.T, ctx context.Context, shared int) (*spawner.Spawner, uint64) {
	t.Helper()

	exe, err := target.Executable()
	if err != nil {
		t.Fatalf("%s: got err == %s, want err == nil", t.Name(), err)
	}
	args := spawner.Args{Exe: exe, Codec: target.TypeOf(codec.Gob{}), Shared: shared, CancelGrace: time.Second, StartTimeout: 20 * time.Second}
	s, err := spawner.New(ctx, args)
	if err != nil {
		t.Fatalf("%s: got err == %s, want err == nil", t.Name(), err)
	}
	t.Cleanup(
		func() {
			if err := s.Close(context.Background()); err != nil {
				t.Errorf("%s: Close(): got err == %s, want err == nil", t.Name(), err)
			}
		},
	)
	l, err := s.Lease(ctx)
	if err != nil {
		t.Fatalf("%s: Lease(): got err == %s, want err == nil", t.Name(), err)
	}
	node := l.Node()
	l.Release(wire.OutcomeDone)
	return s, node
}

// TestRegister tests the registry of actors that the original process calls directly, without a session.
func TestRegister(t *testing.T) {
	t.Parallel()

	ctx := context.Attach(t.Context())
	s, node := newSpawner(t, ctx, 1)
	addr := func(id uint64) wire.Addr { return wire.Addr{Func: "f", Msg: target.TypeFor[int](), Node: node, ID: id} }

	tests := []struct {
		name string
		// before runs before Register() is called.
		before  func(t *testing.T)
		reg     wire.Registration
		wantErr bool
	}{
		{name: "Success: a new actor with a name", before: func(*testing.T) {}, reg: wire.Registration{Addr: addr(1), Name: "a"}},
		{name: "Success: the same actor again does nothing", before: func(*testing.T) {}, reg: wire.Registration{Addr: addr(1), Name: "a"}},
		{name: "Success: a new actor without a name", before: func(*testing.T) {}, reg: wire.Registration{Addr: addr(2)}},
		{name: "Error: another actor with a name that is taken", before: func(*testing.T) {}, reg: wire.Registration{Addr: addr(3), Name: "a"}, wantErr: true},
		{
			name:    "Error: an actor on a node that does not exist",
			before:  func(*testing.T) {},
			reg:     wire.Registration{Addr: wire.Addr{Func: "f", Msg: target.TypeFor[int](), Node: node + 1000, ID: 4}, Name: "b"},
			wantErr: true,
		},
		{
			name: "Success: a name that the end of its actor freed",
			before: func(t *testing.T) {
				for i := 0; i < 2; i++ { // Forgetting an actor that is gone does nothing.
					if err := s.Ended(ctx, addr(1)); err != nil {
						t.Fatalf("TestRegister: Ended(): got err == %s, want err == nil", err)
					}
				}
				if _, ok, _ := s.Lookup(ctx, "a"); ok {
					t.Fatalf("TestRegister: Lookup() after Ended(): got ok == true, want false")
				}
			},
			reg: wire.Registration{Addr: addr(5), Name: "a"},
		},
	}

	for _, test := range tests {
		test.before(t)
		err := s.Register(ctx, test.reg)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestRegister(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestRegister(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			continue
		}
		if test.reg.Name == "" {
			continue
		}
		got, ok, err := s.Lookup(ctx, test.reg.Name)
		if err != nil || !ok || got != test.reg.Addr {
			t.Errorf("TestRegister(%s): Lookup(): got (%v, %v, %v), want (%v, true, nil)", test.name, got, ok, err, test.reg.Addr)
		}
	}
}

// TestExited tests the wait for the end of a process that the original process calls directly, without a session.
func TestExited(t *testing.T) {
	t.Parallel()

	ctx := context.Attach(t.Context())
	s, _ := newSpawner(t, ctx, 0)
	killed, err := s.Lease(ctx)
	if err != nil {
		t.Fatalf("TestExited: Lease(): got err == %s, want err == nil", err)
	}
	killed.Release(wire.OutcomeAbandoned) // Kills it.
	running, err := s.Lease(ctx)
	if err != nil {
		t.Fatalf("TestExited: Lease(): got err == %s, want err == nil", err)
	}
	defer running.Release(wire.OutcomeAbandoned)
	canceled, cancel := context.WithCancel(ctx)
	cancel()

	tests := []struct {
		name     string
		ctx      context.Context
		node     uint64
		wantErr  bool
		wantExit bool
	}{
		{name: "Success: a process that was killed", ctx: ctx, node: killed.Node(), wantExit: true},
		{name: "Success: a node that never existed is not known", ctx: ctx, node: 1 << 62},
		{name: "Error: the Context ends before the process does", ctx: canceled, node: running.Node(), wantErr: true},
	}

	for _, test := range tests {
		exit, err := s.Exited(test.ctx, test.node)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestExited(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestExited(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			continue
		}
		if (exit != "") != test.wantExit {
			t.Errorf("TestExited(%s): got exit %q, want it to be known: %v", test.name, exit, test.wantExit)
		}
	}
}
