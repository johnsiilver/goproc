package call

import (
	"bytes"
	"io"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gostdlib/base/context"
	splat "github.com/johnsiilver/splat"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
)

func TestFailedClassifiesTransportAndRelay(t *testing.T) {
	ctx := t.Context()
	if err := failed(ctx, "worker", splat.ErrStreamReset); !errors.IsType(err, errors.TypeNodeDown) {
		t.Fatalf("transport reset = %v, want NodeDown", err)
	}
	denied := errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(errors.New("denied by policy")))
	refusal := errors.FromRemote(ctx, errors.ToRemote(denied))
	if err := failed(ctx, "worker", relayRefusal{refusal}); !errors.Is(err, denied) || !errors.Is(err, errors.ErrPermanent) {
		t.Fatalf("relay refusal = %v, want permanent BadArgs", err)
	}
}

func TestSpawnRejectsCrossJailRelation(t *testing.T) {
	ctx := t.Context()
	p := Peers{Self: 1, Jail: "default"}
	_, _, err := p.Spawn(ctx, ctx, wire.Start{Relation: wire.RelationOwner}, "", "restricted")
	if !errors.IsType(err, errors.TypeBadArgs) {
		t.Fatalf("cross-jail owner spawn = %v, want BadArgs", err)
	}
}

type watchStream struct {
	wire.Stream
	buf bytes.Buffer
}

func (s *watchStream) Read(b []byte) (int, error)  { return s.buf.Read(b) }
func (s *watchStream) Write(b []byte) (int, error) { return s.buf.Write(b) }
func (*watchStream) Close() error                  { return nil }

type unconfirmedExit struct{ Spawner }

func (unconfirmedExit) Exited(context.Context, uint64) (string, error) {
	return "", errors.New("worker exit is unknown")
}

func TestWatchReportsUnconfirmedExit(t *testing.T) {
	for _, reportExit := range []bool{false, true} {
		conn := wire.NewConn(&watchStream{})
		if reportExit {
			if err := conn.Send(wire.Exit{Kind: wire.ExitNormal, NodeEnds: true}); err != nil {
				t.Fatal(err)
			}
		}
		w := Watch{
			node:           &link{Conn: conn, ctx: t.Context()},
			spawner:        unconfirmedExit{},
			confirmTimeout: time.Second,
		}
		exit, ok := w.Wait()
		if !ok || exit.Kind != wire.ExitMonitorFailed || !errors.IsType(errors.FromRemote(t.Context(), exit.Err), errors.TypeMonitor) {
			t.Errorf("reportExit=%t: got (%+v, %t), want an unconfirmed exit", reportExit, exit, ok)
		}
	}
}

func TestWatchWaitsForRegistryAfterSharedExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := wire.NewConn(&watchStream{})
		_ = conn.Send(wire.Exit{Kind: wire.ExitNormal})
		removed := make(chan struct{})
		w := Watch{
			addr:           wire.Addr{Runtime: "runtime", Node: 1, ID: 1},
			node:           &link{Conn: conn, ctx: t.Context()},
			spawner:        pendingEnd{removed: removed},
			confirmTimeout: time.Second,
		}
		done := make(chan wire.Exit, 1)
		go func() {
			exit, _ := w.Wait()
			done <- exit
		}()
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("shared monitor returned before registry cleanup")
		}
		close(removed)
		if exit := <-done; exit.Kind != wire.ExitNormal {
			t.Fatalf("monitor exit = %v, want ExitNormal", exit.Kind)
		}
	})
}

type stalledRouter struct{}

func (stalledRouter) Route(ctx context.Context, _ uint64) (NodeSession, error) {
	<-ctx.Done()
	return nil, Canceled(ctx)
}

// killSpawner records the actors it is asked to kill. WaitEnded fails with stuck, or succeeds once one was killed.
type killSpawner struct {
	Spawner
	killed []wire.Addr
	stuck  bool
}

func (s *killSpawner) Kill(_ context.Context, a wire.Addr) error {
	s.killed = append(s.killed, a)
	return nil
}

func (s *killSpawner) WaitEnded(ctx context.Context, _ wire.Addr) error {
	if s.stuck || len(s.killed) == 0 {
		<-ctx.Done()
		return Canceled(ctx)
	}
	return nil
}

// TestStopKillsUnresponsiveProcess checks that Stop has the OS process of an actor killed if its node does not stop it
// in time, as documented.
func TestStopKillsUnresponsiveProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &killSpawner{}
		p := Peers{Router: stalledRouter{}, Spawner: s, CancelGrace: time.Second}
		a := wire.Addr{Node: 1, ID: 1}
		if err := p.Stop(t.Context(), a); err != nil {
			t.Fatalf("Stop() of an unresponsive actor whose process was killed: got err == %v, want err == nil", err)
		}
		if len(s.killed) != 1 || s.killed[0] != a {
			t.Fatalf("Stop() of an unresponsive actor: killed %v, want %v", s.killed, a)
		}
	})
}

// brokenMonitorNode accepts a monitor and then breaks the stream, as a node that a hostile worker runs could.
type brokenMonitorNode struct{ t *testing.T }

func (n brokenMonitorNode) Route(context.Context, uint64) (NodeSession, error) { return n, nil }
func (brokenMonitorNode) Closed() bool                                         { return false }
func (brokenMonitorNode) Done() <-chan struct{}                                { return nil }

func (n brokenMonitorNode) Open(context.Context) (*wire.Conn, error) {
	conn, node := streamPairMaybeSent(n.t, nil)
	go func() {
		defer node.Reset()
		node.Recv[wire.Hello]()
		node.Recv[wire.Target]()
		node.Send(wire.Ack{})
	}()
	return conn, nil
}

// unknownExitSpawner is a killSpawner that cannot tell how a process exited.
type unknownExitSpawner struct{ *killSpawner }

func (unknownExitSpawner) Exited(ctx context.Context, _ uint64) (string, error) {
	return "", errors.E(ctx, errors.CatProcess, errors.TypeNodeDown, errors.New("unknown"))
}

// TestStopKillsProcessWhoseMonitorFailed checks that Stop has the OS process of an actor killed, and confirms that, if
// the monitor breaks: an actor could otherwise make Stop fail whenever it likes.
func TestStopKillsProcessWhoseMonitorFailed(t *testing.T) {
	s := &killSpawner{}
	p := Peers{Router: brokenMonitorNode{t: t}, Spawner: unknownExitSpawner{s}, CancelGrace: time.Second}
	a := wire.Addr{Node: 1, ID: 1}
	if err := p.Stop(t.Context(), a); err != nil {
		t.Fatalf("Stop() of an actor whose monitor broke and whose process was killed: got err == %v, want err == nil", err)
	}
	if len(s.killed) != 1 || s.killed[0] != a {
		t.Fatalf("Stop() of an actor whose monitor broke: killed %v, want %v", s.killed, a)
	}
}

func TestStopDistinguishesInternalTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := Peers{Router: stalledRouter{}, Spawner: &killSpawner{stuck: true}, CancelGrace: time.Second}
		a := wire.Addr{Node: 1, ID: 1}
		if err := p.Stop(t.Context(), a); !errors.IsType(err, errors.TypeMonitor) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("internal stop timeout = %v, want Monitor wrapping DeadlineExceeded", err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := p.Stop(ctx, a); !errors.IsType(err, errors.TypeCanceled) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("caller timeout = %v, want Canceled wrapping DeadlineExceeded", err)
		}
	})
}

type failedRoute struct{ err error }

func (r failedRoute) Route(context.Context, uint64) (NodeSession, error) { return r, nil }
func (r failedRoute) Open(context.Context) (*wire.Conn, error)           { return nil, r.err }
func (failedRoute) Closed() bool                                         { return false }
func (failedRoute) Done() <-chan struct{}                                { return nil }

type pendingEnd struct {
	Spawner
	removed <-chan struct{}
}

func TestWatchCancelDuringRegistryConfirmationIsNotAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := wire.NewConn(&watchStream{})
		_ = conn.Send(wire.Exit{Kind: wire.ExitNormal})
		ctx, cancel := context.WithCancel(t.Context())
		w := Watch{
			addr:           wire.Addr{Runtime: "runtime", Node: 1, ID: 1},
			node:           &link{Conn: conn, ctx: ctx},
			spawner:        pendingEnd{removed: make(chan struct{})},
			confirmTimeout: time.Hour,
		}
		type result struct {
			exit wire.Exit
			ok   bool
		}
		done := make(chan result, 1)
		go func() {
			exit, ok := w.Wait()
			done <- result{exit, ok}
		}()
		synctest.Wait()
		cancel()
		if got := <-done; got.ok {
			t.Fatalf("Wait() after the caller canceled = (%v, true), want ok == false", got.exit.Kind)
		}
	})
}

func (s pendingEnd) WaitEnded(ctx context.Context, _ wire.Addr) error {
	select {
	case <-s.removed:
		return nil
	case <-ctx.Done():
		return Canceled(ctx)
	}
}

func TestLateMonitorAndStopWaitForRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		addr := wire.Addr{Node: 1, ID: 1}
		for _, routeErr := range []error{relayRefusal{errNoProc(t.Context(), "node")}, splat.ErrStreamReset} {
			removed := make(chan struct{})
			p := Peers{Router: failedRoute{routeErr}, Spawner: pendingEnd{removed: removed}, CancelGrace: time.Second}
			w, err := p.Monitor(t.Context(), addr, false)
			if err != nil {
				t.Fatal(err)
			}
			monitored := make(chan wire.ExitKind, 1)
			stopped := make(chan error, 1)
			go func() {
				exit, _ := w.Wait()
				monitored <- exit.Kind
			}()
			go func() { stopped <- p.Stop(t.Context(), addr) }()
			synctest.Wait()
			if len(monitored) != 0 || len(stopped) != 0 {
				t.Fatalf("premature completion after %v", routeErr)
			}
			close(removed)
			if kind := <-monitored; kind != wire.ExitNoProc {
				t.Errorf("late Monitor = %v, want ExitNoProc", kind)
			}
			if err := <-stopped; err != nil {
				t.Errorf("late Stop = %v, want nil", err)
			}
		}
	})
}

func TestStartClassifiesLostRelayLease(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	for _, typ := range []errors.Type{errors.TypeNoProc, errors.TypeBadArgs} {
		refusal := errors.E(ctx, errors.CatProcess, typ, errors.New("route refused"))
		s := &startSpawner{outcomes: make(chan wire.Outcome, 1)}
		_, err := Start(ctx, Args{
			Leaser: s, Router: failedRoute{relayRefusal{refusal}},
			Func: target.Target{Name: "worker"}, CancelGrace: time.Second, Nested: true,
		})
		wantType, wantOutcome := errors.TypeBadArgs, wire.OutcomeDone
		if typ == errors.TypeNoProc {
			wantType, wantOutcome = errors.TypeNodeDown, wire.OutcomeLost
		}
		if outcome := <-s.outcomes; !errors.IsType(err, wantType) || outcome != wantOutcome {
			t.Errorf("refusal %v: got (%v, %v), want (%v, %v)", typ, err, outcome, wantType, wantOutcome)
		}
	}
}

// unixStream is a wire.Stream on one end of a socket pair.
type unixStream struct{ *net.UnixConn }

func (s unixStream) Reset() error { return s.Close() }

// streamPair returns the two ends of a stream.
func streamPair(t *testing.T) (a, b *wire.Conn) {
	t.Helper()
	return streamPairMaybeSent(t, nil)
}

// maybeSentStream writes everything, but reports that a write that started once maybeSent was set failed. A write that
// started before is not affected: the other end may read it and set maybeSent before the write returns.
type maybeSentStream struct {
	unixStream
	maybeSent *atomic.Bool
}

func (s maybeSentStream) Write(b []byte) (int, error) {
	fail := s.maybeSent.Load()
	n, err := s.unixStream.Write(b)
	if err == nil && fail {
		return n, io.ErrClosedPipe
	}
	return n, err
}

// streamPairMaybeSent is streamPair, but writes of a fail ambiguously once maybeSent, if not nil, is set.
func streamPairMaybeSent(t *testing.T, maybeSent *atomic.Bool) (a, b *wire.Conn) {
	t.Helper()

	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("streamPair: got err == %s, want err == nil", err)
	}
	var conns [2]*wire.Conn
	for i, fd := range fds {
		f := os.NewFile(uintptr(fd), "pair")
		c, err := net.FileConn(f)
		f.Close()
		if err != nil {
			t.Fatalf("streamPair: got err == %s, want err == nil", err)
		}
		u := c.(*net.UnixConn)
		u.SetDeadline(time.Now().Add(10 * time.Second))
		conns[i] = wire.NewConn(unixStream{UnixConn: u})
		if i == 0 && maybeSent != nil {
			conns[i] = wire.NewConn(maybeSentStream{unixStream: unixStream{UnixConn: u}, maybeSent: maybeSent})
		}
		t.Cleanup(func() { u.Close() })
	}
	return conns[0], conns[1]
}

// startNode is a node, and the Router to it, that starts an actor on each stream. acked receives if the actor was told
// to run.
type startNode struct {
	t                *testing.T
	acked            chan bool
	dropConfirmation bool
	failConfirmation bool      // The node answers the commit with an error.
	silentStart      bool      // The node never answers the start.
	deaf             bool      // The node stops reading after the hello.
	addr             wire.Addr // What the node says it started; the zero value is actor 1 on node 1.
	// maybeSent, if not nil, makes the caller's writes fail after they were sent, once it is set.
	maybeSent *atomic.Bool
}

func (n *startNode) Route(context.Context, uint64) (NodeSession, error) { return n, nil }
func (*startNode) Closed() bool                                         { return false }
func (*startNode) Done() <-chan struct{}                                { return nil }

func (n *startNode) Open(context.Context) (*wire.Conn, error) {
	conn, node := streamPairMaybeSent(n.t, n.maybeSent)
	go func() {
		defer node.Close()
		if _, err := node.Recv[wire.Hello](); err != nil {
			n.acked <- false
			return
		}
		if n.deaf {
			<-n.t.Context().Done()
			n.acked <- false
			return
		}
		start, err := node.Recv[wire.Start]()
		if err != nil {
			n.acked <- false
			return
		}
		start.Release()
		if n.silentStart {
			node.Recv[wire.Ack]() // Until the caller gives up.
			n.acked <- false
			return
		}
		addr := n.addr
		if addr == (wire.Addr{}) {
			addr = wire.Addr{Node: 1, ID: 1}
		}
		if err := node.Send(wire.Started{Addr: addr}); err != nil {
			n.acked <- false
			return
		}
		_, err = node.Recv[wire.Ack]()
		n.acked <- err == nil
		if err == nil && n.failConfirmation {
			node.Send(wire.NewAck(errors.E(context.Background(), errors.CatProcess, errors.TypeSpawn, io.ErrUnexpectedEOF)))
			return
		}
		if err == nil && !n.dropConfirmation {
			if err := node.Send(wire.Ack{}); err != nil {
				return
			}
			node.Recv[wire.Ack]() // Receipt of startup confirmation.
			node.Recv[wire.Ack]() // The caller ends the stream when it stops watching.
		}
	}()
	return conn, nil
}

// startSpawner leases node 1, and reports how the lease ended on outcomes. register is called on Register().
type startSpawner struct {
	Spawner
	register func()
	outcomes chan wire.Outcome
	ended    chan wire.Addr
}

func (s *startSpawner) Lease(context.Context, string) (Lease, error) { return startLease{s}, nil }

func (s *startSpawner) LeaseCall(context.Context, string, bool, bool) (Lease, error) {
	return startLease{s}, nil
}

func (s *startSpawner) Register(context.Context, wire.Registration) error {
	s.register()
	return nil
}

func (s *startSpawner) Ended(_ context.Context, a wire.Addr) error {
	s.ended <- a
	return nil
}

type startLease struct{ s *startSpawner }

func (startLease) Node() uint64 { return 1 }
func (startLease) ID() uint64   { return 1 }

func (l startLease) Release(outcome wire.Outcome) string {
	l.s.outcomes <- outcome
	return ""
}

// TestSpawnContexts tests that the end of the Context of the start only calls the actor off until it was told to run,
// and that the end of the Context of the watch never does.
func TestSpawnContexts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// cancelStart ends the Context of the start right before the actor would be told to run.
		cancelStart bool
		// endWatch ends the Context of the watch before Spawn() is called.
		endWatch bool
		wantErr  bool
	}{
		{name: "Success: the watch already ended", endWatch: true},
		{name: "Success: the watch is still on"},
		{name: "Error: the start was canceled before the actor ran", cancelStart: true, wantErr: true},
	}

	for _, test := range tests {
		// Several times, as the stream used to be closed concurrently with telling the actor to run.
		for range 50 {
			ctx, cancel := context.WithCancel(t.Context())
			watchCtx, endWatch := context.WithCancel(t.Context())
			if test.endWatch {
				endWatch()
			}
			node := &startNode{t: t, acked: make(chan bool, 1)}
			s := &startSpawner{register: func() {}, outcomes: make(chan wire.Outcome, 1), ended: make(chan wire.Addr, 1)}
			if test.cancelStart {
				s.register = cancel
			}
			p := Peers{Router: node, Spawner: s, CancelGrace: time.Second}

			_, w, err := p.Spawn(ctx, watchCtx, wire.Start{}, "", "")
			acked := <-node.acked
			outcome := <-s.outcomes
			switch {
			case err == nil && test.wantErr:
				t.Fatalf("TestSpawnContexts(%s): got err == nil, want err != nil", test.name)
			case err != nil && !test.wantErr:
				t.Fatalf("TestSpawnContexts(%s): got err == %s, want err == nil", test.name, err)
			case err != nil:
				if !errors.IsType(err, errors.TypeCanceled) || acked || outcome != wire.OutcomeAbandoned || len(s.ended) != 1 {
					t.Fatalf("TestSpawnContexts(%s): got (%v, acked %t, %s, %d unregistered), want a cancellation that called off and unregistered the actor", test.name, err, acked, outcome, len(s.ended))
				}
				cancel()
				endWatch()
				continue
			}
			if !acked || outcome != wire.OutcomeDetached || len(s.ended) != 0 {
				t.Fatalf("TestSpawnContexts(%s): got (acked %t, %s, %d unregistered), want an actor that was told to run", test.name, acked, outcome, len(s.ended))
			}
			cancel() // Has no effect anymore.
			endWatch()
			if _, ok := w.Wait(); ok {
				t.Fatalf("TestSpawnContexts(%s): Wait(): got ok == true, want ok == false after the watch ended", test.name)
			}
		}
	}
}

func TestSpawnReportsUnconfirmedCommit(t *testing.T) {
	t.Parallel()

	node := &startNode{t: t, acked: make(chan bool, 1), dropConfirmation: true}
	s := &startSpawner{register: func() {}, outcomes: make(chan wire.Outcome, 1), ended: make(chan wire.Addr, 1)}
	p := Peers{Router: node, Spawner: s, CancelGrace: time.Second}
	addr, _, err := p.Spawn(t.Context(), nil, wire.Start{}, "", "")
	if !errors.IsType(err, errors.TypeNodeDown) || addr.ID == 0 || !<-node.acked {
		t.Fatalf("Spawn without confirmation = (%v, %v), want an address and NodeDown after committing", addr, err)
	}
	if outcome := <-s.outcomes; outcome != wire.OutcomeDetached || len(s.ended) != 0 {
		t.Fatalf("unconfirmed Spawn released with %v and unregistered %d actors", outcome, len(s.ended))
	}
}

// TestSpawnEndsProcessOfFailedCommit checks that a process whose node said the committed actor failed is not left
// running: nobody would have its address to stop it.
func TestSpawnEndsProcessOfFailedCommit(t *testing.T) {
	t.Parallel()

	node := &startNode{t: t, acked: make(chan bool, 1), failConfirmation: true}
	s := &startSpawner{register: func() {}, outcomes: make(chan wire.Outcome, 1), ended: make(chan wire.Addr, 1)}
	p := Peers{Router: node, Spawner: s, CancelGrace: time.Second}
	if _, _, err := p.Spawn(t.Context(), nil, wire.Start{}, "", ""); err == nil {
		t.Fatal("Spawn() with a failed commit: got err == nil, want an error")
	}
	if outcome := <-s.outcomes; outcome == wire.OutcomeDetached {
		t.Errorf("Spawn() with a failed commit: released with %v, which leaves the process running", outcome)
	}
}

// TestSpawnKeepsCommitThatMayHaveArrived checks that a commit whose write failed after the node may have read all of it
// is treated as unconfirmed: the actor may run, so it keeps its registration and its address is returned.
func TestSpawnKeepsCommitThatMayHaveArrived(t *testing.T) {
	t.Parallel()

	maybeSent := &atomic.Bool{}
	node := &startNode{t: t, acked: make(chan bool, 1), maybeSent: maybeSent}
	s := &startSpawner{register: func() { maybeSent.Store(true) }, outcomes: make(chan wire.Outcome, 1), ended: make(chan wire.Addr, 1)}
	p := Peers{Router: node, Spawner: s, CancelGrace: time.Second}
	addr, _, err := p.Spawn(t.Context(), nil, wire.Start{}, "", "")
	if err == nil || addr.ID == 0 || !<-node.acked {
		t.Fatalf("Spawn() with an ambiguous commit: got (%v, %v), want the address of the actor the node committed and an error", addr, err)
	}
	if outcome := <-s.outcomes; outcome != wire.OutcomeDetached || len(s.ended) != 0 {
		t.Errorf("Spawn() with an ambiguous commit: released with %v and unregistered %d actors, want %v and none", outcome, len(s.ended), wire.OutcomeDetached)
	}
}

// linkNode is a node, and the Router to it, that installs a link on each stream, then makes the caller's writes
// ambiguous. installed receives if the link was committed.
type linkNode struct {
	t         *testing.T
	maybeSent *atomic.Bool
	installed chan bool
}

func (n *linkNode) Route(context.Context, uint64) (NodeSession, error) { return n, nil }
func (*linkNode) Closed() bool                                         { return false }
func (*linkNode) Done() <-chan struct{}                                { return nil }

func (n *linkNode) Open(context.Context) (*wire.Conn, error) {
	conn, node := streamPairMaybeSent(n.t, n.maybeSent)
	go func() {
		defer node.Close()
		if _, err := node.Recv[wire.Hello](); err != nil {
			n.installed <- false
			return
		}
		if _, err := node.Recv[wire.LinkTo](); err != nil {
			n.installed <- false
			return
		}
		n.maybeSent.Store(true)
		if err := node.Send(wire.Ack{}); err != nil {
			n.installed <- false
			return
		}
		_, err := node.Recv[wire.Ack]()
		n.installed <- err == nil
	}()
	return conn, nil
}

// TestLinkKeepsCommitThatMayHaveArrived checks that a link commit whose write failed after the node may have read all
// of it is reported as committed, so the caller installs its side, as the node may have installed its own.
func TestLinkKeepsCommitThatMayHaveArrived(t *testing.T) {
	t.Parallel()

	node := &linkNode{t: t, maybeSent: &atomic.Bool{}, installed: make(chan bool, 1)}
	p := Peers{Router: node}
	committed, err := p.Link(t.Context(), wire.Addr{Node: 1, ID: 1}, wire.Addr{Node: 2, ID: 2})
	if !<-node.installed {
		t.Fatal("Link(): the node did not install the link")
	}
	if err == nil || !committed {
		t.Errorf("Link() with an ambiguous commit: got (committed %t, %v), want committed and an error", committed, err)
	}
}

// TestSpawnRejectsAddressOfAnotherNode checks that a node cannot answer a start with an actor of another node, which
// could be under another jail policy, and that nothing is registered or unregistered for it.
func TestSpawnRejectsAddressOfAnotherNode(t *testing.T) {
	t.Parallel()

	node := &startNode{t: t, acked: make(chan bool, 1), addr: wire.Addr{Node: 2, ID: 9}}
	registered := false
	s := &startSpawner{register: func() { registered = true }, outcomes: make(chan wire.Outcome, 1), ended: make(chan wire.Addr, 1)}
	p := Peers{Router: node, Spawner: s, CancelGrace: time.Second}
	addr, _, err := p.Spawn(t.Context(), nil, wire.Start{}, "", "")
	if err == nil || addr != (wire.Addr{}) {
		t.Fatalf("Spawn() answered with another node's actor: got (%v, %v), want an error", addr, err)
	}
	if acked := <-node.acked; acked || registered || len(s.ended) != 0 {
		t.Errorf("Spawn() with another node's actor: acked %t, registered %t, unregistered %d, want none", acked, registered, len(s.ended))
	}
	<-s.outcomes
}

// TestSpawnBoundsWaitForStarted checks that a node that never answers a start does not hold Spawn() for longer than
// StartTimeout, whatever the Context.
func TestSpawnBoundsWaitForStarted(t *testing.T) {
	t.Parallel()

	node := &startNode{t: t, acked: make(chan bool, 1), silentStart: true}
	s := &startSpawner{register: func() {}, outcomes: make(chan wire.Outcome, 1), ended: make(chan wire.Addr, 1)}
	p := Peers{Router: node, Spawner: s, CancelGrace: time.Second, StartTimeout: 100 * time.Millisecond}
	begin := time.Now()
	if _, _, err := p.Spawn(t.Context(), nil, wire.Start{}, "", ""); err == nil {
		t.Fatal("Spawn() of a node that never answers: got err == nil, want an error")
	}
	if took := time.Since(begin); took > 3*time.Second {
		t.Errorf("Spawn() of a node that never answers: took %v, want about StartTimeout", took)
	}
	<-node.acked
	<-s.outcomes
}

// TestSpawnBoundsSendOfStart checks that a node that does not read the start does not hold Spawn() for longer than
// StartTimeout, whatever the Context.
func TestSpawnBoundsSendOfStart(t *testing.T) {
	t.Parallel()

	node := &startNode{t: t, acked: make(chan bool, 1), deaf: true}
	s := &startSpawner{register: func() {}, outcomes: make(chan wire.Outcome, 1), ended: make(chan wire.Addr, 1)}
	p := Peers{Router: node, Spawner: s, CancelGrace: time.Second, StartTimeout: 100 * time.Millisecond}
	// More than the socket buffers hold.
	start := wire.Start{Arg: make([]byte, 16<<20)}
	begin := time.Now()
	if _, _, err := p.Spawn(t.Context(), nil, start, "", ""); err == nil {
		t.Fatal("Spawn() to a node that does not read: got err == nil, want an error")
	}
	if took := time.Since(begin); took > 3*time.Second {
		t.Errorf("Spawn() to a node that does not read: took %v, want about StartTimeout", took)
	}
	<-s.outcomes
}

// ambiguousStream reports that a write failed after it took all of it, so the other side may have it all.
type ambiguousStream struct{ wire.Stream }

func (ambiguousStream) Write(b []byte) (int, error) { return len(b), io.ErrClosedPipe }
func (ambiguousStream) Reset() error                { return nil }
func (ambiguousStream) Close() error                { return nil }
func (ambiguousStream) SetDeadline(time.Time) error { return nil }

// Read is that of an idle stream whose read deadline passed.
func (ambiguousStream) Read([]byte) (int, error)        { return 0, os.ErrDeadlineExceeded }
func (ambiguousStream) SetReadDeadline(time.Time) error { return nil }

// countingRouter counts the sessions it is asked for, and has none.
type countingRouter struct{ routes *int }

func (r countingRouter) Route(ctx context.Context, _ uint64) (NodeSession, error) {
	*r.routes++
	return nil, errors.E(ctx, errors.CatProcess, errors.TypeNodeDown, errors.New("no session"))
}

// TestDeliverDoesNotResendWhatMayHaveArrived checks that a message is not sent again after a write that failed but may
// have delivered all of it, as a custom transport may report.
func TestDeliverDoesNotResendWhatMayHaveArrived(t *testing.T) {
	routes := 0
	p := Peers{Router: countingRouter{&routes}, Pool: NewPool()}
	defer p.Pool.Close()
	l := &link{Conn: wire.NewConn(ambiguousStream{}), sess: failedRoute{}}
	l.bind(t.Context())
	p.Pool.put(1, l)

	_, err := p.deliver(t.Context(), wire.Addr{Node: 1, ID: 1}, wire.Message{ID: 1, Payload: []byte("once")})
	if err == nil {
		t.Fatal("deliver(): got err == nil, want an error")
	}
	if routes != 0 {
		t.Errorf("deliver(): sent the message again on a new stream after it may have arrived")
	}
}
