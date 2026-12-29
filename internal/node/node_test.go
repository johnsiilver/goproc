package node

import (
	"net"
	"os"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/goproc/codec"
	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/call"
	"github.com/johnsiilver/goproc/internal/target"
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

func TestQuestionAnswerHonorsContext(t *testing.T) {
	asker, conn := pair(t)
	defer asker.Close()
	defer conn.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	err := (&question{conn: conn}).answer(ctx, make([]byte, 1<<20))
	timeout, ok := err.(net.Error)
	if err == nil || (!errors.Is(err, context.DeadlineExceeded) && (!ok || !timeout.Timeout())) {
		t.Fatalf("answer with an unread asker = %v, want a context or write timeout", err)
	}
}

func TestActorRunDoesNotStartAfterEnd(t *testing.T) {
	t.Parallel()

	started := make(chan struct{}, 1)
	fn := reflect.ValueOf(func(context.Context, struct{}, <-chan struct{}) error {
		started <- struct{}{}
		return nil
	})
	a := &Actor{
		n:       &node{config: wire.Welcome{}, actors: map[uint64]*Actor{}, finished: make(chan struct{})},
		ctx:     context.Background(),
		fn:      fn,
		arg:     reflect.ValueOf(struct{}{}),
		mailbox: reflect.MakeChan(reflect.ChanOf(reflect.BothDir, reflect.TypeFor[struct{}]()), 0),
		done:    make(chan struct{}),
		ended:   true,
	}
	a.run()
	select {
	case <-started:
		t.Fatal("Actor.run invoked the function after the actor had ended")
	default:
	}
}

func TestWaitGoneReadsThroughPendingMessages(t *testing.T) {
	left, right := pair(t)
	if err := right.Send(wire.Ack{}); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		waitGone(left)
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("waitGone returned after a message before EOF")
	case <-time.After(25 * time.Millisecond):
	}
	right.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("waitGone did not return after peer closed")
	}
}

func TestInternalStartupTimeoutIsNotCallerCancellation(t *testing.T) {
	parent := context.Background()
	internal, cancel := context.WithDeadline(parent, time.Now().Add(-time.Second))
	defer cancel()
	err := internalStartupError(parent, internal, call.Canceled(internal), errors.TypeNodeDown, "register a call")
	if errors.IsType(err, errors.TypeCanceled) || !errors.IsType(err, errors.TypeNodeDown) {
		t.Fatalf("internal timeout = %v, want NodeDown rather than caller cancellation", err)
	}
	// A caller that checks for its own deadline first must not mistake this for it, also in another process.
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(errors.FromRemote(parent, errors.ToRemote(err)), context.DeadlineExceeded) {
		t.Fatalf("internal timeout = %v, want it to not match context.DeadlineExceeded", err)
	}

	caller, cancelCaller := context.WithCancel(context.Background())
	cancelCaller()
	internal, cancelInternal := context.WithCancel(caller)
	defer cancelInternal()
	err = internalStartupError(caller, internal, call.Canceled(internal), errors.TypeNodeDown, "register a call")
	if !errors.IsType(err, errors.TypeCanceled) {
		t.Fatalf("caller cancellation = %v, want Canceled", err)
	}
}

func TestParentDeathWaitsForReparentingBeforeDirectoryCleanup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "sockets")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "n2.sock"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	calls := 0
	cleanupNodeDirectoryWith(t.Context(), wire.Env{Dir: dir, NodeID: 1, ParentPID: 9}, func() int {
		calls++
		if calls == 1 {
			return 9
		}
		return 1
	})
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("parent-death cleanup left the directory: %v", err)
	}
}

func TestActorDrainIncludesPendingReplyStreams(t *testing.T) {
	asker, conn := pair(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	a := &Actor{
		addr:    wire.Addr{Node: 1, ID: 1, Msg: target.TypeFor[int]()},
		ctx:     ctx,
		mailbox: reflect.MakeChan(reflect.ChanOf(reflect.BothDir, reflect.TypeFor[int]()), 1),
		done:    make(chan struct{}),
	}
	n := &node{
		codec:   codec.Gob{},
		actors:  map[uint64]*Actor{1: a},
		replies: map[uint64]*question{},
	}
	a.n = n
	payload, err := codec.Gob{}.Append(nil, 1)
	if err != nil {
		t.Fatal(err)
	}

	handled := make(chan struct{})
	go func() {
		defer close(handled)
		in := &reader[wire.Message]{ctx: ctx, cancel: cancel, conn: conn}
		n.handle(ctx, in, wire.Message{ID: 1, Msg: a.addr.Msg, Payload: payload, ReplyID: 9})
	}()
	if ack, err := asker.Recv[wire.Ack](); err != nil || ack.Failed {
		t.Fatalf("delivery ack = (%+v, %v), want success", ack, err)
	}

	found := false
	for _, c := range a.drainStreams(nil) {
		found = found || c == conn
	}
	if !found {
		t.Error("the stream waiting for the actor's reply is not drained before the worker may retire")
	}
	close(a.done)
	<-handled
}

func double(_ context.Context, i int) (int, error) { return 2 * i, nil }

// TestNestedSessionIsNotLimited checks that a session whose stream the parent marked as nested, as it does for one that
// a worker routes, is not held by MaxConcurrent even if the Open says it is not nested: a worker must not take the
// places of the calls of the parent.
func TestNestedSessionIsNotLimited(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fn, err := target.New(double)
	if err != nil {
		t.Fatal(err)
	}
	n := &node{
		codec:    codec.Gob{},
		limited:  context.Pool(ctx).Limited(ctx, "test", 1),
		streams:  map[*wire.Conn]struct{}{},
		finished: make(chan struct{}),
	}
	// The one place is taken until the test ends.
	taken := make(chan struct{})
	n.limited.Submit(ctx, func() { close(taken); <-ctx.Done() })
	<-taken

	caller, conn := pair(t)
	go n.serve(ctx, conn)
	payload, err := codec.Gob{}.Append(nil, 21)
	if err != nil {
		t.Fatal(err)
	}
	caller.Send(wire.Hello{Role: wire.RoleSession, Nested: true})
	caller.Send(wire.Open{Func: fn})
	caller.Send(wire.Item{Payload: payload})
	caller.SetReadDeadline(time.Now().Add(2 * time.Second))
	if r, err := caller.Recv[wire.Result](); err != nil || r.Failed {
		t.Fatalf("nested session while all places are taken: got (%+v, %v), want a result", r, err)
	}
}

// TestActorIDsAreNotGuessable checks that the address of one actor of a process says nothing about that of the next.
func TestActorIDsAreNotGuessable(t *testing.T) {
	n := &node{actors: map[uint64]*Actor{}}
	mailbox := reflect.MakeChan(reflect.ChanOf(reflect.BothDir, reflect.TypeFor[int]()), 1)
	seen := map[uint64]bool{}
	var last uint64
	for range 64 {
		a := n.add(t.Context(), "actor", reflect.Value{}, reflect.Value{}, mailbox)
		id := a.addr.ID
		if id == 0 || seen[id] || id == last+1 || id < 1<<32 {
			t.Fatalf("actor ID %d after %d: want IDs that cannot be guessed", id, last)
		}
		seen[id] = true
		last = id
	}
}

// TestReplyIDsCannotBeTakenOver checks that a question cannot take the reply ID of another one, which a responder that
// was passed it could otherwise use to have the reply meant for the asker sent to itself, while the question waits or
// after it ended.
func TestReplyIDsCannotBeTakenOver(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	a := &Actor{
		addr:    wire.Addr{Node: 1, ID: 1, Msg: target.TypeFor[int]()},
		ctx:     ctx,
		mailbox: reflect.MakeChan(reflect.ChanOf(reflect.BothDir, reflect.TypeFor[int]()), 8),
		done:    make(chan struct{}),
	}
	n := &node{codec: codec.Gob{}, actors: map[uint64]*Actor{1: a}, replies: map[uint64]*question{}}
	a.n = n
	payload, err := codec.Gob{}.Append(nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	ask := func() (func() (wire.Reply, error), error) {
		return n.BeginAsk(ctx, wire.Message{ID: 1, Msg: a.addr.Msg, Payload: payload, ReplyID: 9})
	}

	wait, err := ask()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ask(); err == nil {
		t.Error("BeginAsk() with the reply ID of a question that waits: got err == nil, want an error")
	}
	if err := n.Answer(ctx, wire.Answer{ReplyID: 9, Payload: []byte("x")}); err != nil {
		t.Fatalf("Answer(): got err == %v, want nil", err)
	}
	if r, err := wait(); err != nil || string(r.Payload) != "x" {
		t.Fatalf("the asker got (%q, %v), want its reply", r.Payload, err)
	}
	if _, err := ask(); err == nil {
		t.Error("BeginAsk() with the reply ID of a question that was answered: got err == nil, want an error")
	}
}
