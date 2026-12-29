package sock

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"
	"github.com/johnsiilver/goproc/internal/wire"
)

func TestAdmissionRejectsOversizeBeforeReadingBody(t *testing.T) {
	var prefix [4]byte
	binary.LittleEndian.PutUint32(prefix[:], maxAdmission+1)
	if err := readAdmission(bytes.NewReader(prefix[:]), new(wire.Preface)); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("oversized admission: got %v, want a size error before reading the body", err)
	}
}

func TestPrivateEndsAgreeAndFramesFitHalfWindow(t *testing.T) {
	parent, worker := muxConfig(privateParent), muxConfig(privateWorker)
	if parent.AcceptBacklog != worker.AcceptBacklog || parent.MaxMessageSize != worker.MaxMessageSize ||
		parent.MaxReceiveFrameSize != worker.MaxReceiveFrameSize ||
		parent.InitialStreamWindowSize != worker.InitialStreamWindowSize {
		t.Fatalf("private ends differ: parent %+v, worker %+v", parent, worker)
	}
	if parent.MaxMessageSize >= uint32(privateWindow/2) {
		t.Fatalf("private frame = %d, want less than half the %d-byte window", parent.MaxMessageSize, privateWindow)
	}
}

// TestPrivateSessionsOutlastAStoppedPeer checks that neither end of a private session gives up on the other when writing
// to it blocks, as it does while the other is stopped, such as by a debugger or job control, or slowed down, such as by a
// small CPU quota: the worker would end, failing its calls. A peer that ended shows as EOF at once.
func TestPrivateSessionsOutlastAStoppedPeer(t *testing.T) {
	for _, e := range []end{privateWorker, privateParent} {
		if got := muxConfig(e).ConnectionWriteTimeout; got != writeTimeout {
			t.Errorf("write timeout of private end %d = %v, want %v", e, got, writeTimeout)
		}
	}
}

// privatePair returns both ends of a private session.
func privatePair(t *testing.T) (parent, worker *Session) {
	t.Helper()
	ctx := t.Context()
	a, b := net.Pipe()
	t.Cleanup(func() { a.Close(); b.Close() })

	worker, err := newSession(ctx, a, true, privateWorker)
	if err != nil {
		t.Fatal(err)
	}
	parent, err = newSession(ctx, b, false, privateParent)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { worker.Close(); parent.Close() })
	return parent, worker
}

// answer accepts every stream of sess and answers its first Ack. The streams stay open until the session ends.
func answer(sess *Session) <-chan *wire.Conn {
	accepted := make(chan *wire.Conn, privateStreams+1)
	go func() {
		for {
			c, err := sess.Accept()
			if err != nil {
				return
			}
			go func() {
				if _, err := c.Recv[wire.Ack](); err == nil {
					c.Send(wire.Ack{})
				}
			}()
			accepted <- c
		}
	}()
	return accepted
}

// open opens n streams on sess, all held open until the test ends, and waits until each was answered.
func open(t *testing.T, sess *Session, n int) {
	t.Helper()
	conns := make([]*wire.Conn, n)
	for i := range conns {
		c, err := sess.Open(t.Context())
		if err != nil {
			t.Fatalf("open stream %d: %v", i, err)
		}
		t.Cleanup(func() { c.Close() })
		if err := c.Send(wire.Ack{}); err != nil {
			t.Fatalf("send on stream %d: %v", i, err)
		}
		conns[i] = c
	}
	for i, c := range conns {
		if err := c.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Recv[wire.Ack](); err != nil {
			t.Fatalf("stream %d of %d was not answered: %v", i, n, err)
		}
	}
}

// refused opens a stream on sess and reports if the other side reset it rather than answer it or start its handler.
func refused(t *testing.T, sess *Session, started <-chan struct{}) bool {
	t.Helper()
	c, err := sess.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.Send(wire.Ack{}) // Fails if the reset is already in.
	answered := make(chan error, 1)
	go func() {
		_, err := c.Recv[wire.Ack]()
		answered <- err
	}()
	select {
	case err := <-answered:
		if err != nil && !Ended(err) {
			t.Fatal(err)
		}
		return err != nil
	case <-started:
		return false
	case <-time.After(10 * time.Second):
		t.Fatal("the stream was neither answered nor reset")
		return false
	}
}

func TestPrivateWorkerEndDoesNotLimitParentStreams(t *testing.T) {
	t.Parallel()

	parent, worker := privatePair(t)
	answer(worker)
	// More than the backlog and the parent's limit, all open at once: the parent is trusted.
	open(t, parent, privateStreams+1)
}

func TestPrivateSessionQueuesBurstOfAlreadyClosedStreams(t *testing.T) {
	t.Parallel()

	const burst = 512
	parent, worker := privatePair(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for i := range burst {
		c, err := worker.Open(ctx)
		if err != nil {
			t.Fatalf("open stream %d: %v", i, err)
		}
		if err := c.Send(wire.Ack{}); err != nil {
			t.Fatalf("send on stream %d: %v", i, err)
		}
		c.Close()
	}

	got := make(chan error, burst)
	go parent.Serve(ctx, func(c *wire.Conn) {
		defer c.Close()
		_, err := c.Recv[wire.Ack]()
		got <- err
	})
	for i := range burst {
		select {
		case err := <-got:
			if err != nil {
				t.Fatalf("read stream %d: %v", i, err)
			}
		case <-ctx.Done():
			t.Fatalf("received %d of %d streams: %v", i, burst, ctx.Err())
		}
	}
}

func TestPrivateParentEndLimitsWorkerStreams(t *testing.T) {
	t.Parallel()

	parent, worker := privatePair(t)
	accepted := answer(parent)
	open(t, worker, privateStreams)

	// One more fails at once rather than wait, and the session goes on.
	if !refused(t, worker, nil) {
		t.Fatalf("stream %d was answered, want a reset", privateStreams+1)
	}
	if parent.Closed() || worker.Closed() {
		t.Fatal("the session ended when the worker opened too many streams")
	}

	// Closing one at the parent's end makes room for another.
	(<-accepted).Close()
	open(t, worker, 1)
}

func TestPrivateParentEndLimitsHandlersThatOutlastStreams(t *testing.T) {
	t.Parallel()

	parent, worker := privatePair(t)
	started := make(chan struct{}, privateStreams+1)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	go parent.Serve(t.Context(), func(c *wire.Conn) {
		defer c.Close()
		started <- struct{}{}
		<-release
	})

	conns := make([]*wire.Conn, privateStreams)
	for i := range conns {
		c, err := worker.Open(t.Context())
		if err != nil {
			t.Fatalf("open stream %d: %v", i, err)
		}
		conns[i] = c
	}
	for i := range privateStreams {
		select {
		case <-started:
		case <-time.After(10 * time.Second):
			t.Fatalf("only %d handlers started", i)
		}
	}
	// The worker gives up on every stream while its handler still waits.
	for _, c := range conns {
		c.Reset()
	}
	for deadline := time.Now().Add(10 * time.Second); parent.mux.(splatSession).NumStreams() > 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d reset streams are still open at the parent's end", parent.mux.(splatSession).NumStreams())
		}
	}

	if !refused(t, worker, started) {
		t.Fatalf("handler %d started, want the stream reset", privateStreams+1)
	}
	if parent.Closed() || worker.Closed() {
		t.Fatal("the session ended when the worker had too many handlers")
	}

	// Once a handler returns, another stream is handled. It returns just after it takes the release.
	release <- struct{}{}
	for deadline := time.Now().Add(10 * time.Second); refused(t, worker, started); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no stream was handled after a handler returned")
		}
	}
}

func TestPrivateSessionFramesFitReceiveWindow(t *testing.T) {
	t.Parallel()

	const timeout = 5 * time.Second
	server, client := privatePair(t)

	out, err := client.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	in, err := server.Accept()
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte{0xab}, 262132)
	send := make(chan error, 1)
	go func() { send <- out.Send(wire.Item{Payload: want}) }()

	type result struct {
		item wire.Item
		err  error
	}
	received := make(chan result, 1)
	go func() {
		item, err := in.Recv[wire.Item]()
		received <- result{item: item, err: err}
	}()

	select {
	case err := <-send:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(timeout):
		t.Fatal("private session send stalled")
	}
	select {
	case got := <-received:
		if got.err != nil {
			t.Fatal(got.err)
		}
		defer got.item.Release()
		if !bytes.Equal(got.item.Payload, want) {
			t.Fatalf("received %d bytes, want %d", len(got.item.Payload), len(want))
		}
	case <-time.After(timeout):
		t.Fatal("private session receive stalled")
	}
}

func TestFinish(t *testing.T) {
	t.Parallel()

	const timeout = 5 * time.Second
	ctx := t.Context()
	a, b := net.Pipe()
	t.Cleanup(func() { a.Close(); b.Close() })

	client, err := newSession(ctx, a, true, direct)
	if err != nil {
		t.Fatal(err)
	}
	server, err := newSession(ctx, b, false, direct)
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

// TestPrivateParentEndSharesBudget checks that the workers of a jail policy together cannot have more handlers running
// at the parent's end than the budget of the policy, however many workers it has.
func TestPrivateParentEndSharesBudget(t *testing.T) {
	t.Parallel()

	const size = 3
	budget := NewBudget(size)
	started := make(chan struct{}, size+1)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	handle := func(c *wire.Conn) {
		defer c.Close()
		started <- struct{}{}
		<-release
	}
	var workers []*Session
	for range 2 {
		parent, worker := privatePair(t)
		go parent.ServeWithin(t.Context(), budget, handle)
		workers = append(workers, worker)
	}
	for i := range size {
		c, err := workers[i%2].Open(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		c.Send(wire.Ack{})
		select {
		case <-started:
		case <-time.After(10 * time.Second):
			t.Fatalf("only %d handlers started", i)
		}
	}
	for i, w := range workers {
		if !refused(t, w, started) {
			t.Errorf("worker %d: a handler started past the budget of the policy, want the stream reset", i)
		}
	}

	// Once a handler returns, another worker's stream is handled.
	release <- struct{}{}
	for deadline := time.Now().Add(10 * time.Second); refused(t, workers[1], started); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no stream was handled after a handler returned")
		}
	}
}
