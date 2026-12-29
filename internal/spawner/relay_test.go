package spawner

import (
	"io"
	"net"
	"os"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/wire"
	"github.com/johnsiilver/goproc/jail"
)

// stalledCaller is a caller that closed its stream: it reads EOF and never reads what is written to it again, like a
// splat stream after Close().
type stalledCaller struct {
	mu       sync.Mutex
	deadline time.Time
	changed  chan struct{}
	reset    chan struct{}
	once     sync.Once
}

func newStalledCaller() *stalledCaller {
	return &stalledCaller{changed: make(chan struct{}), reset: make(chan struct{})}
}

func (s *stalledCaller) Read([]byte) (int, error) { return 0, io.EOF }

func (s *stalledCaller) Write([]byte) (int, error) {
	for {
		s.mu.Lock()
		deadline, changed := s.deadline, s.changed
		s.mu.Unlock()
		var expired <-chan time.Time
		if !deadline.IsZero() {
			timer := time.NewTimer(time.Until(deadline))
			defer timer.Stop()
			expired = timer.C
		}
		select {
		case <-s.reset:
			return 0, io.ErrClosedPipe
		case <-expired:
			return 0, os.ErrDeadlineExceeded
		case <-changed:
		}
	}
}

func (s *stalledCaller) SetWriteDeadline(t time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deadline = t
	close(s.changed)
	s.changed = make(chan struct{})
	return nil
}

func (s *stalledCaller) SetDeadline(t time.Time) error   { return s.SetWriteDeadline(t) }
func (s *stalledCaller) SetReadDeadline(time.Time) error { return nil }
func (s *stalledCaller) Close() error                    { return s.Reset() }
func (s *stalledCaller) CloseWrite() error               { return nil }
func (s *stalledCaller) Reset() error {
	s.once.Do(func() { close(s.reset) })
	return nil
}

// chattyWorker keeps sending a large result until its stream is reset.
type chattyWorker struct {
	reset chan struct{}
	once  sync.Once
}

func (w *chattyWorker) Read(p []byte) (int, error) {
	select {
	case <-w.reset:
		return 0, io.ErrClosedPipe
	default:
		return len(p), nil
	}
}

func (w *chattyWorker) Write(p []byte) (int, error)      { return len(p), nil }
func (w *chattyWorker) SetDeadline(time.Time) error      { return nil }
func (w *chattyWorker) SetReadDeadline(time.Time) error  { return nil }
func (w *chattyWorker) SetWriteDeadline(time.Time) error { return nil }
func (w *chattyWorker) Close() error                     { return w.Reset() }
func (w *chattyWorker) CloseWrite() error                { return nil }
func (w *chattyWorker) Reset() error {
	w.once.Do(func() { close(w.reset) })
	return nil
}

func TestRelayEndsWhenCallerStopsReading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		caller := wire.NewConn(newStalledCaller())
		worker := wire.NewConn(&chattyWorker{reset: make(chan struct{})})
		done := make(chan struct{})
		go func() {
			defer close(done)
			relay(caller, worker, func(f func()) { go f() }, time.Second)
		}()
		select {
		case <-done:
		case <-time.After(time.Minute):
			t.Fatal("relay stayed blocked writing to a caller that stopped reading")
		}
	})
}

// silentWorker never answers, like a worker whose function ignores that it was canceled. Its reads end at their
// deadline or when it is reset.
type silentWorker struct {
	mu       sync.Mutex
	deadline time.Time
	changed  chan struct{}
	reset    chan struct{}
	once     sync.Once
}

func (w *silentWorker) Read([]byte) (int, error) {
	for {
		w.mu.Lock()
		deadline, changed := w.deadline, w.changed
		w.mu.Unlock()
		var expired <-chan time.Time
		if !deadline.IsZero() {
			timer := time.NewTimer(time.Until(deadline))
			defer timer.Stop()
			expired = timer.C
		}
		select {
		case <-w.reset:
			return 0, io.ErrClosedPipe
		case <-expired:
			return 0, os.ErrDeadlineExceeded
		case <-changed:
		}
	}
}

func (w *silentWorker) SetReadDeadline(t time.Time) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.deadline = t
	close(w.changed)
	w.changed = make(chan struct{})
	return nil
}

func (w *silentWorker) Write(p []byte) (int, error)      { return len(p), nil }
func (w *silentWorker) SetDeadline(t time.Time) error    { return w.SetReadDeadline(t) }
func (w *silentWorker) SetWriteDeadline(time.Time) error { return nil }
func (w *silentWorker) Close() error                     { return w.Reset() }
func (w *silentWorker) CloseWrite() error                { return nil }
func (w *silentWorker) Reset() error {
	w.once.Do(func() { close(w.reset) })
	return nil
}

// TestRelayEndsWhenWorkerDoesNotAnswerCancel checks that a relay whose caller is done does not wait forever for a worker
// that never answers.
func TestRelayEndsWhenWorkerDoesNotAnswerCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		caller := wire.NewConn(newStalledCaller())
		worker := wire.NewConn(&silentWorker{changed: make(chan struct{}), reset: make(chan struct{})})
		done := make(chan struct{})
		go func() {
			defer close(done)
			relay(caller, worker, func(f func()) { go f() }, time.Second)
		}()
		select {
		case <-done:
		case <-time.After(time.Minute):
			t.Fatal("relay stayed blocked reading from a worker that does not answer")
		}
	})
}

type unixStream struct{ *net.UnixConn }

func (s unixStream) Reset() error { return s.Close() }

// connPair returns the two ends of a stream.
func connPair(t *testing.T) (a, b *wire.Conn) {
	t.Helper()
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("Socketpair: %s", err)
	}
	var conns [2]*wire.Conn
	for i, fd := range fds {
		f := os.NewFile(uintptr(fd), "pair")
		c, err := net.FileConn(f)
		f.Close()
		if err != nil {
			t.Fatalf("FileConn: %s", err)
		}
		u := c.(*net.UnixConn)
		u.SetDeadline(time.Now().Add(10 * time.Second))
		conns[i] = wire.NewConn(unixStream{UnixConn: u})
		t.Cleanup(func() { u.Close() })
	}
	return conns[0], conns[1]
}

// TestRouteRefusalIsReported checks that a worker that may not route a stream is told why, instead of seeing the
// stream break.
func TestRouteRefusalIsReported(t *testing.T) {
	s, target := newRegistry(t)
	s.ctx = t.Context()
	s.args = Args{StartTimeout: time.Second, Jails: map[string]jail.Policy{"locked": {}}}
	from := &process{id: 2, jail: "locked"}
	caller, spawner := connPair(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.serveRoute(from, wire.Hello{Role: wire.RoleRoute, NodeID: target.id, Routed: wire.RoleStart}, spawner)
	}()
	ack, err := caller.Recv[wire.Ack]()
	if err != nil {
		t.Fatalf("serveRoute() without a lease: got err == %s, want an Ack", err)
	}
	if err := ack.Error(t.Context()); !errors.IsType(err, errors.TypeBadArgs) {
		t.Errorf("serveRoute() without a lease: got %v, want errors.TypeBadArgs", err)
	}
	<-done
}
