package goproc

import (
	"bytes"
	"fmt"
	"net"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/gostdlib/base/context"
	splat "github.com/johnsiilver/splat"

	"github.com/johnsiilver/goproc/codec"
	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/transport"
)

// muxSessions counts the sessions that otherMux started in this process.
var muxSessions atomic.Int64

// otherMux is a transport.Mux that goproc does not know: its streams hide the fast paths of the default muxer, and it
// only has the optional Syncer.
type otherMux struct{}

func (otherMux) Session(ctx context.Context, conn net.Conn, config transport.Config) (transport.Session, error) {
	muxSessions.Add(1)
	c := splat.DefaultConfig()
	c.EnableKeepAlive = false
	start := splat.Server
	if config.Client {
		start = splat.Client
	}
	s, err := start(ctx, conn, c, nil)
	if err != nil {
		return nil, err
	}
	return otherSession{s}, nil
}

type otherSession struct{ s *splat.Session }

func (o otherSession) Open(ctx context.Context) (transport.Stream, error) {
	st, err := o.s.OpenStream(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", transport.ErrEnded, err)
	}
	return otherStream{st}, nil
}

func (o otherSession) Accept() (transport.Stream, error) {
	st, err := o.s.AcceptStream()
	if err != nil {
		return nil, err
	}
	return otherStream{st}, nil
}

func (o otherSession) Close() error          { return o.s.Close() }
func (o otherSession) Done() <-chan struct{} { return o.s.CloseChan() }

func (o otherSession) Sync(context.Context) error {
	_, err := o.s.Ping()
	return err
}

// otherStream has only the methods of a transport.Stream.
type otherStream struct{ transport.Stream }

// sessionsFn reports how many sessions otherMux started in the process that it runs in. With n > 0 it first calls
// itself in another process, which makes this one start a session with that one.
func sessionsFn(ctx context.Context, n int) (int64, error) {
	if n > 0 {
		if r := <-Go(ctx, sessionsFn, n-1); r.Err != nil {
			return 0, r.Err
		}
	}
	return muxSessions.Load(), nil
}

func TestTransport(t *testing.T) {
	t.Parallel()

	isolated, _ := newRuntime(t, WithTransport(otherMux{}))
	shared, _ := newRuntime(t, WithTransport(otherMux{}), WithShared(2))
	for mode, ctx := range map[string]context.Context{"isolated": isolated, "shared": shared} {
		// The worker's session with this process, and in the nested call the one with the other worker.
		for depth, want := range []int64{1, 2} {
			if r := <-Go(ctx, sessionsFn, depth); r.Err != nil || r.V < want {
				t.Errorf("TestTransport(%s): sessions started with the transport at depth %d: got (%d, %v), want >= %d", mode, depth, r.V, r.Err, want)
			}
		}

		// Actors, monitors and replies use the transport's streams as well.
		pid, exits, err := SpawnMonitor(ctx, workerFn, "")
		if err != nil {
			t.Fatalf("TestTransport(%s): SpawnMonitor(): got err == %s, want err == nil", mode, err)
		}
		if err := pid.Send(ctx, command{Append: 7}); err != nil {
			t.Errorf("TestTransport(%s): Send(): got err == %s, want err == nil", mode, err)
		}
		if r := <-pid.Ask(ctx, list); r.Err != nil || len(r.V) != 1 || r.V[0] != 7 {
			t.Errorf("TestTransport(%s): Ask(): got (%v, %v), want ([7], nil)", mode, r.V, r.Err)
		}
		if err := pid.Stop(ctx); err != nil {
			t.Errorf("TestTransport(%s): Stop(): got err == %s, want err == nil", mode, err)
		}
		if exit := <-exits; exit.Kind != ExitStopped {
			t.Errorf("TestTransport(%s): got exit %v, want %v", mode, exit.Kind, ExitStopped)
		}
	}
}

// configuredMux has configuration, which other processes would not have.
type configuredMux struct {
	otherMux

	Window int
}

func TestWithTransportValidation(t *testing.T) {
	ctx := context.Attach(t.Context())
	for name, m := range map[string]transport.Mux{
		"pointer, whose zero value is nil": &otherMux{},
		"not the zero value of its type":   configuredMux{Window: 1},
	} {
		if r, err := New(ctx, WithTransport(m)); err == nil || !errors.IsType(err, errors.TypeBadArgs) {
			if r != nil {
				r.Close(ctx)
			}
			t.Errorf("TestWithTransportValidation(%s): got err == %v, want errors.TypeBadArgs", name, err)
		}
	}
}

// view is decoded in place by viewCodec, so a view received from another process is the buffer it arrived in.
type view []byte

// retainedViews counts the views that viewCodec decoded in place in this process.
var retainedViews atomic.Int64

// viewCodec handles views only, and keeps the buffer that it decodes one from.
type viewCodec struct{}

func (viewCodec) Handles(t reflect.Type) bool { return t == reflect.TypeFor[view]() }

func (viewCodec) Append(dst []byte, v any) ([]byte, error) {
	return append(dst, v.(view)...), nil
}

func (viewCodec) Unmarshal(b []byte, v any) error {
	*v.(*view) = bytes.Clone(b)
	return nil
}

func (viewCodec) UnmarshalRetained(b []byte, v any) (bool, error) {
	*v.(*view) = b
	retainedViews.Add(1)
	return true, nil
}

// pattern is the view that viewFn and viewsFn expect for i.
func pattern(i int) view {
	b := make(view, 64<<10)
	for j := range b {
		b[j] = byte(i*31 + j)
	}
	return b
}

// viewFn returns the view that it got.
func viewFn(ctx context.Context, in view) (view, error) {
	return in, nil
}

// viewsFn keeps the views it receives, which are decoded in place, and only checks them when it has n: if goproc reused
// the buffer of one, it would have changed since.
func viewsFn(ctx context.Context, n int, mailbox <-chan view) error {
	var kept []view
	for v := range mailbox {
		kept = append(kept, v)
		if len(kept) == n {
			break
		}
	}
	for i, v := range kept {
		if !bytes.Equal(v, pattern(i)) {
			return fmt.Errorf("view %d changed after it was decoded in place", i)
		}
	}
	if retainedViews.Load() < int64(n) {
		return fmt.Errorf("decoded %d views in place, want at least %d", retainedViews.Load(), n)
	}
	return nil
}

func TestRetainingCodec(t *testing.T) {
	t.Parallel()

	type mixed = codec.Either[viewCodec, codec.Gob]
	isolated, _ := newRuntime(t, WithCodec(mixed{}))
	shared, _ := newRuntime(t, WithCodec(mixed{}), WithShared(1))
	for mode, ctx := range map[string]context.Context{"isolated": isolated, "shared": shared} {
		before := retainedViews.Load()
		for i := range 3 {
			if r := <-Go(ctx, viewFn, pattern(i)); r.Err != nil || !bytes.Equal(r.V, pattern(i)) {
				t.Errorf("TestRetainingCodec(%s): Go(viewFn): got err == %v or another view, want pattern(%d)", mode, r.Err, i)
			}
		}
		if got := retainedViews.Load() - before; got < 3 {
			t.Errorf("TestRetainingCodec(%s): decoded %d results in place, want 3", mode, got)
		}
		// Gob still handles the other types.
		if r := <-Go(ctx, doubleFn, 21); r.Err != nil || r.V != 42 {
			t.Errorf("TestRetainingCodec(%s): Go(doubleFn): got (%d, %v), want (42, nil)", mode, r.V, r.Err)
		}

		const n = 32
		pid, exits, err := SpawnMonitor(ctx, viewsFn, n, WithMailbox(1))
		if err != nil {
			t.Fatalf("TestRetainingCodec(%s): SpawnMonitor(): got err == %s, want err == nil", mode, err)
		}
		for i := range n {
			if err := pid.Send(ctx, pattern(i)); err != nil {
				t.Fatalf("TestRetainingCodec(%s): Send(%d): got err == %s, want err == nil", mode, i, err)
			}
		}
		if exit := <-exits; exit.Kind != ExitNormal {
			t.Errorf("TestRetainingCodec(%s): got exit %v (%v), want %v", mode, exit.Kind, exit.Err, ExitNormal)
		}
	}
}
