package call

import (
	"testing"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/goproc/internal/wire"
)

func TestSend(t *testing.T) {
	t.Parallel()

	nothing := func(*testing.T, *fakeNode, Peers) {}
	tests := []struct {
		name string
		// first is sent before between runs, and second after it.
		first, second string
		// untilSilent ends the first Send once the node received it without answering.
		untilSilent  bool
		between      func(*testing.T, *fakeNode, Peers)
		wantFirstErr bool
		wantSessions int
		wantStreams  int
		wantMsgs     []string
	}{
		{
			name:         "Success: two messages use one stream",
			first:        "a",
			second:       "b",
			between:      nothing,
			wantSessions: 1,
			wantStreams:  1,
			wantMsgs:     []string{"a", "b"},
		},
		{
			name:   "Success: a stream that broke while idle is replaced",
			first:  "a",
			second: "b",
			between: func(_ *testing.T, _ *fakeNode, p Peers) {
				p.Pool.mu.Lock()
				defer p.Pool.mu.Unlock()
				p.Pool.streams[0].Conn.Reset()
			},
			wantSessions: 1,
			wantStreams:  2,
			wantMsgs:     []string{"a", "b"},
		},
		{
			name:   "Success: the streams of a session that ended are dropped",
			first:  "a",
			second: "b",
			between: func(t *testing.T, f *fakeNode, p Peers) {
				p.Pool.mu.Lock()
				sess := p.Pool.streams[0].sess
				p.Pool.mu.Unlock()
				f.drop()
				waitClosed(t, "TestSend", sess)
			},
			wantSessions: 2,
			wantStreams:  2,
			wantMsgs:     []string{"a", "b"},
		},
		{
			name:         "Success: the stream used for a huge message is kept, as it holds no buffers",
			first:        string(make([]byte, 2*sizes.MiB)),
			second:       "b",
			between:      nothing,
			wantSessions: 1,
			wantStreams:  1,
			wantMsgs:     []string{string(make([]byte, 2*sizes.MiB)), "b"},
		},
		{
			name:         "Error: a message that was refused, but its stream is kept",
			first:        "refuse",
			second:       "b",
			between:      nothing,
			wantFirstErr: true,
			wantSessions: 1,
			wantStreams:  1,
			wantMsgs:     []string{"refuse", "b"},
		},
		{
			name:         "Error: stream reset before the answer, so the message is not sent again",
			first:        "hangup",
			second:       "b",
			between:      nothing,
			wantFirstErr: true,
			wantSessions: 1,
			wantStreams:  2,
			wantMsgs:     []string{"hangup", "b"},
		},
		{
			name:         "Error: no answer before the Context ended, so the stream is not kept",
			first:        "silent",
			untilSilent:  true,
			second:       "b",
			between:      nothing,
			wantFirstErr: true,
			wantSessions: 1,
			wantStreams:  2,
			wantMsgs:     []string{"silent", "b"},
		},
	}

	for _, test := range tests {
		ctx := context.Attach(t.Context())
		p, _, dir := newPeers(t, ctx)
		f := newFakeNode(t, ctx, dir, 1, testToken)
		to := wire.Addr{Node: 1, ID: 1}

		firstCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		if test.untilSilent {
			// Ended once the message arrived unanswered, rather than after a time in which it may not have arrived.
			go func() {
				select {
				case <-f.silenced:
					cancel()
				case <-firstCtx.Done():
				}
			}()
		}
		err := p.Send(firstCtx, to, []byte(test.first))
		cancel()
		switch {
		case err == nil && test.wantFirstErr:
			t.Errorf("TestSend(%s): first message: got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantFirstErr:
			t.Errorf("TestSend(%s): first message: got err == %s, want err == nil", test.name, err)
			continue
		}
		test.between(t, f, p)
		if err := p.Send(ctx, to, []byte(test.second)); err != nil {
			t.Errorf("TestSend(%s): second message: got err == %s, want err == nil", test.name, err)
			continue
		}

		sessions, streams, _, msgs := f.stats()
		if sessions != test.wantSessions {
			t.Errorf("TestSend(%s): got %d sessions, want %d", test.name, sessions, test.wantSessions)
		}
		if streams != test.wantStreams {
			t.Errorf("TestSend(%s): got %d streams, want %d", test.name, streams, test.wantStreams)
		}
		if diff := pretty.Compare(test.wantMsgs, msgs); diff != "" {
			t.Errorf("TestSend(%s): -want/+got:\n%s", test.name, diff)
		}
	}
}

func TestSendConcurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Attach(t.Context())
	p, _, dir := newPeers(t, ctx)
	const nodes, senders, each = 6, 120, 20
	fakes := []*fakeNode{}
	for id := uint64(0); id < nodes; id++ {
		fakes = append(fakes, newFakeNode(t, ctx, dir, id, testToken))
	}

	g := sync.Group{}
	for i := 0; i < senders; i++ {
		g.Go(
			ctx,
			func(ctx context.Context) error {
				for j := 0; j < each; j++ {
					if err := p.Send(ctx, wire.Addr{Node: uint64(i+j) % nodes, ID: 1}, []byte("a")); err != nil {
						return err
					}
				}
				return nil
			},
		)
	}
	if err := g.Wait(ctx); err != nil {
		t.Fatalf("TestSendConcurrent: got err == %s, want err == nil", err)
	}

	kept := map[uint64]int{}
	p.Pool.mu.Lock()
	idle := len(p.Pool.streams)
	for _, s := range p.Pool.streams {
		kept[s.node]++
	}
	p.Pool.mu.Unlock()
	for id, n := range kept {
		if n > maxIdleNode {
			t.Errorf("TestSendConcurrent: got %d idle streams to node %d, want at most %d", n, id, maxIdleNode)
		}
	}
	if idle > maxIdle {
		t.Errorf("TestSendConcurrent: got %d idle streams, want at most %d", idle, maxIdle)
	}
	total := 0
	for id, f := range fakes {
		sessions, streams, _, msgs := f.stats()
		total += len(msgs)
		// All senders started at once, so this also checks that they shared one dial.
		if sessions != 1 {
			t.Errorf("TestSendConcurrent: node %d got %d sessions, want 1", id, sessions)
		}
		if streams >= len(msgs) {
			t.Errorf("TestSendConcurrent: node %d got %d streams for %d messages, want fewer", id, streams, len(msgs))
		}
		f.waitOpen(t, "TestSendConcurrent", kept[uint64(id)]) // All others were closed.
	}
	if total != senders*each {
		t.Errorf("TestSendConcurrent: got %d messages, want %d", total, senders*each)
	}
}

func TestExpire(t *testing.T) {
	t.Parallel()

	ctx := context.Attach(t.Context())
	p, _, dir := newPeers(t, ctx)
	p.Pool.timeout = 20 * time.Millisecond
	f := newFakeNode(t, ctx, dir, 1, testToken)
	for i := 1; i <= 2; i++ { // The second round checks that the timer is started again.
		if err := p.Send(ctx, wire.Addr{Node: 1, ID: 1}, []byte("a")); err != nil {
			t.Fatalf("TestExpire: got err == %s, want err == nil", err)
		}
		f.waitOpen(t, "TestExpire", 0)
	}
}

func TestClose(t *testing.T) {
	t.Parallel()

	ctx := context.Attach(t.Context())
	p, _, dir := newPeers(t, ctx)
	f := newFakeNode(t, ctx, dir, 1, testToken)
	to := wire.Addr{Node: 1, ID: 1}
	if err := p.Send(ctx, to, []byte("a")); err != nil {
		t.Fatalf("TestClose: got err == %s, want err == nil", err)
	}
	f.waitOpen(t, "TestClose: before", 1)
	p.Pool.Close()
	f.waitOpen(t, "TestClose: after", 0)

	// This is a Send() that was in progress during the Close().
	if err := p.Send(ctx, to, []byte("b")); err != nil {
		t.Errorf("TestClose: got err == %s, want err == nil", err)
	}
	f.waitOpen(t, "TestClose: message after", 0)
	p.Pool.Close() // Must be harmless.
}

// TestTakeDropsStreamsTheOtherSideEnded checks that a kept stream that the other side ended while it was idle, such as
// one to an actor that exited, is not used again: a message sent on it would be reported as possibly delivered.
func TestTakeDropsStreamsTheOtherSideEnded(t *testing.T) {
	t.Parallel()

	p := NewPool()
	defer p.Close()
	ended, endedPeer := streamPair(t)
	alive, _ := streamPair(t)
	for _, c := range []*wire.Conn{alive, ended} {
		l := &link{Conn: c, sess: failedRoute{}}
		l.bind(t.Context())
		p.put(1, l)
	}
	endedPeer.Close()
	// Waits for the EOF to arrive, which ends the watch of the stream.
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		p.mu.Lock()
		seen := false
		for _, s := range p.streams {
			seen = seen || s.Conn == ended && len(s.alive) == 1
		}
		p.mu.Unlock()
		if seen {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the end of the stream was not seen")
		}
	}

	l, ok := p.take(t.Context(), 1)
	if !ok || l.Conn != alive {
		t.Fatalf("take(): got (%v, %t), want the stream whose other side is still there", l, ok)
	}
	if _, ok := p.take(t.Context(), 1); ok {
		t.Errorf("take(): got another stream, want none")
	}
	// The stream that was taken still works.
	if err := l.Send(wire.Ack{}); err != nil {
		t.Errorf("Send() on the stream that was taken: got err == %v, want nil", err)
	}
}
