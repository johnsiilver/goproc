package call

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/wire"
)

func TestRelease(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// outcome is what the lease is released with. UnknownOutcome makes the caller die instead.
		outcome  wire.Outcome
		want     wire.Outcome
		wantExit string
	}{
		{name: "Success: done is released without waiting for the spawner", outcome: wire.OutcomeDone, want: wire.OutcomeDone},
		{name: "Success: detached is released without waiting for the spawner", outcome: wire.OutcomeDetached, want: wire.OutcomeDetached},
		{name: "Success: abandoned is released without waiting for the spawner", outcome: wire.OutcomeAbandoned, want: wire.OutcomeAbandoned},
		{name: "Success: lost waits for how the process exited", outcome: wire.OutcomeLost, want: wire.OutcomeLost, wantExit: fakeExit},
		{name: "Success: a caller that dies holding the lease abandons it", want: wire.OutcomeAbandoned},
	}

	for _, test := range tests {
		ctx := context.Attach(t.Context())
		f, root := newFakeSpawner(t, ctx)
		outbox := NewOutbox(ctx)
		r := Remote{Root: root, CancelGrace: time.Second, Outbox: outbox}
		lease, err := r.Lease(ctx, "")
		if err != nil {
			t.Errorf("TestRelease(%s): Lease(): got err == %s, want err == nil", test.name, err)
			continue
		}
		if lease.Node() != 7 {
			t.Errorf("TestRelease(%s): got node %d, want 7", test.name, lease.Node())
		}

		var exit string
		switch test.outcome {
		case wire.UnknownOutcome:
			root.Close()
			close(f.gate)
		case wire.OutcomeLost:
			close(f.gate) // Release() waits for the answer.
			exit = lease.Release(test.outcome)
		default:
			// The spawner has not even read the Release yet, so Release() did not wait for it.
			exit = lease.Release(test.outcome)
			if n := len(outbox.Conns()); n != 1 {
				t.Errorf("TestRelease(%s): got %d streams in the outbox, want 1", test.name, n)
			}
			close(f.gate)
		}

		if got := <-f.outcomes; got != test.want {
			t.Errorf("TestRelease(%s): the spawner got %s, want %s", test.name, got, test.want)
		}
		if exit != test.wantExit {
			t.Errorf("TestRelease(%s): got exit %q, want %q", test.name, exit, test.wantExit)
		}
		// The stream leaves the outbox once the spawner closed it.
		for deadline := time.Now().Add(10 * time.Second); len(outbox.Conns()) != 0; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Errorf("TestRelease(%s): the outbox still has a stream", test.name)
				break
			}
		}
	}
}

// TestCanceledKeepsCause checks that the error for a call whose ctx ended keeps a cause that wraps context.Canceled,
// which tells why it ended, and only leaves out one that is ctx.Err() itself.
func TestCanceledKeepsCause(t *testing.T) {
	wrapped := fmt.Errorf("shutting down: %w", context.Canceled)
	for _, test := range []struct {
		name  string
		cause error
		want  string
	}{
		{name: "wrapping context.Canceled", cause: wrapped, want: "context canceled: shutting down: context canceled"},
		{name: "none", want: "context canceled"},
	} {
		ctx, cancel := context.WithCancelCause(context.Background())
		cancel(test.cause)
		err := Canceled(ctx)
		if !errors.IsType(err, errors.TypeCanceled) || !errors.Is(err, context.Canceled) || test.cause != nil && !errors.Is(err, test.cause) {
			t.Errorf("%s: Canceled() = %v, want errors.TypeCanceled matching context.Canceled and the cause", test.name, err)
		}
		if !strings.Contains(err.Error(), test.want) || strings.Count(err.Error(), "context canceled") != strings.Count(test.want, "context canceled") {
			t.Errorf("%s: Canceled() = %q, want %q", test.name, err, test.want)
		}
	}
}
