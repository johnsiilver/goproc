package goproc

import (
	"testing"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"
)

// These benchmarks measure calls that a child process makes, which is where nested calls and actor-to-actor messages
// come from. The whole loop runs in a child, in one call from this process, so the time per operation is the child's.
// The allocations that -benchmem reports are those of this process only: for BenchmarkNestedGo that is the spawner's
// share of each call (the lease), for BenchmarkPeerAsk nearly nothing. They use only the public API, so that the same
// file builds against earlier versions of goproc.

// nestedEchoFn calls echoFn in another process n times, one after the other, with 64 bytes.
func nestedEchoFn(ctx context.Context, n int) (int, error) {
	p := payload(64)
	for i := 0; i < n; i++ {
		if r := <-Go(ctx, echoFn, p); r.Err != nil {
			return i, r.Err
		}
	}
	return n, nil
}

// askLoop tells askerFn to ask Target for an echo of 64 bytes N times, and then to reply on Done.
type askLoop struct {
	Target Pid[echoMsg]
	N      int
	Done   ReplyTo[int]
}

// askerFn runs the askLoops it receives.
func askerFn(ctx context.Context, _ struct{}, mailbox <-chan askLoop) error {
	ask := askEcho(payload(64))
	for m := range chans.Iter(ctx, mailbox) {
		done := 0
		for ; done < m.N; done++ {
			if r := <-m.Target.Ask(ctx, ask); r.Err != nil {
				break
			}
		}
		if err := m.Done.Send(ctx, done); err != nil {
			return err
		}
	}
	return nil
}

// BenchmarkNestedGo measures Go from a child process to a shared process: a lease from the spawner in the original
// process, the call on another child, and the release.
func BenchmarkNestedGo(b *testing.B) {
	ctx := benchRuntime(b, WithShared(2))
	if r := <-Go(ctx, nestedEchoFn, 1); r.Err != nil { // Wait for both processes to be ready.
		b.Fatal(r.Err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	r := <-Go(ctx, nestedEchoFn, b.N)
	switch {
	case r.Err != nil:
		b.Fatal(r.Err)
	case r.V != b.N:
		b.Fatalf("made %d calls, want %d", r.V, b.N)
	}
}

// BenchmarkPeerAsk measures Pid.Ask from an actor to an actor in another child process, which replies to it.
func BenchmarkPeerAsk(b *testing.B) {
	ctx := benchRuntime(b) // Each actor has its own process.
	target, err := Spawn(ctx, echoActorFn, struct{}{})
	if err != nil {
		b.Fatal(err)
	}
	asker, err := Spawn(ctx, askerFn, struct{}{})
	if err != nil {
		b.Fatal(err)
	}
	loop := func(n int) func(ReplyTo[int]) askLoop {
		return func(r ReplyTo[int]) askLoop { return askLoop{Target: target, N: n, Done: r} }
	}
	if r := <-asker.Ask(ctx, loop(1)); r.Err != nil || r.V != 1 { // Sets up the session between the two.
		b.Fatalf("got (%d, %v), want (1, nil)", r.V, r.Err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	r := <-asker.Ask(ctx, loop(b.N))
	switch {
	case r.Err != nil:
		b.Fatal(r.Err)
	case r.V != b.N:
		b.Fatalf("made %d asks, want %d", r.V, b.N)
	}
}
