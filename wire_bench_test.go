package goproc

import (
	"testing"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/generics/promises"
	"github.com/gostdlib/base/values/sizes"
)

// These benchmarks sweep the size of what crosses to another process, so that the cost of encoding and copying bytes
// can be told apart from the fixed cost of each operation, such as getting a connection.

// payloadSizes are the payload sizes every *Payload benchmark runs with. The names sort in size order.
var payloadSizes = []struct {
	name string
	n    int
}{
	{name: "size=64B", n: 64}, // sizes has no byte constant: sizes.Byte counts bits.
	{name: "size=4KiB", n: 4 * sizes.KiB},
	{name: "size=256KiB", n: 256 * sizes.KiB},
	{name: "size=4MiB", n: 4 * sizes.MiB},
}

// payload returns n bytes that are not all zero.
func payload(n int) []byte {
	p := make([]byte, n)
	for i := range p {
		p[i] = byte(i)
	}
	return p
}

// echoFn returns its input, so that the payload crosses both ways.
func echoFn(ctx context.Context, in []byte) ([]byte, error) { return in, nil }

// echoMsg is a message for echoActorFn.
type echoMsg struct {
	Data  []byte
	Reply ReplyTo[[]byte] // If set, Data is sent back.
}

// echoActorFn receives messages until it is stopped, and replies with the data of those that ask for it.
func echoActorFn(ctx context.Context, _ struct{}, mailbox <-chan echoMsg) error {
	for m := range chans.Iter(ctx, mailbox) {
		if !m.Reply.Valid() {
			continue
		}
		if err := m.Reply.Send(ctx, m.Data); err != nil {
			return err
		}
	}
	return nil
}

// benchRuntime returns a Context with a new Runtime attached, which is closed when the benchmark ends.
func benchRuntime(b *testing.B, options ...Option) context.Context {
	b.Helper()
	ctx := context.Background()
	r, err := New(ctx, options...)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { r.Close(context.Background()) })
	return Attach(ctx, r)
}

// benchActor returns a Context with a new Runtime attached and an echoActorFn process in it.
func benchActor(b *testing.B) (context.Context, Pid[echoMsg]) {
	b.Helper()
	ctx := benchRuntime(b)
	pid, err := Spawn(ctx, echoActorFn, struct{}{})
	if err != nil {
		b.Fatal(err)
	}
	return ctx, pid
}

// askEcho makes a message that asks for data back.
func askEcho(data []byte) func(ReplyTo[[]byte]) echoMsg {
	return func(r ReplyTo[[]byte]) echoMsg { return echoMsg{Data: data, Reply: r} }
}

func BenchmarkGoPayload(b *testing.B) {
	modes := []struct {
		name    string
		options []Option
	}{
		{name: "mode=prewarmed", options: []Option{WithPrewarm(4)}},
		{name: "mode=shared", options: []Option{WithShared(1)}},
	}
	for _, mode := range modes {
		b.Run(
			mode.name,
			func(b *testing.B) {
				ctx := benchRuntime(b, mode.options...)
				for _, size := range payloadSizes {
					b.Run(
						size.name,
						func(b *testing.B) {
							p := payload(size.n)
							if r := <-Go(ctx, echoFn, p); r.Err != nil { // Wait for a process to be ready.
								b.Fatal(r.Err)
							}
							b.SetBytes(int64(size.n))
							b.ReportAllocs()
							for b.Loop() {
								r := <-Go(ctx, echoFn, p)
								if r.Err != nil {
									b.Fatal(r.Err)
								}
								if len(r.V) != size.n {
									b.Fatalf("got %d bytes back, want %d", len(r.V), size.n)
								}
							}
						},
					)
				}
			},
		)
	}
}

func BenchmarkStreamPayload(b *testing.B) {
	ctx := benchRuntime(b, WithShared(1))
	for _, size := range payloadSizes {
		b.Run(
			"mode=shared/"+size.name,
			func(b *testing.B) {
				ctx, cancel := context.WithCancel(ctx)
				defer cancel()
				in := make(chan []byte)
				out := Stream(ctx, echoFn, in)
				p := payload(size.n)
				// recv receives one Response. The stream ends with an error, so after one there is nothing to send to.
				recv := func() {
					r, ok := <-out
					switch {
					case !ok:
						b.Fatal("the stream ended")
					case r.Err != nil:
						b.Fatal(r.Err)
					case len(r.V) != size.n:
						b.Fatalf("got %d bytes back, want %d", len(r.V), size.n)
					}
				}
				in <- p // The stream gets its process now, not in the loop.
				recv()
				b.SetBytes(int64(size.n))
				b.ReportAllocs()
				for b.Loop() {
					in <- p
					recv()
				}
				b.StopTimer()
				close(in)
				for range out {
				}
			},
		)
	}
}

// BenchmarkSendPayload measures Pid.Send(), which returns once the OS process of the actor acknowledged that the message
// is in the mailbox, as BenchmarkActor/Send does.
func BenchmarkSendPayload(b *testing.B) {
	ctx, pid := benchActor(b)
	for _, size := range payloadSizes {
		b.Run(
			size.name,
			func(b *testing.B) {
				m := echoMsg{Data: payload(size.n)}
				if err := pid.Send(ctx, m); err != nil {
					b.Fatal(err)
				}
				b.SetBytes(int64(size.n))
				b.ReportAllocs()
				for b.Loop() {
					if err := pid.Send(ctx, m); err != nil {
						b.Fatal(err)
					}
				}
			},
		)
	}
}

func BenchmarkAskPayload(b *testing.B) {
	ctx, pid := benchActor(b)
	for _, size := range payloadSizes {
		b.Run(
			size.name,
			func(b *testing.B) {
				ask := askEcho(payload(size.n))
				if r := <-pid.Ask(ctx, ask); r.Err != nil {
					b.Fatal(r.Err)
				}
				b.SetBytes(int64(size.n))
				b.ReportAllocs()
				for b.Loop() {
					r := <-pid.Ask(ctx, ask)
					if r.Err != nil {
						b.Fatal(r.Err)
					}
					if len(r.V) != size.n {
						b.Fatalf("got %d bytes back, want %d", len(r.V), size.n)
					}
				}
			},
		)
	}
}

// BenchmarkParallel runs small calls from many goroutines at once, where one connection per operation costs the most.
// The goroutines of RunParallel may not call b.Fatal, so they report with b.Error and stop.
func BenchmarkParallel(b *testing.B) {
	const shared = 4
	small := payloadSizes[0]

	b.Run(
		"op=Go/mode=shared/"+small.name,
		func(b *testing.B) {
			ctx := benchRuntime(b, WithShared(shared))
			p := payload(small.n)
			// Calls at the same time, so that every shared process is likely to be up before the timer starts.
			var warm []<-chan promises.Response[[]byte]
			for i := 0; i < 4*shared; i++ {
				warm = append(warm, Go(ctx, echoFn, p))
			}
			for _, ch := range warm {
				if r := <-ch; r.Err != nil {
					b.Fatal(r.Err)
				}
			}
			b.SetBytes(int64(small.n))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(
				func(pb *testing.PB) {
					for pb.Next() {
						if r := <-Go(ctx, echoFn, p); r.Err != nil {
							b.Error(r.Err)
							return
						}
					}
				},
			)
		},
	)

	b.Run(
		"op=Ask/"+small.name,
		func(b *testing.B) {
			ctx, pid := benchActor(b)
			ask := askEcho(payload(small.n))
			if r := <-pid.Ask(ctx, ask); r.Err != nil {
				b.Fatal(r.Err)
			}
			b.SetBytes(int64(small.n))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(
				func(pb *testing.PB) {
					for pb.Next() {
						if r := <-pid.Ask(ctx, ask); r.Err != nil {
							b.Error(r.Err)
							return
						}
					}
				},
			)
		},
	)
}
