/*
Package goproc runs functions in other processes with the feel of a go statement. Like an Erlang process, a function
shares nothing with its caller: inputs and outputs are copied, and if it crashes, leaks or calls os.Exit() only its own
process is affected.

	func main() {
		goproc.Main() // Must come first.

		ctx := context.Background()
		rt, err := goproc.New(ctx)
		if err != nil {
			// Do something
		}
		defer rt.Close(ctx)
		ctx = goproc.Attach(ctx, rt)

		resp := <-goproc.Go(ctx, resizeImage, img) // func resizeImage(ctx context.Context, img Image) (Thumb, error)
		if resp.Err != nil {
			// Do something
		}
		fmt.Println(resp.V)
	}

# How it works

A child process is this same program, started again. It runs all package initialization, and then Main() serves calls
instead of returning. Anything that main() does before Main() also happens in every child, so Main() should come first.
In particular, call it before base/init.Service(), or children will fight over the metrics port. Tests that use goproc
must call it in TestMain(), before m.Run().

As the executable is the same, a function is in the same place in every process. That place is what is sent, and the
child turns it back into the function. This depends on how the Go compiler represents functions and interfaces, which
the language does not promise to keep, so New() checks that it can find a function, and fails with a permanent error of
type errors.TypeSpawn that names the Go version if it cannot. A child checks again before it accepts work, and exits if
that fails. A child that runs another executable is refused. On Linux children are started from /proc/self/exe, which
is the file that is running even after it was replaced. On macOS New() keeps a private copy of the executable for the
life of the Runtime, in the directory that holds its sockets, and starts children from that. On both, replacing or
rebuilding the executable after New() returned does not matter. On macOS the file must not be replaced between the
start of the program and New(), which then fails with a permanent error of type errors.TypeExecutableMismatch. Programs
that use plugins are not supported.

A function must be a top level function: another process does not have the variables that a closure or method value
captured. A generic function is fine, unless the function value is made inside another generic function.

By default each call gets its own process, which ends with the call. Starting one takes milliseconds, or more if the
program has a lot of package initialization. WithPrewarm() hides that and WithShared() avoids it, at the cost of
isolation.

A function can itself call Go(), Stream() and Spawn() with the Context it receives. Processes talk directly to each
other over Unix sockets that only the current user can connect to. They are all children of the original process, even
if a function in another process asked for them. If the caller dies, so does the process that was working for it. If
the original process dies, all of them do.

# Processes with a mailbox

Go() is for work that has a result. For a long running process that receives messages, use Spawn(). Its mailbox is a
channel:

	type msg struct {
		Add int
		Get goproc.ReplyTo[int] // Set if this asks for the current count.
	}

	func count(ctx context.Context, start int, mailbox <-chan msg) error {
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case m := <-mailbox:
				start += m.Add
				if m.Get.Valid() {
					m.Get.Send(ctx, start)
				}
			}
		}
	}

	pid, err := goproc.Spawn(ctx, count, 10)
	...
	err = pid.Send(ctx, msg{Add: 1})
	resp := <-pid.Ask(ctx, func(r goproc.ReplyTo[int]) msg { return msg{Get: r} })
	fmt.Println(resp.V) // 11

A Pid can be part of a message, and works in any process. Unlike a function started with Go(), such a process is not
tied to the Context or the process that started it. It runs until its function returns, Pid.Stop() is called, or the
Runtime is closed. Use WithLink() or WithOwner() to make processes end together, Pid.Monitor() to learn that one ended,
and the supervisor package to restart those that fail.

# Codec

Everything that crosses to another process is encoded with codec.Gob, unless New() is given another codec with
WithCodec(). Its zero value must work, as that is what other processes use. A codec appends to buffers that goproc
pools, and must not keep them, see codec.Codec. As every process runs the same executable, codec.Gob does not send the
descriptions of types that gob puts in front of a value, except for types that hold interfaces.

# Environment

The trace and log attributes of a Context cross to the function that is called or spawned with it. Its other values do
not.

A child has the environment, working directory, stdout and stderr of the original process. Its stdin is empty. Its
os.Args[0] is that of the original process, and it has no other arguments. On Linux its os.Executable() is the same as
in the original process. On macOS it is the private copy of the executable, inside the socket directory.

Linux and macOS are supported.
*/
package goproc

import (
	"fmt"
	"os"
	"sync/atomic"

	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/goproc/codec"
	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/call"
	"github.com/johnsiilver/goproc/internal/node"
	"github.com/johnsiilver/goproc/internal/spawner"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
)

// mainCalled is set by Main(). New() refuses to work without it.
var mainCalled atomic.Bool

// Main must be called first thing in main(). In the original process it returns immediately. In a child process it runs
// functions and never returns.
func Main() {
	mainCalled.Store(true)

	env, ok, err := wire.TakeEnv()
	if !ok {
		return
	}

	ctx := context.Background()
	if err == nil {
		err = node.Run(ctx, node.Args{Env: env, Attach: attachNode})
	}
	if err != nil {
		context.Log(ctx).Error("goproc: child process failed", "error", err.Error())
		os.Exit(1)
	}
	os.Exit(0)
}

// attachNode attaches a Runtime for use by functions that run in a child process.
func attachNode(ctx context.Context, peers call.Peers, c codec.Codec) context.Context {
	return Attach(ctx, &Runtime{peers: peers, codec: c, nested: true})
}

// Runtime manages the processes that functions run in. Create one with New().
type Runtime struct {
	peers   call.Peers       // Its Spawner is the spawner itself in the original process.
	codec   codec.Codec      // Encodes everything that crosses to another process.
	nested  bool             // True in a child process.
	spawner *spawner.Spawner // nil in a child process.
}

// runtimeOf returns the Runtime attached to ctx.
func runtimeOf(ctx context.Context) (*Runtime, error) {
	r, ok := ctx.Value(runtimeKey{}).(*Runtime)
	if !ok {
		err := fmt.Errorf("the Context has no Runtime; use goproc.Attach()")
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeNoRuntime, errors.Permanent(err))
	}
	return r, nil
}

// New creates a Runtime. Main() must have been called before. The end of ctx does not stop the Runtime, use Close().
// The returned error is an errors.Error. One that trying again cannot fix, such as a bad option or an executable that
// was replaced since the program started, wraps errors.ErrPermanent.
func New(ctx context.Context, options ...Option) (*Runtime, error) {
	if !mainCalled.Load() {
		// Besides being useless, starting a child that doesn't call Main() would make it start children of its own.
		err := fmt.Errorf("goproc.Main() must be called at the start of main(), or of TestMain() in a test")
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeNoMain, errors.Permanent(err))
	}
	// A child that cannot find functions fails its own check and exits, which looks like a child that could not start
	// and would be retried. This process runs the same executable, so it fails the same way and can say so for good.
	if err := target.SelfTest(); err != nil {
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, errors.Permanent(err))
	}

	o, err := resolveOptions(options)
	if err != nil {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}
	codecType, err := o.codecType()
	if err != nil {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}
	exe, err := target.Executable()
	if err != nil {
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, errors.Permanent(err))
	}

	s, err := spawner.New(
		ctx,
		spawner.Args{
			SocketDir:     o.SocketDir,
			Exe:           exe,
			Codec:         codecType,
			Shared:        o.Shared,
			Prewarm:       o.Prewarm,
			MaxConcurrent: o.MaxConcurrent,
			CancelGrace:   o.CancelGrace,
			StartTimeout:  o.StartTimeout,
		},
	)
	if err != nil {
		// spawner.New() already classified it, so this returns it as is.
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
	}
	return &Runtime{peers: call.Peers{Router: s, Spawner: s, CancelGrace: o.CancelGrace, Pool: call.NewPool()}, codec: o.Codec, spawner: s}, nil
}

// Close kills all processes and waits until they are gone or ctx ends. Like goroutines when main() returns, functions
// that are still running do not get to finish. Receive their Responses first if that matters.
func (r *Runtime) Close(ctx context.Context) error {
	r.peers.Pool.Close()
	if err := r.spawner.Close(ctx); err != nil {
		return errors.E(ctx, errors.CatProcess, errors.TypeClosed, err)
	}
	return nil
}

type runtimeKey struct{}

// Attach returns a Context that makes everything in this package use r. The Context that a function receives in a
// child process already has a Runtime attached.
func Attach(ctx context.Context, r *Runtime) context.Context {
	return context.WithValue(ctx, runtimeKey{}, r)
}
