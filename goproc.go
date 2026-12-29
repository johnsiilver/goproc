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

A function can itself call Go(), Stream() and Spawn() with the Context it receives. Processes normally talk directly
over same-user Unix sockets. A runtime with jail policies instead uses private inherited Unix sockets and relays
traffic through the parent. Workers are all children of the original process, even if a function in another process
asked for them. If a caller dies, so does a dedicated process working for it. If the original process dies, its workers
also stop: they stop themselves when they lose it, as nothing else is left to end them. A hostile jailed worker can
ignore that and keep running, with what its jail allows. To make sure that every worker ends with the original
process, run that in a cgroup that is ended as a whole, such as a systemd service with the default
KillMode=control-group.

# Processes with a mailbox

Go() is for work that has a result. For a long running process that receives messages, use Spawn(). Its mailbox is a
channel. Use chans.Iter() from github.com/gostdlib/base/values/chans to receive until the process context ends:

	type msg struct {
		Add int
		Get goproc.ReplyTo[int] // Set if this asks for the current count.
	}

	func count(ctx context.Context, start int, mailbox <-chan msg) error {
		for m := range chans.Iter(ctx, mailbox) {
			start += m.Add
			if m.Get.Valid() {
				if err := m.Get.Send(ctx, start); err != nil {
					return err
				}
			}
		}
		return ctx.Err()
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
pools, and must not keep them, see codec.Codec, unless it is a codec.Retainer, which may decode in place and keep the
buffer it decodes from. codec.Either combines two codecs, such as one for protocol buffers and codec.Gob for everything
else, by the type of each value. As every process runs the same executable, codec.Gob does not send the
descriptions of types that gob puts in front of a value, except for types that hold interfaces.
Top-level interface inputs, outputs, mailbox messages, and replies are not supported; use a concrete wrapper struct
for a sum type. Interfaces nested in structs can be used when the codec supports them. Do not register Gob types with
recursive pointer definitions (such as type P *P) for use in those interfaces; the standard Gob encoder can stall
on such concrete types and their fields.

# Transport

Processes connect over Unix sockets, which goproc authenticates and jails, and on which it multiplexes the streams of
calls, actors and replies with its own multiplexer. WithTransport() replaces that multiplexer with a transport.Mux,
such as one built on gRPC. Like a codec, other processes make their own from its type, so its zero value must work.
The messages goproc exchanges on its streams, and their codec, are the same with any transport.

# Environment

The trace and log attributes of a Context cross to the function that is called or spawned with it. Its other values do
not.

A child normally inherits the original process's environment and working directory. When launched with a jail Identity,
it starts in / with no inherited environment. An unjailed child inherits stdout and stderr; what a jailed one writes to
them is copied to those of the original process through pipes, as they were when it started, following a descriptor that
was made to lead elsewhere since, as by dup2; if nil or closed, it is discarded. A jailed child may open them again by
path, as /dev/stderr. The copies of stdout and stderr are closed once the jailed children that write to them ended, and
wrote what they were given. After a child ended, what it wrote is copied for the grace period (see WithCancelGrace()) and
a second, and after that for as long as stdout and stderr keep taking it, if slowly; once what waits took nothing for a
second, the rest is dropped. Close() waits up to the grace period for all of it, and then drops what is left. Its stdin
is empty. Its
os.Args[0] is that of the original process, and it has no other arguments. On Linux its os.Executable() is the same as
in the original process. On macOS it is the private copy of the executable, inside the socket directory.

# Worker jails

Use WithJails() to register Linux worker policies and InJail() to select one for a Go() call or a whole Stream().
A worker is never switched to another policy. The application executable, including package initialization and
any code before Main(), must be trusted: Landlock, seccomp, and no_new_privs are applied after initialization,
before accepting work. Keep inherited descriptors, pathname Unix sockets, and other ambient permissions in mind;
these controls are not a complete sandbox for hostile code.
What the host supports is detected the first time New() checks a policy that is not zero, so that a program that
uses no jail probes nothing: the Landlock ABI, seccomp, the capabilities that jails use, and the helpers that egress
rules need (slirp4netns, nsenter, nft, and ip for IPv6) in $PATH. A seccomp filter of the host, such as systemd's
SystemCallFilter= or a container's profile, may end a process that makes a call it denies, so the calls that jails
make in this process are first made in a process of the program of their own: those of detecting and checking, Landlock
(with openat2, which opens the paths of filesystem rules), and seccomp; like a worker, it initializes the program's
packages first, within WithStartTimeout. For Resources, New() also probes calling clone3 in such a process, and for
Network, setns, ioctl and clone(CLONE_NEWNET), which it makes for every worker, and for egress rules, unshare, which
probing them makes; then it does for a process of the program what it does for a worker in this process too, to find a filter
that denies them with EPERM, as RestrictNamespaces= does. For egress rules, it probes opening /dev/net/tun and mounting
in a namespace of slirp4netns. For every non-empty policy, it probes starting a process as a jailed worker is started, with
setsid, and for an Identity, setting IDs and chdir, before exec, as a process that a filter ends before exec ends this
one too before Linux 5.16; then it starts one so in this process too, for EPERM. The calls that starting any
worker makes, such as clone, setpgid and execve, are not probed, as probes are started with them too. Each is probed the first time it is needed. The calls that a worker makes to apply
its policy after exec, such as capset, are not probed: if a filter of the host denies one, calls into the worker fail
with an error of type errors.TypeSpawn, which names a seccomp filter if one ended it. New() checks every registered
policy against that, and against its cgroup parent, and returns an error listing everything a
policy is missing (see jail/README.md for each requirement), of type errors.TypeBadArgs; if a probe timed out before its
process started (a probe that started and then stops reporting is taken as one that a filter ended a thread of), or its
process was ended other than by seccomp, or descriptors, memory, processes or space ran out, the error is of type errors.TypeSpawn and is
not permanent, as trying again may work. It also opens the path of every filesystem rule, which must exist then,
and gives workers those files rather than the paths, so that a worker cannot change what the rules of later workers
are for. A file that is replaced later, such as by an atomic rename, is not covered by its rule: make rules for its
directory instead. The path of a rule must not contain a symbolic link. A restriction that still fails when a worker
starts prevents the worker from accepting work.
Resource limits apply to each worker, not to a policy as a whole. The parent bounds how many actors and workers jailed
workers can make it keep; see the jail package's README.

For example, a Linux service with permission to change users and create network namespaces can register a policy like
this, then pass InJail("offline") to Go() or Stream():

	WithJails("", map[string]jail.Policy{
		"offline": {Linux: jail.Linux{
			Identity:   jail.Identity{User: "goproc-worker"},
			Filesystem: []jail.PathRule{{Path: "/srv/inputs", Access: jail.Read}},
			Network:    jail.Network{Egress: []jail.NetworkRule{}},
		}},
	})

The example assumes the host has a non-root account named goproc-worker. Omit Group to use its primary group.
Omitting Egress or setting it to nil leaves networking unchanged; only a non-nil empty list denies all IP traffic.
An all-zero Identity inherits the parent's credentials, even when UID and GID were both explicitly set to zero.

Linux and macOS are supported. Worker jails are currently available only on Linux.
*/
package goproc

import (
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/goproc/codec"
	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/call"
	"github.com/johnsiilver/goproc/internal/jailsetup"
	"github.com/johnsiilver/goproc/internal/node"
	"github.com/johnsiilver/goproc/internal/settings"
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
	return Attach(ctx, &Runtime{peers: peers, codec: c, nested: true, runtimeID: peers.RuntimeID})
}

// Runtime manages the processes that functions run in. Create one with New().
type Runtime struct {
	peers     call.Peers       // Its Spawner is the spawner itself in the original process.
	codec     codec.Codec      // Encodes everything that crosses to another process.
	nested    bool             // True in a child process.
	spawner   *spawner.Spawner // nil in a child process.
	runtimeID string
}

func init() {
	settings.Timeouts = func(ctx context.Context) (time.Duration, time.Duration, bool) {
		r, err := runtimeOf(ctx)
		if err != nil {
			return 0, 0, false
		}
		return r.peers.CancelGrace, r.peers.StartTimeout, true
	}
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
		return nil, optionsError(ctx, err)
	}
	codecType, err := o.codecType()
	if err != nil {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}
	transportType, err := o.transportType()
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
			Transport:     transportType,
			Shared:        o.Shared,
			Prewarm:       o.Prewarm,
			MaxConcurrent: o.MaxConcurrent,
			CancelGrace:   o.CancelGrace,
			StartTimeout:  o.StartTimeout,
			Jails:         o.Jails,
			DefaultJail:   o.DefaultJail,
		},
	)
	if err != nil {
		// spawner.New() already classified it, so this returns it as is.
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
	}
	return &Runtime{
		peers:     call.Peers{Router: s, Spawner: s, CancelGrace: o.CancelGrace, StartTimeout: o.StartTimeout, Pool: call.NewPool(), RuntimeID: s.RuntimeID()},
		codec:     o.Codec,
		spawner:   s,
		runtimeID: s.RuntimeID(),
	}, nil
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

// optionsError is what New() returns for err from resolving its options. Running out of descriptors or memory, as
// looking up the user or group of an Identity may, is temporary; the rest are bad arguments.
func optionsError(ctx context.Context, err error) error {
	if jailsetup.Exhausted(err) {
		return errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
}
