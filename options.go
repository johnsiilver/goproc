package goproc

import (
	"fmt"
	"reflect"
	"time"

	"github.com/johnsiilver/goproc/codec"
	"github.com/johnsiilver/goproc/internal/node"
	"github.com/johnsiilver/goproc/internal/sock"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
	"github.com/johnsiilver/goproc/jail"
	"github.com/johnsiilver/goproc/transport"
)

// options hold New options.
type options struct {
	// Shared is the number of processes that all calls share. Default is 0, which gives each call its own process.
	// Cannot be combined with Prewarm.
	Shared int
	// Prewarm is the number of unused processes to keep ready. Default is 0. Cannot be combined with Shared.
	Prewarm int
	// MaxConcurrent is how many functions each shared process runs at the same time. Default is 0, which is no limit.
	// Requires Shared.
	MaxConcurrent int
	// CancelGrace is how long a function has to return after its Context ends. Default is 5 seconds.
	CancelGrace time.Duration
	// StartTimeout is how long a process has to become ready. Default is 30 seconds.
	StartTimeout time.Duration
	// SocketDir is where the directory for the sockets is created. It must exist and be short, see WithSocketDir().
	// Default is the system's temporary directory.
	SocketDir string
	// Codec encodes everything that crosses to another process. Other processes make their own from its type, so it must
	// be the zero value of a named type that is in the executable, not one made at runtime with reflect, and that zero
	// value must be usable. See codecType(). Default is codec.Gob.
	Codec codec.Codec
	// Transport starts the sessions between processes. nil is the default. Like Codec, other processes make their own
	// from its type. See transportType().
	Transport   transport.Mux
	Jails       map[string]jail.Policy
	DefaultJail string
}

// defaults returns o with the defaults of the fields whose zero value is not one.
func (o options) defaults() options {
	o.CancelGrace = 5 * time.Second
	o.StartTimeout = 30 * time.Second
	o.Codec = codec.Gob{}
	return o
}

// validate returns an error if options that are fine on their own cannot be combined.
func (o options) validate() error {
	switch {
	case o.Shared > 0 && o.Prewarm > 0:
		return fmt.Errorf("WithPrewarm() cannot be combined with WithShared(), whose processes are always running")
	case o.MaxConcurrent > 0 && o.Shared == 0:
		return fmt.Errorf("WithMaxConcurrent() requires WithShared(), as otherwise a process only runs one function")
	}
	return nil
}

// codecType returns what tells a child process which codec to use. That is the type of Codec, of which the child makes
// a zero value. This checks that it can, and that the result is Codec.
func (o options) codecType() (target.Type, error) {
	return zeroType[codec.Codec](o.Codec, "WithCodec", "codec")
}

// transportType returns what tells a child process which transport to use, the zero Type for the default one.
func (o options) transportType() (target.Type, error) {
	if o.Transport == nil {
		return target.Type{}, nil
	}
	return zeroType[transport.Mux](o.Transport, "WithTransport", "transport")
}

// zeroType returns the type of v, which another process makes as its zero value. It checks that this works, and gives
// v back: v must be that zero value.
func zeroType[T any](v T, option, what string) (target.Type, error) {
	// A type without a name is either made at runtime, whose description is not in other processes, or a pointer, whose
	// zero value is nil. Either way other processes cannot make it.
	if reflect.TypeOf(v).Name() == "" {
		return target.Type{}, fmt.Errorf("%s(%T): must be of a named type, which other processes can make", option, v)
	}
	t := target.TypeOf(v)
	got, err := target.Zero[T](t)
	if err != nil {
		return target.Type{}, fmt.Errorf("%s(%T): other processes cannot make this %s: %w", option, v, what, err)
	}
	if reflect.TypeOf(got) != reflect.TypeOf(v) || !reflect.ValueOf(v).IsZero() {
		return target.Type{}, fmt.Errorf("%s(%T): must be the zero value of its type, which is what other processes use", option, v)
	}
	return t, nil
}

// Option configures New. Options are applied in order, so later options override earlier ones. All options are
// optional: one that is left out keeps its default. What an option is given is used as is, see each.
type Option func(options) (options, error)

// WithShared makes calls share n processes per jail policy, instead of each call getting its own. That saves starting
// a process for each call, but a function that crashes its process takes down the other calls running in it. A function
// that ignores cancellation is no longer waited for. With WithMaxConcurrent(), a worker still running an abandoned
// limited function is replaced once it has no other calls or actors. Until then the abandoned function still uses its
// concurrency slot; if all slots are occupied, new calls can wait until their Context ends. Cannot be combined with
// WithPrewarm().
func WithShared(n int) Option {
	return func(o options) (options, error) {
		if n < 1 {
			return o, fmt.Errorf("WithShared(%d): must be at least 1", n)
		}
		o.Shared = n
		return o, nil
	}
}

// WithPrewarm keeps n unused processes ready, so that a call does not have to wait for one to start. Each is still used
// for only one call. Cannot be combined with WithShared(). Default is 0.
func WithPrewarm(n int) Option {
	return func(o options) (options, error) {
		if n < 0 {
			return o, fmt.Errorf("WithPrewarm(%d): cannot be negative", n)
		}
		o.Prewarm = n
		return o, nil
	}
}

// WithMaxConcurrent limits how many functions each shared process runs at the same time. Others wait for their turn.
// Functions that were called by a function are not counted, because waiting for those could deadlock. Default is 0,
// which is no limit. Requires WithShared().
func WithMaxConcurrent(n int) Option {
	return func(o options) (options, error) {
		if n < 0 {
			return o, fmt.Errorf("WithMaxConcurrent(%d): cannot be negative", n)
		}
		o.MaxConcurrent = n
		return o, nil
	}
}

// maxTimeout is the longest grace period and start timeout. goproc adds them up, which must not overflow.
const maxTimeout = 365 * 24 * time.Hour

// WithCancelGrace sets how long a function has to return after its Context ends. After that its process is killed,
// unless the process is shared. Default is 5 seconds, and it can be at most a year.
func WithCancelGrace(d time.Duration) Option {
	return func(o options) (options, error) {
		if d <= 0 || d > maxTimeout {
			return o, fmt.Errorf("WithCancelGrace(%v): must be more than 0 and at most %v", d, maxTimeout)
		}
		o.CancelGrace = d
		return o, nil
	}
}

// WithStartTimeout sets how long a process has to become ready. That includes running all package initialization, as
// a child process starts the program again. Default is 30 seconds, and it can be at most a year.
func WithStartTimeout(d time.Duration) Option {
	return func(o options) (options, error) {
		if d <= 0 || d > maxTimeout {
			return o, fmt.Errorf("WithStartTimeout(%v): must be more than 0 and at most %v", d, maxTimeout)
		}
		o.StartTimeout = d
		return o, nil
	}
}

// WithSocketDir sets the directory in which to create the directory that holds the sockets. It must exist, and its
// path must be short, as the operating system limits socket paths to 103 characters on macOS and 107 on Linux, and up
// to 45 of those are used inside it. An empty path uses the default, the system's temporary directory.
func WithSocketDir(dir string) Option {
	return func(o options) (options, error) {
		if dir != "" {
			if err := sock.CheckParent(dir); err != nil {
				return o, fmt.Errorf("WithSocketDir(%q): %w", dir, err)
			}
		}
		o.SocketDir = dir
		return o, nil
	}
}

// WithCodec sets how inputs, outputs, arguments, messages and replies are encoded. One codec is used for all of them.
// Other processes make their own from the type of c, so c must be the zero value of a named type that is in the
// executable, not one made at runtime with reflect, and that zero value must be usable. New() returns an error
// otherwise. goproc passes pooled buffers to c.Append() and c.Unmarshal(), which must not keep them, see codec.Codec; a
// codec.Retainer can keep those it decodes from. codec.Either combines two codecs by the type of each value. Default is
// codec.Gob.
func WithCodec(c codec.Codec) Option {
	return func(o options) (options, error) {
		if c == nil {
			return o, fmt.Errorf("WithCodec(): codec cannot be nil")
		}
		o.Codec = c
		return o, nil
	}
}

// WithTransport sets how processes carry their streams over the connections between them, see the transport package.
// goproc still connects, authenticates and jails its processes itself, and its messages and their codec are the same
// with any transport. Like a codec, other processes make their own from the type of m, so m must be the zero value of
// a named type that is in the executable, and that zero value must be usable. New() returns an error otherwise.
// Default is goproc's own multiplexer, which is also what nil selects.
func WithTransport(m transport.Mux) Option {
	return func(o options) (options, error) {
		o.Transport = m
		return o, nil
	}
}

// WithJails registers named worker policies. Go() and Stream() can override the default with InJail(); Spawn() and
// SpawnMonitor() can use WithSpawnJail(). An empty default leaves workers unrestricted unless a policy is selected.
// WithPrewarm() prewarms only the default. WithShared(n) keeps a separate pool of n workers for each policy in use.
// A jailed worker can request workers and open connections to other workers only under its own policy. New() returns
// an error if this host cannot run one of the policies, see "Worker jails" in the package documentation.
func WithJails(defaultName string, policies map[string]jail.Policy) Option {
	return func(o options) (options, error) {
		o.Jails = make(map[string]jail.Policy, len(policies))
		for name, policy := range policies {
			if name == "" {
				return o, fmt.Errorf("WithJails(): policy name cannot be empty")
			}
			p, err := policy.Snapshot()
			if err != nil {
				return o, fmt.Errorf("WithJails(): policy %q: %w", name, err)
			}
			o.Jails[name] = p
		}
		if _, ok := o.Jails[defaultName]; defaultName != "" && !ok {
			return o, fmt.Errorf("WithJails(): unknown default policy %q", defaultName)
		}
		o.DefaultJail = defaultName
		return o, nil
	}
}

// CallOption configures Go and Stream. Later options override earlier ones.
type CallOption struct {
	jail string
}

// InJail selects a named policy registered with WithJails(). An empty name selects the default, or the calling
// worker's own policy for nested calls. A stream uses the same policy for its entire life.
func InJail(name string) CallOption {
	return CallOption{jail: name}
}

func resolveOptions(opts []Option) (options, error) {
	o := options{}.defaults()
	for _, opt := range opts {
		var err error
		o, err = opt(o)
		if err != nil {
			return o, err
		}
	}
	return o, o.validate()
}

// spawnOptions hold Spawn options.
type spawnOptions struct {
	// Mailbox is the capacity of the mailbox. Default is 64.
	Mailbox int
	// ProcName is the name to register the process under. Default is none.
	ProcName string
	// Relation is how the process depends on the one that spawns it. Default is not at all.
	Relation wire.Relation
	Jail     string
}

// defaults returns o with the defaults of the fields whose zero value is not one.
func (o spawnOptions) defaults() spawnOptions {
	o.Mailbox = 64
	return o
}

// SpawnOption configures Spawn and SpawnMonitor. Options are applied in order, so later options override
// earlier ones. All options are optional: one that is left out keeps its default. What an option is given is used as
// is, see each.
type SpawnOption func(spawnOptions) (spawnOptions, error)

// WithSpawnJail selects a named policy registered with WithJails(). An empty name uses the runtime default or the
// calling worker's policy. A jailed worker cannot select a different policy.
func WithSpawnJail(name string) SpawnOption {
	return func(o spawnOptions) (spawnOptions, error) {
		o.Jail = name
		return o, nil
	}
}

// WithMailbox sets how many messages can wait for the process to receive them. When that many do, Pid.Send() blocks.
// With 0 it blocks until the process receives the message. Default is 64. The mailbox is allocated in full when the
// process starts, so it can have room for at most 1<<24 messages, which together take up at most 64 MiB (n times the
// size of M, not counting what M points to). Spawn fails with errors.TypeBadArgs otherwise.
func WithMailbox(n int) SpawnOption {
	return func(o spawnOptions) (spawnOptions, error) {
		switch {
		case n < 0:
			return o, fmt.Errorf("WithMailbox(%d): cannot be negative", n)
		case n > node.MaxMailbox:
			return o, fmt.Errorf("WithMailbox(%d): cannot be more than %d", n, node.MaxMailbox)
		}
		o.Mailbox = n
		return o, nil
	}
}

// WithProcName registers the process under a name, so that processes in the same jail policy can find it with Lookup().
// Names are unique within each policy. Spawning fails if another process in that policy has the name. It is free
// again when the process ends. Default is none.
func WithProcName(name string) SpawnOption {
	return func(o spawnOptions) (spawnOptions, error) {
		if name == "" {
			return o, fmt.Errorf("WithProcName(): name cannot be empty")
		}
		o.ProcName = name
		return o, nil
	}
}

// WithLink links the new process to the one that spawns it, as Pid.Link() does, but without a moment in which one can
// end without the other noticing. Only a process that was itself spawned can use this. Overrides WithOwner().
func WithLink() SpawnOption {
	return func(o spawnOptions) (spawnOptions, error) {
		o.Relation = wire.RelationLink
		return o, nil
	}
}

// WithOwner stops the new process when the one that spawns it ends, for whatever reason. The reverse is not true. In
// the original process this has no effect, as everything ends with that anyway. It cannot be used in a function
// started with Go() or Stream(). Overrides WithLink().
//
// A new process that has not ended by the grace period plus the start timeout after its owner did has its OS process
// killed, unless that is shared (see WithShared()): one that ignores the end of its owner would otherwise keep
// Pid.WaitTree() of the owner waiting. That is counted from the first owner up the tree that ended: what the new process
// owns in turn is killed at the same time, rather than a grace period after it ended.
func WithOwner() SpawnOption {
	return func(o spawnOptions) (spawnOptions, error) {
		o.Relation = wire.RelationOwner
		return o, nil
	}
}

func resolveSpawnOptions(opts []SpawnOption) (spawnOptions, error) {
	o := spawnOptions{}.defaults()
	for _, opt := range opts {
		var err error
		o, err = opt(o)
		if err != nil {
			return o, err
		}
	}
	return o, nil
}
