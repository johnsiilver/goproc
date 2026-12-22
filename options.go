package goproc

import (
	"fmt"
	"reflect"
	"time"

	"github.com/johnsiilver/goproc/codec"
	"github.com/johnsiilver/goproc/internal/sock"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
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
	// A type without a name is either made at runtime, whose description is not in other processes, or a pointer, whose
	// zero value is nil. Either way other processes cannot make it.
	if reflect.TypeOf(o.Codec).Name() == "" {
		return target.Type{}, fmt.Errorf("WithCodec(%T): must be of a named type, which other processes can make", o.Codec)
	}
	t := target.TypeOf(o.Codec)
	got, err := target.Zero[codec.Codec](t)
	if err != nil {
		return target.Type{}, fmt.Errorf("WithCodec(%T): other processes cannot make this codec: %w", o.Codec, err)
	}
	if reflect.TypeOf(got) != reflect.TypeOf(o.Codec) || !reflect.ValueOf(o.Codec).IsZero() {
		return target.Type{}, fmt.Errorf("WithCodec(%T): must be the zero value of its type, which is what other processes use", o.Codec)
	}
	return t, nil
}

// Option configures New. Options are applied in order, so later options override earlier ones. All options are
// optional; zero values ask for defaults.
type Option func(options) (options, error)

// WithShared makes all calls share n processes, instead of each call getting its own. That saves starting a process
// for each call, but a function that crashes its process takes down the other calls running in it. A function that
// ignores the end of its Context also cannot be stopped, it is only no longer waited for. Processes that die are
// replaced. Cannot be combined with WithPrewarm().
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

// WithCancelGrace sets how long a function has to return after its Context ends. After that its process is killed,
// unless the process is shared. Default is 5 seconds.
func WithCancelGrace(d time.Duration) Option {
	return func(o options) (options, error) {
		if d <= 0 {
			return o, fmt.Errorf("WithCancelGrace(%v): must be more than 0", d)
		}
		o.CancelGrace = d
		return o, nil
	}
}

// WithStartTimeout sets how long a process has to become ready. That includes running all package initialization, as
// a child process starts the program again. Default is 30 seconds.
func WithStartTimeout(d time.Duration) Option {
	return func(o options) (options, error) {
		if d <= 0 {
			return o, fmt.Errorf("WithStartTimeout(%v): must be more than 0", d)
		}
		o.StartTimeout = d
		return o, nil
	}
}

// WithSocketDir sets the directory in which to create the directory that holds the sockets. It must exist, and its
// path must be short, as the operating system limits socket paths to 103 characters on macOS and 107 on Linux, and up
// to 45 of those are used inside it. Default is the system's temporary directory.
func WithSocketDir(dir string) Option {
	return func(o options) (options, error) {
		if err := sock.CheckParent(dir); err != nil {
			return o, fmt.Errorf("WithSocketDir(%q): %w", dir, err)
		}
		o.SocketDir = dir
		return o, nil
	}
}

// WithCodec sets how inputs, outputs, arguments, messages and replies are encoded. One codec is used for all of them.
// Other processes make their own from the type of c, so c must be the zero value of a named type that is in the
// executable, not one made at runtime with reflect, and that zero value must be usable. New() returns an error
// otherwise. goproc passes pooled buffers to c.Append() and c.Unmarshal(), which must not keep them, see codec.Codec.
// Default is codec.Gob.
func WithCodec(c codec.Codec) Option {
	return func(o options) (options, error) {
		if c == nil {
			return o, fmt.Errorf("WithCodec(): codec cannot be nil")
		}
		o.Codec = c
		return o, nil
	}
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
}

// defaults returns o with the defaults of the fields whose zero value is not one.
func (o spawnOptions) defaults() spawnOptions {
	o.Mailbox = 64
	return o
}

// SpawnOption configures Spawn and SpawnMonitor. Options are applied in order, so later options override
// earlier ones. All options are optional; zero values ask for defaults.
type SpawnOption func(spawnOptions) (spawnOptions, error)

// WithMailbox sets how many messages can wait for the process to receive them. When that many do, Pid.Send() blocks.
// With 0 it blocks until the process receives the message. Default is 64.
func WithMailbox(n int) SpawnOption {
	return func(o spawnOptions) (spawnOptions, error) {
		if n < 0 {
			return o, fmt.Errorf("WithMailbox(%d): cannot be negative", n)
		}
		o.Mailbox = n
		return o, nil
	}
}

// WithProcName registers the process under a name, so that others can find it with Lookup(). Spawning fails if
// another process has the name. It is free again when the process ends. Default is none.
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
