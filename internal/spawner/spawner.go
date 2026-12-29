// Package spawner starts and reaps the child processes. There is one Spawner, in the parent process. Nodes that want
// to run a function ask it for a process too, so every process is a direct child of the parent.
package spawner

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"slices"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/retry/exponential"
	"github.com/gostdlib/base/values/chans"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/call"
	"github.com/johnsiilver/goproc/internal/jailsetup"
	"github.com/johnsiilver/goproc/internal/sock"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
	"github.com/johnsiilver/goproc/jail"
	"github.com/johnsiilver/goproc/transport"
)

// minHealthy is how long a process that is kept running must live for its replacement to be started without a delay.
const minHealthy = time.Second

// actorDrainTimeout allows time to finish delivery acknowledgements and flush monitor exits.
const actorDrainTimeout = 10 * time.Second

// maxPolicyEnv is the most bytes a policy can take in the environment of a worker. Linux limits each environment string
// to 32 pages, 128 KiB with 4 KiB pages; this leaves room for the variable's name.
const maxPolicyEnv = 128<<10 - 64

// Args are the arguments to New().
type Args struct {
	// SocketDir is where the directory for the sockets is created. Empty selects the temporary directory.
	SocketDir string
	// Exe is the executable of this process, as target.Executable() returns it. Processes are started from what
	// target.Launcher() makes of it, and must report its ID, or they are rejected.
	Exe target.Exe
	// Codec is the type of the codec that everything is encoded with.
	Codec target.Type
	// Transport is the type of the transport.Mux of sessions between processes. The zero Type is the default.
	Transport target.Type
	// Shared is the number of processes that are shared by all calls. 0 means each lease gets its own process.
	Shared int
	// Prewarm is the number of unused processes to keep ready. Cannot be combined with Shared.
	Prewarm int
	// MaxConcurrent is how many functions a shared process runs at the same time. 0 is no limit.
	MaxConcurrent int
	// CancelGrace is how long a cancelled function has to return.
	CancelGrace time.Duration
	// StartTimeout is how long a process has to become ready.
	StartTimeout time.Duration
	Jails        map[string]jail.Policy
	DefaultJail  string
}

func (a Args) validate() error {
	switch {
	case a.Exe.Path == "" || a.Exe.ID == "":
		return fmt.Errorf("spawner.Args.Exe must have a Path and an ID")
	case a.Codec.Name == "":
		return fmt.Errorf("spawner.Args.Codec.Name cannot be empty")
	case a.Shared < 0 || a.Prewarm < 0 || a.MaxConcurrent < 0:
		return fmt.Errorf("spawner.Args.Shared, Prewarm and MaxConcurrent cannot be negative")
	case a.Shared > 0 && a.Prewarm > 0:
		return fmt.Errorf("spawner.Args.Shared and Prewarm cannot both be set")
	case a.CancelGrace <= 0 || a.StartTimeout <= 0:
		return fmt.Errorf("spawner.Args.CancelGrace and StartTimeout must be > 0")
	}
	return nil
}

// Spawner starts and reaps child processes. It implements call.Spawner, and call.Router for the parent process, which
// calls it directly. Children reach it over streams of their session with it.
type Spawner struct {
	args      Args
	dir       string
	exe       target.Exe // What processes are started from. See target.Launcher().
	token     string
	runtimeID string
	ln        *sock.Listener
	mux       transport.Mux // Of the sessions with the processes.
	// pins are the files of the filesystem rules of each jail policy, which its workers get. See jailsetup.Pin().
	pins map[string][]*os.File
	// budgets bound the handlers of streams that the workers of each jail policy opened, see sock.Budget. Set in New().
	budgets map[string]*sock.Budget

	ctx    context.Context // Ends when the Spawner is closed.
	cancel context.CancelFunc

	nextID atomic.Uint64
	procs  sync.ShardedMap[uint64, *process]
	// idle hands over processes that were started ahead of time.
	idle    chan *process
	backoff *exponential.Backoff

	// life is held for reading while starting a process, so that Close() cannot miss one.
	life      sync.RWMutex
	closed    bool // Protected by life.
	closeDone chan struct{}
	closeErr  error // Only valid once closeDone is closed.

	mu      sync.Mutex // Protects everything below.
	shared  map[string]*sharedPool
	names   map[actorName]wire.Addr
	actors  map[wire.Addr]actorRegistration // The actors that are registered, their names and owners.
	trees   map[wire.Addr]*actorLifetime    // Retained after an actor ends while its owned descendants are alive.
	owners  map[string]int                  // How many actors in s.trees have children, by jail policy.
	held    map[string]int                  // How many actors are registered or pending, by jail policy.
	workers map[string]int                  // How many processes there are, by jail policy.
	exits   map[uint64]processExit          // How the latest processes that are gone exited.
	exited  map[string]*exitRing            // The IDs in exits, by jail policy. See forget().
	sweeps  int                             // How many times endOwnedLater() was called.

	outputs outputs // Forwards what jailed workers write.
}

// sharedPool is protected by Spawner.mu. Workers do not move between pools.
type sharedPool struct {
	procs    []*process
	startErr error
	changed  chan struct{}
}

// New creates a Spawner. ctx only supplies values, its end does not stop the Spawner. The returned error is an
// errors.Error.
func New(ctx context.Context, args Args) (*Spawner, error) {
	if err := args.validate(); err != nil {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}
	mux, err := sock.MuxOf(args.Transport)
	if err != nil {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}
	for _, name := range slices.Sorted(maps.Keys(args.Jails)) {
		// A worker gets its policy in an environment variable, whose size the kernel limits.
		bootstrap, err := json.Marshal(jailsetup.ChildPolicy(args.Jails[name]))
		if err != nil {
			return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
		}
		if size := max(len(bootstrap), len(name)); size > maxPolicyEnv {
			err := fmt.Errorf("jail policy %q is too large to pass to workers: %d bytes, at most %d", name, size, maxPolicyEnv)
			return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
		}
		if err := jailsetup.Check(args.Jails[name], args.StartTimeout); err != nil {
			err = fmt.Errorf("jail policy %q cannot run on this host: %w", name, err)
			if !errors.Is(err, errors.ErrPermanent) {
				// Such as a probe of the host that timed out, or running out of descriptors: trying again may work.
				return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
			}
			return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, err)
		}
	}

	var dir string
	if len(args.Jails) == 0 {
		var err error
		dir, err = sock.MkdirTemp(args.SocketDir)
		if err != nil {
			return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, fmt.Errorf("could not create the socket directory: %w", err))
		}
	}
	exe, err := target.Launcher(dir, args.Exe)
	if err != nil {
		if dir != "" {
			os.RemoveAll(dir)
		}
		if errors.Is(err, target.ErrReplaced) {
			return nil, errors.E(ctx, errors.CatProcess, errors.TypeExecutableMismatch, errors.Permanent(err))
		}
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
	}
	var ln *sock.Listener
	if len(args.Jails) == 0 {
		ln, err = sock.Listen(sock.Spawner(dir))
		if err != nil {
			os.RemoveAll(dir)
			return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
		}
	}

	s := &Spawner{
		args:      args,
		dir:       dir,
		exe:       exe,
		token:     rand.Text(),
		runtimeID: rand.Text(),
		ln:        ln,
		mux:       mux,
		idle:      make(chan *process),
		shared:    make(map[string]*sharedPool),
		names:     map[actorName]wire.Addr{},
		actors:    map[wire.Addr]actorRegistration{},
		trees:     map[wire.Addr]*actorLifetime{},
		exits:     map[uint64]processExit{},
		closeDone: make(chan struct{}),
	}
	s.ctx, s.cancel = context.WithCancel(context.WithoutCancel(ctx))

	s.pins = make(map[string][]*os.File, len(args.Jails))
	s.budgets = make(map[string]*sock.Budget, len(args.Jails))
	for _, name := range slices.Sorted(maps.Keys(args.Jails)) {
		if !args.Jails[name].IsZero() {
			s.budgets[name] = sock.NewBudget(sock.PolicyStreams)
		}
		files, err := jailsetup.Pin(args.Jails[name])
		if err != nil {
			s.Close(ctx)
			err = fmt.Errorf("jail policy %q: %w", name, err)
			if jailsetup.Exhausted(err) {
				return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
			}
			return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, err)
		}
		s.pins[name] = files
	}

	if err := s.run(); err != nil {
		s.Close(ctx)
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
	}
	return s, nil
}

// run starts the background work.
func (s *Spawner) run() error {
	boff, err := exponential.New(
		exponential.WithPolicy(
			exponential.Policy{InitialInterval: 100 * time.Millisecond, Multiplier: 2, RandomizationFactor: 0.2, MaxInterval: 5 * time.Second},
		),
	)
	if err != nil {
		return err
	}

	s.backoff = boff
	if len(s.args.Jails) == 0 {
		s.retry(s.accept)
	}
	if s.args.Shared > 0 {
		s.mu.Lock()
		s.sharedPool(s.args.DefaultJail)
		s.mu.Unlock()
	}
	for i := 0; i < s.args.Prewarm; i++ {
		s.retry(s.keepPrewarmed)
	}
	return nil
}

func (s *Spawner) retry(f func(context.Context) error) {
	s.submit(func() {
		err := s.backoff.Retry(s.ctx, func(ctx context.Context, _ exponential.Record) error { return f(ctx) })
		if err != nil && s.ctx.Err() == nil {
			context.Log(s.ctx).Error("goproc: background spawner task failed", "error", err.Error())
		}
	})
}

// submit runs f in the background. It is for work that can park, so it does not use a Limited pool.
func (s *Spawner) submit(f func()) {
	context.Pool(s.ctx).Default().Submit(context.WithoutCancel(s.ctx), f)
}

// Dir is the directory that holds the sockets.
func (s *Spawner) Dir() string {
	return s.dir
}

// Exe is what processes are started from. A process reports its ID in its Preface.
func (s *Spawner) Exe() target.Exe {
	return s.exe
}

// Token is what proves that a process belongs to this Spawner.
func (s *Spawner) Token() string {
	return s.token
}

// RuntimeID identifies this runtime independently of its per-process node IDs.
func (s *Spawner) RuntimeID() string {
	return s.runtimeID
}

// Close kills all processes and waits for them to be gone, or for ctx to end.
func (s *Spawner) Close(ctx context.Context) error {
	s.life.Lock()
	if !s.closed {
		s.closed = true
		s.cancel()
		s.submit(s.shutdown)
	}
	s.life.Unlock()

	if _, r := chans.Get(ctx, s.closeDone); !r.Closed() {
		return fmt.Errorf("gave up on waiting for processes to exit: %w", context.Cause(ctx))
	}
	return s.closeErr
}

func (s *Spawner) shutdown() {
	defer close(s.closeDone)
	if s.ln != nil {
		s.closeErr = s.ln.Close()
	}

	var procs []*process
	for _, p := range s.procs.All(sync.WithLock()) {
		procs = append(procs, p)
	}
	for _, p := range procs {
		p.kill(s.ctx)
	}
	for _, p := range procs {
		<-p.done
	}
	s.outputs.close(s.args.CancelGrace)
	if s.dir != "" {
		s.closeErr = errors.Join(s.closeErr, os.RemoveAll(s.dir))
	}
	for _, files := range s.pins {
		for _, f := range files {
			f.Close()
		}
	}
}

// Lease implements call.Leaser.
func (s *Spawner) Lease(ctx context.Context, name string) (call.Lease, error) {
	return s.lease(ctx, nil, name, wire.Hello{})
}

// LeaseCall implements call.Leaser.
func (s *Spawner) LeaseCall(ctx context.Context, name string, nested, stream bool) (call.Lease, error) {
	return s.lease(ctx, nil, name, wire.Hello{Function: true, Nested: nested, Stream: stream})
}

// lease leases a process for the caller, which is nil for this process.
func (s *Spawner) lease(ctx context.Context, from *process, name string, req wire.Hello) (call.Lease, error) {
	if s.ctx.Err() != nil {
		return nil, s.errClosed(ctx)
	}
	if ctx.Err() != nil {
		return nil, call.Canceled(ctx)
	}
	if name == "" {
		name = s.args.DefaultJail
	}
	if _, ok := s.args.Jails[name]; name != "" && !ok {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(fmt.Errorf("unknown jail policy %q", name)))
	}
	if s.args.Shared > 0 {
		return s.leaseShared(ctx, name, req)
	}

	// A jailed worker may only have so many workers started, as they cost the parent what no jail limits. A prewarmed
	// process that it takes is replaced, so it counts as one started.
	capped := from != nil && from.jail != ""
	if capped {
		s.mu.Lock()
		err := s.capReached(ctx, name)
		s.mu.Unlock()
		if err != nil {
			return nil, err
		}
	}

	for name == s.args.DefaultJail {
		p, ok, _ := chans.TryGet(s.idle)
		if !ok {
			break
		}
		if p.available() {
			return s.dedicated(p, req), nil
		}
	}

	p, err := s.spawn(ctx, name, capped)
	if err != nil {
		return nil, err
	}
	return s.dedicated(p, req), nil
}

// dedicated leases p, which serves only this lease, for what req asks.
func (s *Spawner) dedicated(p *process, req wire.Hello) *lease {
	s.mu.Lock()
	p.function = req.Function
	s.mu.Unlock()
	return &lease{s: s, p: p}
}

// leaseShared leases the least busy shared process with capacity, waiting for one to be ready or have capacity.
func (s *Spawner) leaseShared(ctx context.Context, name string, req wire.Hello) (call.Lease, error) {
	limited := req.Function && !req.Nested && s.args.MaxConcurrent > 0
	reserve := limited && !req.Stream
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		if s.ctx.Err() != nil {
			return nil, s.errClosed(ctx)
		}
		if ctx.Err() != nil {
			return nil, call.Canceled(ctx)
		}

		s.mu.Lock()
		pool := s.sharedPool(name)
		var best *process
		live := false
		for _, p := range pool.procs {
			if p.retiring || !p.available() {
				continue
			}
			live = true
			if reserve && p.reservations+p.unreservedLimited >= s.args.MaxConcurrent {
				continue
			}
			// Prefer a healthy worker so an impaired one can drain. Still allow work on an impaired worker
			// if it is the only one available: nested or actor work may be needed by its remaining calls.
			if best == nil || p.orphanedLimited < best.orphanedLimited ||
				p.orphanedLimited == best.orphanedLimited && p.load() < best.load() {
				best = p
			}
		}
		if best != nil {
			// An actor's lease has an ID as well, which binds the registration of the actor to it.
			l := &lease{s: s, p: best, limited: limited, reserved: reserve, id: newLeaseID(best.calls)}
			best.sessions++
			if reserve {
				best.reservations++
			}
			if req.Function {
				if best.calls == nil {
					best.calls = make(map[uint64]*lease)
				}
				best.calls[l.id] = l
			}
			s.mu.Unlock()
			return l, nil
		}
		startErr, changed := pool.startErr, pool.changed
		s.mu.Unlock()

		var timeout <-chan time.Time
		if live {
			if timer != nil {
				timer.Stop()
				timer = nil
			}
		} else {
			if errors.Is(startErr, errors.ErrPermanent) {
				return nil, startErr
			}
			if timer == nil {
				timer = time.NewTimer(s.args.StartTimeout)
			}
			timeout = timer.C
		}
		select {
		case <-changed:
			continue
		case <-s.ctx.Done():
			return nil, s.errClosed(ctx)
		case <-ctx.Done():
			return nil, call.Canceled(ctx)
		case <-timeout:
			s.mu.Lock()
			startErr = pool.startErr
			s.mu.Unlock()
			if startErr != nil {
				return nil, startErr
			}
			return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, fmt.Errorf("no shared process was ready in %v", s.args.StartTimeout))
		}
	}
}

// newLeaseID returns an ID for a call lease that is not in calls. It is random, so that a caller cannot guess the lease of
// another caller of the same process, and start its own call on it.
func newLeaseID(calls map[uint64]*lease) uint64 {
	var b [8]byte
	for {
		rand.Read(b[:])
		if id := binary.LittleEndian.Uint64(b[:]); id != 0 && calls[id] == nil {
			return id
		}
	}
}

// sharedPool starts a pool on first use. Spawner.mu must be held.
func (s *Spawner) sharedPool(name string) *sharedPool {
	p := s.shared[name]
	if p == nil {
		p = &sharedPool{changed: make(chan struct{})}
		s.shared[name] = p
		for i := 0; i < s.args.Shared; i++ {
			s.retry(func(ctx context.Context) error { return s.keepShared(ctx, name, p) })
		}
	}
	return p
}

// change runs f and wakes up lease requests for this pool.
func (s *Spawner) change(pool *sharedPool, f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()

	f()
	pool.wake()
}

// wakePool notifies waiters about a shared worker's state change. Spawner.mu must be held.
func (s *Spawner) wakePool(jail string) {
	if pool := s.shared[jail]; pool != nil {
		pool.wake()
	}
}

func (pool *sharedPool) wake() {
	close(pool.changed)
	pool.changed = make(chan struct{})
}

// keepShared keeps one shared process running until ctx ends.
func (s *Spawner) keepShared(ctx context.Context, name string, pool *sharedPool) error {
	retryDelay := time.Second
	for ctx.Err() == nil {
		p, err := s.spawn(ctx, name, false)
		if err != nil {
			s.change(pool, func() { pool.startErr = err })
			if errors.Is(err, errors.ErrPermanent) {
				if !waitForLaunchRetry(ctx, &retryDelay) {
					return nil
				}
				continue
			}
			return s.unlessClosed(err)
		}
		retryDelay = time.Second
		s.change(pool,
			func() {
				pool.startErr = nil
				pool.procs = append(pool.procs, p)
			},
		)

		<-p.done
		s.change(pool, func() { pool.procs = slices.DeleteFunc(pool.procs, func(e *process) bool { return e == p }) })
		if err := s.checkHealthy(ctx, p); err != nil {
			return err
		}
	}
	return nil
}

// keepPrewarmed keeps one unused process ready until ctx ends.
func (s *Spawner) keepPrewarmed(ctx context.Context) error {
	retryDelay := time.Second
	for ctx.Err() == nil {
		p, err := s.spawn(ctx, s.args.DefaultJail, false)
		if err != nil {
			if errors.Is(err, errors.ErrPermanent) {
				if retryDelay == time.Second && ctx.Err() == nil {
					context.Log(ctx).Warn("goproc: could not prewarm worker; will retry", "error", err)
				}
				if !waitForLaunchRetry(ctx, &retryDelay) {
					return nil
				}
				continue
			}
			return s.unlessClosed(err)
		}
		retryDelay = time.Second

		select {
		case s.idle <- p:
		case <-p.done:
			if err := s.checkHealthy(ctx, p); err != nil {
				return err
			}
		case <-ctx.Done(): // Close() kills it.
		}
	}
	return nil
}

// A permanent launch error can still recover when an external resource, such as a jail cgroup, is restored.
func waitForLaunchRetry(ctx context.Context, delay *time.Duration) bool {
	timer := time.NewTimer(*delay)
	defer timer.Stop()
	if _, result := chans.Get(ctx, timer.C); !result.OK() {
		return false
	}
	*delay = min(*delay*2, 30*time.Second)
	return true
}

// unlessClosed returns err, unless the Spawner is closed and errors are expected.
func (s *Spawner) unlessClosed(err error) error {
	if s.ctx.Err() != nil {
		return nil
	}
	return err
}

// checkHealthy returns an error if p, which is gone, did not live long enough to be replaced without a delay.
func (s *Spawner) checkHealthy(ctx context.Context, p *process) error {
	if ctx.Err() != nil || time.Since(p.start) >= minHealthy {
		return nil
	}
	return errors.E(ctx, errors.CatProcess, errors.TypeNodeDown, fmt.Errorf("process died right after it started: %s", p.exit))
}

func (s *Spawner) errClosed(ctx context.Context) error {
	return errors.E(ctx, errors.CatProcess, errors.TypeClosed, errors.Permanent(fmt.Errorf("the Runtime is closed")))
}

// spawn starts a process and waits for it to be ready.
func (s *Spawner) spawn(ctx context.Context, name string, capped bool) (*process, error) {
	if ctx.Err() != nil {
		return nil, call.Canceled(ctx)
	}
	p, err := s.launch(ctx, name, capped)
	if err != nil {
		return nil, err
	}

	timer := time.NewTimer(s.args.StartTimeout)
	defer timer.Stop()

	select {
	case <-p.ready:
		return p, nil
	case <-p.done:
		switch {
		case s.ctx.Err() != nil:
			return nil, s.errClosed(ctx)
		case p.rejected.Load() != nil:
			return nil, p.rejected.Load()
		}
		err := fmt.Errorf("process ended before it was ready: %s", p.exit)
		if p.sigsys && !s.args.Jails[name].IsZero() {
			// A filter of the host may deny a call that applying the policy makes, which New() does not probe.
			err = fmt.Errorf("%w (a seccomp filter ended it: the host's may deny a call that applying jail policy %q makes, "+
				"see jail/README.md)", err, name)
		}
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
	case <-ctx.Done():
		p.kill(s.ctx)
		return nil, call.Canceled(ctx)
	case <-timer.C:
		p.kill(s.ctx)
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, fmt.Errorf("process was not ready after %v", s.args.StartTimeout))
	}
}

// workerLeaseRequest returns what worker p may lease with hello. A jailed worker leases from its own policy. Every call a
// worker makes is made from a call or actor that it runs, so it is nested: MaxConcurrent only limits the calls of this
// process, and a worker must not take its places.
func workerLeaseRequest(p *process, hello wire.Hello) (wire.Hello, error) {
	if p.jail != "" {
		if hello.Jail != "" && hello.Jail != p.jail {
			return hello, errors.Permanent(fmt.Errorf("jailed worker cannot select a different policy"))
		}
		hello.Jail = p.jail
	}
	hello.Nested = true
	return hello, nil
}

// capReached returns an error if jailed workers cannot have another process of policy name started. Spawner.mu must be
// held.
func (s *Spawner) capReached(ctx context.Context, name string) error {
	if n := s.workers[name]; n >= maxJailedWorkers {
		err := fmt.Errorf("jail policy %q has %d processes, the most that its workers can have started", name, n)
		return errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
	}
	total := 0
	for _, n := range s.workers {
		total += n
	}
	if total >= maxAllJailedWorkers {
		err := fmt.Errorf("jail policies have %d processes, the most that jailed workers can have started", total)
		return errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
	}
	return nil
}

// launch starts a process. If capped, it fails once capReached() says so.
func (s *Spawner) launch(ctx context.Context, name string, capped bool) (_ *process, err error) {
	s.life.RLock()
	defer s.life.RUnlock()

	if s.closed {
		return nil, s.errClosed(ctx)
	}
	s.mu.Lock()
	if capped {
		if err := s.capReached(ctx, name); err != nil {
			s.mu.Unlock()
			return nil, err
		}
	}
	if s.workers == nil {
		s.workers = map[string]int{}
	}
	s.workers[name]++ // Until forget(), or the launch fails.
	s.mu.Unlock()
	defer func() {
		if err != nil {
			s.mu.Lock()
			s.workers[name]--
			s.mu.Unlock()
		}
	}()

	id := s.nextID.Add(1)
	policy := s.args.Jails[name]
	cmd := exec.Command(s.exe.Path)
	// Started from a path such as /proc/self/exe or a private copy, the process would see that as its os.Args[0]. It is
	// the same program, so it gets the name that this one was started with.
	cmd.Args = []string{os.Args[0]}
	env := wire.Env{
		Dir: s.dir, Token: s.token, NodeID: id, RuntimeID: s.runtimeID, ParentPID: os.Getpid(), Policy: name,
	}
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	// Having its own group lets us kill whatever the process starts along with it. It also keeps a Ctrl-C in the
	// terminal from reaching it, so that the parent decides what happens.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if !policy.IsZero() {
		// A session of its own is also a group of its own, and leaves a jailed worker without the controlling terminal
		// of this process, into which it could push input with TIOCSTI for a shell to run.
		cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	}
	p := &process{id: id, jail: name, cmd: cmd, start: time.Now(), launched: make(chan struct{}), ready: make(chan struct{}), done: make(chan struct{})}
	var conn *sock.Conn
	if len(s.args.Jails) == 0 {
		p.socket = sock.Node(s.dir, id)
	} else {
		bootstrap, err := json.Marshal(jailsetup.ChildPolicy(policy))
		if err != nil {
			return nil, jailError(ctx, errors.Permanent(err))
		}
		env = wire.Env{
			NodeID: id, RuntimeID: s.runtimeID, ParentPID: os.Getpid(), Policy: name, Jail: string(bootstrap),
			Jailed: !policy.IsZero(),
		}
		var child *os.File
		conn, child, err = sock.Pair()
		if err != nil {
			return nil, jailError(ctx, err)
		}
		defer child.Close()
		// The worker is fd 3, and the files of its filesystem rules follow, see jailsetup.PinnedFD.
		cmd.ExtraFiles = append([]*os.File{child}, s.pins[name]...)
	}
	if policy.Linux.Identity.IsZero() {
		cmd.Env = os.Environ()
	}
	cmd.Env = append(cmd.Env, env.Environ()...)

	setup, err := jailsetup.Prepare(cmd, policy)
	if err != nil {
		if conn != nil {
			conn.Close()
		}
		return nil, jailError(ctx, err)
	}
	// What a jailed worker writes is copied from pipes. Sharing our stdout and stderr would let it change them, such
	// as making them non-blocking, which makes our writes fail. Whatever it started can keep the pipes open, so the
	// copying ends a while after it exits.
	var output *outputPipes
	if !policy.IsZero() {
		if output, err = s.outputs.pipe(cmd); err != nil {
			if conn != nil {
				conn.Close()
			}
			s.closeJail(setup)
			return nil, jailError(ctx, err)
		}
	}
	lifetime, cancel := context.WithCancel(s.ctx)
	start, cancelStart := context.WithTimeout(lifetime, s.args.StartTimeout)
	p.cancelStart = cancelStart
	p.setup = setup
	p.control = conn
	s.procs.Set(id, p) // Before starting, as the process can call us right away.
	err = cmd.Start()
	close(p.launched)
	if output != nil {
		output.started()
		if err != nil {
			output.stop(0)
		}
	}
	if err != nil {
		s.procs.Del(id)
		cancelStart()
		cancel()
		if conn != nil {
			conn.Close()
		}
		s.closeJail(setup)
		if !policy.IsZero() {
			return nil, jailError(ctx, jailsetup.LaunchError(fmt.Errorf("could not start a process with the jail settings: %w", err)))
		}
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, fmt.Errorf("could not start a process: %w", err))
	}

	s.submit(
		func() {
			if conn != nil {
				// Don't reap the child until provisioning finishes, so its PID cannot be reused while opening its namespace.
				err := setup.Start(start, lifetime, cmd.Process.Pid, func(err error) {
					context.Log(s.ctx).Error("goproc: worker network stopped", "error", err.Error())
					p.rejected.Store(jailError(s.ctx, err))
					p.kill(s.ctx)
				})
				if err != nil {
					p.rejected.Store(jailError(s.ctx, err))
					conn.Close()
					p.kill(s.ctx)
				} else {
					s.submit(func() { s.admitPrivate(p, conn) })
				}
			}
			err := p.reap(s.ctx)
			if output != nil {
				output.drain(s.args.CancelGrace + time.Second)
			}
			cancelStart()
			cancel()
			p.exit, p.sigsys = exitString(cmd, err), endedBySIGSYS(cmd)
			if p.socket != "" {
				os.Remove(p.socket) // A process that did not exit by itself leaves it behind.
			}
			if sess, ok := p.session.LoadOk(); ok {
				sess.Close() // Its end already shows as EOF, unless something kept the connection open.
			} else if conn != nil {
				conn.Close()
			}
			s.closeJail(setup)
			s.forget(p)
			close(p.done)
		},
	)
	return p, nil
}

func jailError(ctx context.Context, err error) error {
	return errors.E(ctx, errors.CatProcess, errors.TypeSpawn, fmt.Errorf("could not configure worker jail: %w", err))
}

func (s *Spawner) closeJail(setup *jailsetup.Launch) {
	if err := setup.Close(); err != nil {
		context.Log(s.ctx).Error("goproc: could not clean up worker jail", "error", err.Error())
	}
}

// Route implements call.Router.
func (s *Spawner) Route(ctx context.Context, id uint64) (call.NodeSession, error) {
	return s.Node(ctx, id)
}

// Node implements call.Router. A process that is gone, or going, does not exist.
func (s *Spawner) Node(ctx context.Context, id uint64) (*sock.Session, error) {
	p, ok := s.procs.Get(id)
	if !ok {
		return nil, errNoNode(ctx, id)
	}
	sess, ok := p.session.LoadOk()
	switch {
	case !ok:
		return nil, errNoNode(ctx, id) // Not ready, so nothing can know about it.
	case !sess.Closed():
		return sess, nil
	}
	// The session ends when the process dies, which is reaped soon after.
	if _, r := chans.Get(ctx, p.done); !r.Closed() {
		return nil, call.Canceled(ctx)
	}
	return nil, errNoNode(ctx, id)
}

func errNoNode(ctx context.Context, id uint64) error {
	return errors.E(ctx, errors.CatProcess, errors.TypeNoProc, fmt.Errorf("there is no node %d", id))
}

// accept sets up sessions with nodes until ctx ends.
func (s *Spawner) accept(ctx context.Context) error {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return s.unlessClosed(err)
		}
		s.submit(func() { s.admit(conn) })
	}
}

// admit checks the Preface of a process that starts, makes it ready and serves its session until that ends. The end of
// the session ends the process, and the other way around.
func (s *Spawner) admit(conn *sock.Conn) {
	pre, err := conn.Preface(time.Now().Add(s.args.StartTimeout))
	if err != nil || subtle.ConstantTimeCompare([]byte(pre.Token), []byte(s.token)) != 1 {
		conn.Close()
		return
	}
	if pre.Role != wire.RoleNode {
		conn.Refuse(errors.E(s.ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(fmt.Errorf("unexpected session of role %s", pre.Role))))
		return
	}
	p, ok := s.procs.Get(pre.NodeID)
	if !ok {
		conn.Refuse(errNoNode(s.ctx, pre.NodeID))
		return
	}
	s.admitNode(conn, pre, p)
}

func (s *Spawner) admitPrivate(p *process, conn *sock.Conn) {
	defer conn.Close()
	pre, err := conn.Preface(p.start.Add(s.args.StartTimeout))
	if err != nil {
		return
	}
	if pre.Role != wire.RoleNode || pre.NodeID != p.id {
		p.rejected.Store(jailError(s.ctx, errors.Permanent(fmt.Errorf("unexpected worker bootstrap identity"))))
		conn.Refuse(p.rejected.Load())
		p.kill(s.ctx)
		return
	}
	if err := pre.JailError.Error(s.ctx); err != nil {
		err = jailError(s.ctx, err)
		p.rejected.Store(err)
		conn.Refuse(err)
		p.kill(s.ctx)
		return
	}
	s.admitNode(conn, pre, p)
}

func (s *Spawner) admitNode(conn *sock.Conn, pre wire.Preface, p *process) {
	<-p.launched
	if p.cmd.Process == nil || p.reaped.Load() {
		conn.Refuse(errNoNode(s.ctx, p.id))
		return
	}
	if pre.Exe != s.exe.ID {
		err := fmt.Errorf("the child process does not run the same executable as its parent; was the file it was started from changed?")
		err = errors.E(s.ctx, errors.CatProcess, errors.TypeExecutableMismatch, errors.Permanent(err))
		p.rejected.Store(err)
		conn.Refuse(err)
		p.kill(s.ctx)
		return
	}

	w := wire.Welcome{
		Shared:        s.args.Shared > 0,
		MaxConcurrent: s.args.MaxConcurrent,
		CancelGrace:   s.args.CancelGrace,
		StartTimeout:  s.args.StartTimeout,
		Codec:         s.args.Codec,
		Transport:     s.args.Transport,
	}
	if !p.admitted.CompareAndSwap(false, true) {
		conn.Refuse(errors.E(s.ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(fmt.Errorf("node %d already has a session", pre.NodeID))))
		return
	}
	sess, err := conn.Admit(s.ctx, w, s.mux)
	if err != nil {
		p.kill(s.ctx)
		return
	}
	defer sess.Close()
	p.signalMu.Lock()
	if p.gone || p.reaped.Load() {
		p.signalMu.Unlock()
		return
	}
	p.session.Store(sess)
	p.readyOnce.Do(func() { close(p.ready) })
	p.signalMu.Unlock()
	sess.ServeWithin(s.ctx, s.budgets[p.jail], func(conn *wire.Conn) { s.serve(p, conn) })
	// A live process without its control session cannot be managed safely or accept useful work.
	p.kill(s.ctx)
}

// serve handles one stream.
func (s *Spawner) serve(p *process, conn *wire.Conn) {
	defer conn.Close()

	if err := conn.SetReadDeadline(time.Now().Add(s.args.StartTimeout)); err != nil {
		return
	}
	hello, err := conn.Recv[wire.Hello]()
	if err != nil {
		return
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		return
	}
	switch hello.Role {
	case wire.RoleLease:
		req, err := workerLeaseRequest(p, hello)
		if err != nil {
			conn.Send(wire.Grant{Failed: true, Err: errors.ToRemote(errors.E(s.ctx, errors.CatRequest, errors.TypeBadArgs, err))})
			return
		}
		s.serveLease(p, conn, req)
	case wire.RoleRoute:
		s.serveRoute(p, hello, conn)
	case wire.RoleWatch:
		s.serveWatch(p, conn, hello.NodeID)
	case wire.RoleRegister:
		conn.SetReadDeadline(time.Now().Add(s.args.StartTimeout))
		if r, err := conn.Recv[wire.Registration](); err == nil {
			err := s.register(s.ctx, p, r)
			if err == nil && r.Pending {
				defer func() {
					s.mu.Lock()
					s.dropPending(p, r.Addr)
					s.mu.Unlock()
				}()
				if conn.SetReadDeadline(time.Time{}) == nil && conn.Send(wire.Ack{}) == nil {
					if _, err := conn.Recv[wire.Ack](); err == nil {
						conn.Send(wire.NewAck(s.commitActor(s.ctx, p, r.Addr)))
					}
				}
				return
			}
			conn.Send(wire.NewAck(err))
		}
	case wire.RoleRunning:
		s.serveRunning(p, conn, hello.Lease)
	case wire.RoleEnded:
		conn.SetReadDeadline(time.Now().Add(s.args.StartTimeout))
		if a, err := conn.Recv[wire.Addr](); err == nil {
			if !hello.Drain {
				conn.Send(wire.NewAck(s.ended(s.ctx, p, a)))
				return
			}
			if a.Node != p.id {
				conn.Send(wire.NewAck(actorPolicyError(s.ctx)))
				return
			}
			finish, err := s.unregister(s.ctx, p, a)
			if finish != nil {
				defer finish()
			}
			if conn.SetReadDeadline(time.Now().Add(actorDrainTimeout)) == nil &&
				conn.Send(wire.NewAck(err)) == nil && err == nil {
				conn.Recv[wire.Ack]() // The node closes the stream after flushing the exit.
			}
		}
	case wire.RoleLookup:
		conn.SetReadDeadline(time.Now().Add(s.args.StartTimeout))
		if l, err := conn.Recv[wire.Lookup](); err == nil {
			if p.jail != "" && l.Jail != "" && l.Jail != p.jail {
				conn.Send(wire.Found{Ack: wire.NewAck(actorPolicyError(s.ctx))})
				return
			}
			if l.Jail == "" {
				l.Jail = p.jail
			} else if _, ok := s.args.Jails[l.Jail]; !ok {
				err := errors.E(s.ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(fmt.Errorf("unknown jail policy %q", l.Jail)))
				conn.Send(wire.Found{Ack: wire.NewAck(err)})
				return
			}
			a, ok, _ := s.lookup(s.ctx, l.Jail, l.Name)
			conn.Send(wire.Found{Addr: a, OK: ok})
		}
	case wire.RoleWaitOwned:
		s.serveWaitOwned(p, conn, hello.ActorOnly)
	case wire.RoleKill:
		conn.SetReadDeadline(time.Now().Add(s.args.StartTimeout))
		if a, err := conn.Recv[wire.Addr](); err == nil {
			conn.Send(wire.NewAck(s.killActor(s.ctx, p, a)))
		}
	default:
		context.Log(s.ctx).Error("goproc: unexpected stream", "role", hello.Role.String())
	}
}

// serveLease provides a process to a node for as long as the stream is open. Only the release of a lease that was
// lost is answered, with how the process exited: the caller needs nothing back for any other outcome.
func (s *Spawner) serveLease(from *process, conn *wire.Conn, req wire.Hello) {
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()

	// If the caller dies or gives up we must stop, even when still waiting for a process to start.
	released := make(chan wire.Outcome, 1)
	s.submit(
		func() {
			defer cancel()
			r, err := conn.Recv[wire.Release]()
			if err != nil {
				r.Outcome = wire.OutcomeAbandoned
			}
			released <- r.Outcome
		},
	)

	l, err := s.lease(ctx, from, req.Jail, req)
	if err != nil {
		conn.Send(wire.Grant{Failed: true, Err: errors.ToRemote(err)}) // Nothing to do if the caller is gone.
		return
	}
	// Only the holder may claim the process for a session or an actor, see routeAllowed().
	leased := l.(*lease).p
	s.mu.Lock()
	if leased.holders == nil {
		leased.holders = make(map[uint64]int)
	}
	leased.holders[from.id]++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		if leased.holders[from.id]--; leased.holders[from.id] == 0 {
			delete(leased.holders, from.id)
		}
		s.mu.Unlock()
	}()
	if err := conn.Send(wire.Grant{Node: l.Node(), Lease: l.ID()}); err != nil {
		l.Release(wire.OutcomeAbandoned)
		return
	}
	outcome := <-released
	exit := l.Release(outcome)
	if outcome == wire.OutcomeLost {
		conn.Send(wire.Released{Exit: exit}) // Same here.
	}
}

func (s *Spawner) serveRunning(p *process, conn *wire.Conn, id uint64) {
	if conn.SetReadDeadline(time.Now().Add(s.args.StartTimeout)) != nil {
		return
	}
	if _, err := conn.Recv[wire.Ack](); err != nil || conn.SetReadDeadline(time.Time{}) != nil {
		return
	}
	l, err := s.beginCall(s.ctx, p, id)
	if err != nil {
		conn.Send(wire.NewAck(err))
		return
	}
	if err = conn.Send(wire.Ack{}); err == nil {
		_, err = conn.Recv[wire.Ack]()
	}
	l.finishCall()
	if err == nil {
		conn.Send(wire.Ack{})
	}
}

// routeAllowed reports if from may send a stream with role to p through the parent. A session or an actor claims a
// process that is not shared, so only a worker that holds a lease of p may start one: another worker of the policy could
// otherwise take p over from whoever leased it.
func (s *Spawner) routeAllowed(ctx context.Context, from, p *process, role wire.Role) error {
	switch role {
	case wire.RoleDeliver, wire.RoleMonitor, wire.RoleLink, wire.RoleReply:
		return nil
	case wire.RoleSession, wire.RoleStart:
		s.mu.Lock()
		held := p.holders[from.id] > 0
		s.mu.Unlock()
		if held {
			return nil
		}
		err := fmt.Errorf("worker %d does not hold a lease of worker %d", from.id, p.id)
		return errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	default:
		err := fmt.Errorf("a %v stream cannot be routed to a worker", role)
		return errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}
}

// serveRoute bridges a stream without making the parent interpret function or actor payloads.
func (s *Spawner) serveRoute(from *process, route wire.Hello, conn *wire.Conn) {
	id := route.NodeID
	ctx, cancel := context.WithTimeout(s.ctx, s.args.StartTimeout)
	defer cancel()
	// What ends ctx is not the caller canceling, so that is not what it is told.
	timedOut := func(err error) error {
		if ctx.Err() != nil && s.ctx.Err() == nil {
			return errors.E(s.ctx, errors.CatProcess, errors.TypeNodeDown, fmt.Errorf("node %d did not take a stream within %v: %v", id, s.args.StartTimeout, err))
		}
		return err
	}
	p, ok := s.procs.Get(id)
	if !ok {
		conn.Send(wire.NewAck(errNoNode(ctx, id)))
		return
	}
	if len(s.args.Jails) == 0 || from.jail != "" && from.jail != p.jail {
		err := errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(fmt.Errorf("worker cannot route to a different jail policy")))
		conn.Send(wire.NewAck(err))
		return
	}
	if err := s.routeAllowed(ctx, from, p, route.Routed); err != nil {
		conn.Send(wire.NewAck(err))
		return
	}
	destination, err := s.Node(ctx, id)
	if err != nil {
		conn.Send(wire.NewAck(timedOut(err)))
		return
	}
	peer, err := destination.Open(ctx)
	if err != nil {
		err = errors.E(ctx, errors.CatProcess, errors.TypeNodeDown, fmt.Errorf("open a stream to node %d: %w", id, timedOut(err)))
		conn.Send(wire.NewAck(err))
		return
	}
	defer peer.Close()
	if err := conn.Send(wire.Ack{}); err != nil {
		peer.Reset()
		return
	}
	// The Hello of the stream must be what the caller said the stream is for, which was checked. It is passed on before
	// anything else.
	conn.SetReadDeadline(time.Now().Add(s.args.StartTimeout))
	hello, err := conn.Recv[wire.Hello]()
	if err != nil || conn.SetReadDeadline(time.Time{}) != nil || hello.Role != route.Routed {
		conn.Reset()
		peer.Reset()
		return
	}
	// Every call that a worker makes is nested (see workerLeaseRequest()), and the node trusts the Hello for that.
	hello.Nested = true
	if err := peer.Send(hello); err != nil {
		conn.Reset()
		peer.Reset()
		return
	}
	relay(conn, peer, s.submit, s.args.CancelGrace+s.args.StartTimeout)
}

// relay copies both directions of a routed stream until both have ended. Once the caller has nothing more to send, it
// is canceling or done: what the worker still sends must reach it within drain, as a caller that closed its stream
// fully no longer reads, and copying to it would block forever. So would waiting for a worker that does not answer.
func relay(conn, peer *wire.Conn, submit func(func()), drain time.Duration) {
	done := make(chan struct{})
	submit(func() {
		defer close(done)
		copyStream(peer, conn)
		deadline := time.Now().Add(drain)
		conn.SetWriteDeadline(deadline)
		peer.SetReadDeadline(deadline)
	})
	copyStream(conn, peer)
	<-done
}

func copyStream(dst, src *wire.Conn) {
	if _, err := io.Copy(dst.Stream, src.Stream); err == nil {
		if dst.CloseWrite() == nil {
			return
		}
	}
	dst.Reset()
	src.Reset()
}
