// Package spawner starts and reaps the child processes. There is one Spawner, in the parent process. Nodes that want
// to run a function ask it for a process too, so every process is a direct child of the parent.
package spawner

import (
	"crypto/rand"
	"crypto/subtle"
	"fmt"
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
	"github.com/johnsiilver/goproc/internal/sock"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
)

// minHealthy is how long a process that is kept running must live for its replacement to be started without a delay.
const minHealthy = time.Second

// Args are the arguments to New().
type Args struct {
	// SocketDir is where the directory for the sockets is created. Empty selects the temporary directory.
	SocketDir string
	// Exe is the executable of this process, as target.Executable() returns it. Processes are started from what
	// target.Launcher() makes of it, and must report its ID, or they are rejected.
	Exe target.Exe
	// Codec is the type of the codec that everything is encoded with.
	Codec target.Type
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
	args  Args
	dir   string
	exe   target.Exe // What processes are started from. See target.Launcher().
	token string
	ln    *sock.Listener

	ctx    context.Context // Ends when the Spawner is closed.
	cancel context.CancelFunc

	nextID atomic.Uint64
	procs  sync.ShardedMap[uint64, *process]
	// idle hands over processes that were started ahead of time.
	idle chan *process

	// life is held for reading while starting a process, so that Close() cannot miss one.
	life   sync.RWMutex
	closed bool // Protected by life.

	mu       sync.Mutex // Protects everything below.
	shared   []*process
	startErr error         // Result of the last attempt to start a shared process.
	changed  chan struct{} // Closed and replaced when shared or startErr changes.
	names    map[string]wire.Addr
	actors   map[wire.Addr]string // The actors that are registered, and their names.
	exits    map[uint64]string    // How the latest processes that are gone exited.
	exited   []uint64             // The IDs in exits. See forget().
	nextExit int                  // The oldest entry in exited, once it is full.
}

// New creates a Spawner. ctx only supplies values, its end does not stop the Spawner. The returned error is an
// errors.Error.
func New(ctx context.Context, args Args) (*Spawner, error) {
	if err := args.validate(); err != nil {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
	}

	dir, err := sock.MkdirTemp(args.SocketDir)
	if err != nil {
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, fmt.Errorf("could not create the socket directory: %w", err))
	}
	exe, err := target.Launcher(dir, args.Exe)
	if err != nil {
		os.RemoveAll(dir)
		if errors.Is(err, target.ErrReplaced) {
			return nil, errors.E(ctx, errors.CatProcess, errors.TypeExecutableMismatch, errors.Permanent(err))
		}
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
	}
	ln, err := sock.Listen(sock.Spawner(dir))
	if err != nil {
		os.RemoveAll(dir)
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, err)
	}

	s := &Spawner{
		args:    args,
		dir:     dir,
		exe:     exe,
		token:   rand.Text(),
		ln:      ln,
		idle:    make(chan *process),
		changed: make(chan struct{}),
		names:   map[string]wire.Addr{},
		actors:  map[wire.Addr]string{},
		exits:   map[uint64]string{},
	}
	s.ctx, s.cancel = context.WithCancel(context.WithoutCancel(ctx))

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

	tasks := context.Tasks(s.ctx)
	if err := tasks.Run(s.ctx, "accept", s.accept, boff); err != nil {
		return err
	}
	for i := 0; i < s.args.Shared; i++ {
		if err := tasks.Run(s.ctx, "shared", s.keepShared, boff); err != nil {
			return err
		}
	}
	for i := 0; i < s.args.Prewarm; i++ {
		if err := tasks.Run(s.ctx, "prewarm", s.keepPrewarmed, boff); err != nil {
			return err
		}
	}
	return nil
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

// Close kills all processes and waits for them to be gone, or for ctx to end.
func (s *Spawner) Close(ctx context.Context) error {
	s.life.Lock()
	if s.closed {
		s.life.Unlock()
		return nil
	}
	s.closed = true
	s.life.Unlock()

	s.cancel()
	s.ln.Close()
	s.change(func() {})

	var procs []*process
	for _, p := range s.procs.All(sync.WithLock()) {
		procs = append(procs, p)
	}
	for _, p := range procs {
		p.kill()
	}
	for _, p := range procs {
		if _, r := chans.Get(ctx, p.done); !r.Closed() {
			return fmt.Errorf("gave up on waiting for processes to exit: %w", context.Cause(ctx))
		}
	}
	return os.RemoveAll(s.dir)
}

// Lease implements call.Leaser.
func (s *Spawner) Lease(ctx context.Context) (call.Lease, error) {
	if s.args.Shared > 0 {
		return s.leaseShared(ctx)
	}

	for {
		p, ok, _ := chans.TryGet(s.idle)
		if !ok {
			break
		}
		if !p.gone() {
			return &lease{s: s, p: p}, nil
		}
	}

	p, err := s.spawn(ctx)
	if err != nil {
		return nil, err
	}
	return &lease{s: s, p: p}, nil
}

// leaseShared leases the shared process with the fewest sessions, waiting for one to be ready if there are none.
func (s *Spawner) leaseShared(ctx context.Context) (call.Lease, error) {
	waitCtx, cancel := context.WithTimeout(ctx, s.args.StartTimeout)
	defer cancel()

	for {
		if s.ctx.Err() != nil {
			return nil, s.errClosed(ctx)
		}

		s.mu.Lock()
		// A caller can know that a process died before keepShared() had a chance to remove it.
		live := slices.DeleteFunc(slices.Clone(s.shared), func(p *process) bool { return p.gone() })
		if len(live) > 0 {
			p := slices.MinFunc(live, func(a, b *process) int { return a.load() - b.load() })
			p.sessions++
			s.mu.Unlock()
			return &lease{s: s, p: p}, nil
		}
		startErr, changed := s.startErr, s.changed
		s.mu.Unlock()

		if errors.Is(startErr, errors.ErrPermanent) {
			return nil, startErr
		}
		if _, r := chans.Get(waitCtx, changed); r.Closed() {
			continue
		}
		switch {
		case ctx.Err() != nil:
			return nil, call.Canceled(ctx)
		case startErr != nil:
			return nil, startErr
		}
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, fmt.Errorf("no shared process was ready in %v", s.args.StartTimeout))
	}
}

// change runs f, which can modify what mu protects, and wakes up everything in leaseShared().
func (s *Spawner) change(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()

	f()
	close(s.changed)
	s.changed = make(chan struct{})
}

// keepShared keeps one shared process running until ctx ends.
func (s *Spawner) keepShared(ctx context.Context) error {
	for ctx.Err() == nil {
		p, err := s.spawn(ctx)
		if err != nil {
			s.change(func() { s.startErr = err })
			return s.unlessClosed(err)
		}
		s.change(
			func() {
				s.startErr = nil
				s.shared = append(s.shared, p)
			},
		)

		<-p.done
		s.change(func() { s.shared = slices.DeleteFunc(s.shared, func(e *process) bool { return e == p }) })
		if err := s.checkHealthy(ctx, p); err != nil {
			return err
		}
	}
	return nil
}

// keepPrewarmed keeps one unused process ready until ctx ends.
func (s *Spawner) keepPrewarmed(ctx context.Context) error {
	for ctx.Err() == nil {
		p, err := s.spawn(ctx)
		if err != nil {
			return s.unlessClosed(err)
		}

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
func (s *Spawner) spawn(ctx context.Context) (*process, error) {
	if ctx.Err() != nil {
		return nil, call.Canceled(ctx)
	}
	p, err := s.launch(ctx)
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
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, fmt.Errorf("process ended before it was ready: %s", p.exit))
	case <-ctx.Done():
		p.kill()
		return nil, call.Canceled(ctx)
	case <-timer.C:
		p.kill()
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, fmt.Errorf("process was not ready after %v", s.args.StartTimeout))
	}
}

// launch starts a process.
func (s *Spawner) launch(ctx context.Context) (*process, error) {
	s.life.RLock()
	defer s.life.RUnlock()

	if s.closed {
		return nil, s.errClosed(ctx)
	}

	id := s.nextID.Add(1)
	cmd := exec.Command(s.exe.Path)
	// Started from a path such as /proc/self/exe or a private copy, the process would see that as its os.Args[0]. It is
	// the same program, so it gets the name that this one was started with.
	cmd.Args = []string{os.Args[0]}
	cmd.Env = append(os.Environ(), wire.Env{Dir: s.dir, Token: s.token, NodeID: id}.Environ()...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	// Having its own group lets us kill whatever the process starts along with it. It also keeps a Ctrl-C in the
	// terminal from reaching it, so that the parent decides what happens.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	p := &process{id: id, socket: sock.Node(s.dir, id), cmd: cmd, start: time.Now(), ready: make(chan struct{}), done: make(chan struct{})}
	s.procs.Set(id, p) // Before starting, as the process can call us right away.
	if err := cmd.Start(); err != nil {
		s.procs.Del(id)
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeSpawn, fmt.Errorf("could not start a process: %w", err))
	}

	s.submit(
		func() {
			err := cmd.Wait()
			p.exit = exitString(cmd, err)
			s.forget(p)
			os.Remove(p.socket) // A process that did not exit by itself leaves it behind.
			if sess, ok := p.session.LoadOk(); ok {
				sess.Close() // Its end already shows as EOF, unless something kept the connection open.
			}
			close(p.done)
		},
	)
	return p, nil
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
	if pre.Exe != s.exe.ID {
		err := fmt.Errorf("the child process does not run the same executable as its parent; was the file it was started from changed?")
		err = errors.E(s.ctx, errors.CatProcess, errors.TypeExecutableMismatch, errors.Permanent(err))
		p.rejected.Store(err)
		conn.Refuse(err)
		p.kill()
		return
	}

	w := wire.Welcome{
		Shared:        s.args.Shared > 0,
		MaxConcurrent: s.args.MaxConcurrent,
		CancelGrace:   s.args.CancelGrace,
		StartTimeout:  s.args.StartTimeout,
		Codec:         s.args.Codec,
	}
	if !p.admitted.CompareAndSwap(false, true) {
		conn.Refuse(errors.E(s.ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(fmt.Errorf("node %d already has a session", pre.NodeID))))
		return
	}
	sess, err := conn.Admit(s.ctx, w)
	if err != nil {
		p.kill()
		return
	}
	defer sess.Close()
	p.session.Store(sess)
	p.readyOnce.Do(func() { close(p.ready) })
	sess.Serve(s.ctx, s.serve)
}

// serve handles one stream.
func (s *Spawner) serve(conn *wire.Conn) {
	defer conn.Close()

	hello, err := conn.Recv[wire.Hello]()
	if err != nil {
		return
	}
	switch hello.Role {
	case wire.RoleLease:
		s.serveLease(conn)
	case wire.RoleWatch:
		s.serveWatch(conn, hello.NodeID)
	case wire.RoleRegister:
		if r, err := conn.Recv[wire.Registration](); err == nil {
			conn.Send(wire.NewAck(s.Register(s.ctx, r)))
		}
	case wire.RoleEnded:
		if a, err := conn.Recv[wire.Addr](); err == nil {
			conn.Send(wire.NewAck(s.Ended(s.ctx, a)))
		}
	case wire.RoleLookup:
		if l, err := conn.Recv[wire.Lookup](); err == nil {
			a, ok, _ := s.Lookup(s.ctx, l.Name) // It cannot fail.
			conn.Send(wire.Found{Addr: a, OK: ok})
		}
	default:
		context.Log(s.ctx).Error("goproc: unexpected stream", "role", hello.Role.String())
	}
}

// serveLease provides a process to a node for as long as the stream is open. Only the release of a lease that was
// lost is answered, with how the process exited: the caller needs nothing back for any other outcome.
func (s *Spawner) serveLease(conn *wire.Conn) {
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

	l, err := s.Lease(ctx)
	if err != nil {
		conn.Send(wire.Grant{Failed: true, Err: errors.ToRemote(err)}) // Nothing to do if the caller is gone.
		return
	}
	if err := conn.Send(wire.Grant{Node: l.Node()}); err != nil {
		l.Release(wire.OutcomeAbandoned)
		return
	}
	outcome := <-released
	exit := l.Release(outcome)
	if outcome == wire.OutcomeLost {
		conn.Send(wire.Released{Exit: exit}) // Same here.
	}
}
