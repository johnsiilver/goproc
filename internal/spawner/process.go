package spawner

import (
	stderrors "errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	gosync "sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/jailsetup"
	"github.com/johnsiilver/goproc/internal/sock"
	"github.com/johnsiilver/goproc/internal/wire"
	"golang.org/x/sys/unix"
)

// process is a child process.
type process struct {
	id       uint64
	socket   string // The socket it listens on for other nodes.
	jail     string // The worker policy. Empty means unrestricted.
	cmd      *exec.Cmd
	start    time.Time
	launched chan struct{} // Closed after cmd.Start returns, whether successful or not.
	control  *sock.Conn    // Private bootstrap connection, if any.
	setup    *jailsetup.Launch

	signalMu sync.Mutex
	waiting  bool // Reaping can reuse the PID: no group signals after this point.
	gone     bool // The exit was observed before reaping; no further signaling is needed.

	// ready is closed when the process can be used.
	ready     chan struct{}
	readyOnce sync.Once
	// done is closed when the process is gone.
	done chan struct{}
	// exit describes how the process ended, and sigsys is if SIGSYS ended it. Only valid once done is closed.
	exit   string
	sigsys bool
	// rejected is why the spawner refused the process, if it did.
	rejected sync.AtomicValue[error]
	// admitted is set once the process has a session, as it can only have one.
	admitted    atomic.Bool
	reaped      atomic.Bool
	actorStart  atomic.Uint32      // Dedicated actor handoff: undecided, abandoned, or committed.
	actor       wire.Addr          // The actor that was committed to the process, if dedicated. Protected by Spawner.mu.
	function    bool               // Leased to run a function, if dedicated. Protected by Spawner.mu.
	cancelStart context.CancelFunc // Cancels private bootstrap if it is still running.
	// session is the session with the process. Only set once it is ready.
	session sync.AtomicValue[*sock.Session]

	// Shared work accounting is protected by Spawner.mu.
	sessions          int
	actors            int
	pendingActors     map[wire.Addr]uint64   // The lease that each was started with.
	registered        map[wire.Addr]struct{} // Its registered actors, which forget() removes.
	holders           map[uint64]int         // How many leases of it each worker holds, by worker ID.
	calls             map[uint64]*lease
	reservations      int // Top-level Go calls, including those not yet running.
	unreservedLimited int // Running limited calls without a reservation, including stream items.
	orphaned          int // Running invocations whose lease ended before they did.
	orphanedLimited   int
	retiring          bool
}

const (
	actorAbandoned = 1
	actorCommitted = 2
)

// load is used to pick the least busy process. Spawner.mu must be held.
func (p *process) load() int {
	return p.sessions + p.actors + p.orphaned
}

// retireIfIdle takes the worker out of scheduling before it can be killed. Spawner.mu must be held.
func (p *process) retireIfIdle() bool {
	if p.retiring || p.orphanedLimited == 0 || p.sessions != 0 || p.actors != 0 {
		return false
	}
	p.retiring = true
	return true
}

func (p *process) available() bool {
	if p.reaped.Load() {
		return false
	}
	sess, ok := p.session.LoadOk()
	return !ok || !sess.Closed()
}

// kill kills the process and everything it started that stayed in its process group.
func (p *process) kill(ctx context.Context) {
	if p.cancelStart != nil {
		p.cancelStart()
	}
	<-p.launched
	p.signalMu.Lock()
	defer p.signalMu.Unlock()
	p.killLocked(ctx)
}

func (p *process) killLocked(ctx context.Context) {
	if p.reaped.Load() || p.gone || p.cmd.Process == nil {
		return
	}

	var groupErr error
	if !p.waiting {
		groupErr = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
	}
	// A group signal can succeed even if permission to signal the leader is missing.
	err := p.cmd.Process.Kill()
	if err != nil && !errors.Is(err, os.ErrProcessDone) {
		context.Log(ctx).Error("goproc: could not signal worker", "node", p.id, "error", err.Error())
		if err := p.setup.Kill(); err != nil {
			context.Log(ctx).Error("goproc: could not kill worker cgroup", "node", p.id, "error", err.Error())
		}
		if sess, ok := p.session.LoadOk(); ok {
			sess.Close()
		} else if p.control != nil {
			p.control.Close()
		}
	}
	p.reportGroupError(ctx, groupErr)
}

func (p *process) reap(ctx context.Context) error {
	err := waitForExit(p.cmd.Process.Pid)
	p.signalMu.Lock()
	if err == nil {
		p.gone = true
		p.reportGroupError(ctx, syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL))
	} else {
		context.Log(ctx).Error("goproc: could not observe worker exit before reaping", "node", p.id, "error", err.Error())
		// Once Wait starts, signaling the group could hit a reused PID.
		p.killLocked(ctx)
	}
	p.waiting = true
	p.signalMu.Unlock()
	err = p.cmd.Wait()
	p.reaped.Store(true)
	return err
}

func (p *process) reportGroupError(ctx context.Context, err error) {
	if groupSignalFailed(err) {
		context.Log(ctx).Error("goproc: could not kill worker process group", "node", p.id, "error", err.Error())
	}
}

// groupSignalFailed reports if err from signaling the process group of a worker means that the group may still be
// there. Its worker may have exited already: then the group can be gone, or hold only processes that were not reaped.
func groupSignalFailed(err error) bool {
	return err != nil && !errors.Is(err, syscall.ESRCH) && !zombieGroupSignalError(err)
}

// wait waits for the process to end, but not longer than d. It reports if the process ended.
func (p *process) wait(d time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	_, r := chans.Get(ctx, p.done)
	return r.Closed()
}

// lease is a lease on a process. It implements call.Lease.
type lease struct {
	s *Spawner
	p *process

	id       uint64
	limited  bool
	reserved bool
	running  bool // Protected by Spawner.mu.
	released bool // Protected by Spawner.mu.
}

// Node implements call.Lease.
func (l *lease) Node() uint64 {
	return l.p.id
}

// ID implements call.Lease.
func (l *lease) ID() uint64 {
	return l.id
}

// Release implements call.Lease.
func (l *lease) Release(outcome wire.Outcome) string {
	if l.s.args.Shared > 0 {
		return l.releaseShared(outcome)
	}

	grace := l.s.args.CancelGrace
	switch outcome {
	case wire.OutcomeDetached:
		// The commit of an actor whose start was not confirmed may still be on its way. If it does not arrive in time,
		// there is no actor, and nothing else would end the process.
		time.AfterFunc(l.s.args.StartTimeout, func() {
			if l.p.actorStart.CompareAndSwap(0, actorAbandoned) {
				l.p.kill(l.s.ctx)
			}
		})
		return ""
	case wire.OutcomeDone:
		// It exits by itself. Don't make the caller wait for that, but do make sure of it.
		l.s.submit(
			func() {
				if !l.p.wait(grace) {
					l.p.kill(l.s.ctx)
				}
			},
		)
		return ""
	case wire.OutcomeLost:
		// It is most likely exiting, so let it finish in order to learn why.
		l.p.wait(grace)
	case wire.OutcomeAbandoned:
		if !l.p.actorStart.CompareAndSwap(0, actorAbandoned) && l.p.actorStart.Load() == actorCommitted {
			return "" // A committed actor outlives the caller that leased its worker.
		}
	}
	l.p.kill(l.s.ctx)
	if !l.p.wait(grace) {
		return ""
	}
	return l.p.exit
}

// releaseShared releases a lease, recycling the process if an abandoned limited call is its only remaining work.
func (l *lease) releaseShared(outcome wire.Outcome) string {
	s, p := l.s, l.p
	s.mu.Lock()
	p.sessions--
	delete(p.calls, l.id)
	l.released = true
	if l.reserved {
		p.reservations--
	}
	if l.running {
		p.orphaned++
		if l.limited {
			p.orphanedLimited++
			if l.reserved {
				p.unreservedLimited++
			}
		}
	}
	recycle := p.retireIfIdle()
	s.wakePool(p.jail)
	s.mu.Unlock()
	if recycle {
		p.kill(s.ctx)
	}

	if outcome != wire.OutcomeLost || !l.p.wait(l.s.args.CancelGrace) {
		return ""
	}
	return l.p.exit
}

// beginCall pairs worker execution with a live lease. Completion is reported by the worker even if the caller goes away.
func (s *Spawner) beginCall(ctx context.Context, p *process, id uint64) (*lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := p.calls[id]
	if l == nil || l.running {
		return nil, errors.E(ctx, errors.CatProcess, errors.TypeNoProc, fmt.Errorf("call lease %d is not available", id))
	}
	l.running = true
	if l.limited && !l.reserved {
		p.unreservedLimited++
	}
	return l, nil
}

func (l *lease) finishCall() {
	s, p := l.s, l.p
	s.mu.Lock()
	defer s.mu.Unlock()
	l.running = false
	if l.limited && (!l.reserved || l.released) {
		p.unreservedLimited--
	}
	if l.released {
		p.orphaned--
		if l.limited {
			p.orphanedLimited--
		}
	}
	s.wakePool(p.jail)
}

// endedBySIGSYS reports if SIGSYS ended the process of cmd, as a seccomp filter does.
func endedBySIGSYS(cmd *exec.Cmd) bool {
	if cmd.ProcessState == nil {
		return false
	}
	ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
	return ok && ws.Signaled() && ws.Signal() == syscall.SIGSYS
}

// exitString describes how a process ended.
func exitString(cmd *exec.Cmd, err error) string {
	if cmd.ProcessState != nil {
		return cmd.ProcessState.String()
	}
	return fmt.Sprintf("unknown exit status: %v", err)
}

// outputPipes forwards what a process writes to its stdout and stderr through pipes of its own. Unlike when os/exec
// copies them, waiting for the process does not wait for the copying, which can take as long as where it goes does not
// take more, such as a stdout that nobody reads.
type outputPipes struct {
	readers, writers []*os.File
	dsts             []*pump
	done             chan struct{} // Closed by stop(), which ends forwarding.
	stopOnce         gosync.Once
	forwarding       gosync.WaitGroup
	ended            func() // If not nil, called once forwarding ended.

	// sending is set while the forwarder of each output waits for its pump to take what it read. activity counts its
	// reads, and the sends that completed, counted before sending is cleared.
	sending  [2]atomic.Bool
	activity [2]atomic.Uint64

	mu     gosync.Mutex
	timer  *time.Timer // Of stop(), stopped once forwarding ended so that it does not hold o.
	over   bool        // Forwarding ended.
	extend bool        // The timer is of drain(): forwarding goes on while the pumps that it waits for write.
	seen   [2]uint64   // What the pumps had written when the timer was set.
	acted  [2]uint64   // The activity of the forwarders then.
	gen    uint64      // Of the timer: one that fired while another was set does nothing.
}

// pipeOutput makes cmd write its stdout and stderr to pipes, whose reading ends are forwarded to stdout and stderr once
// started() is called.
func pipeOutput(cmd *exec.Cmd, stdout, stderr *pump) (*outputPipes, error) {
	o := &outputPipes{dsts: []*pump{stdout, stderr}, done: make(chan struct{})}
	for _, dst := range []*io.Writer{&cmd.Stdout, &cmd.Stderr} {
		r, w, err := os.Pipe()
		if err != nil {
			for _, f := range append(o.readers, o.writers...) {
				f.Close()
			}
			return nil, err
		}
		// A worker of another user may open its stdout and stderr again, as /dev/stderr, which only the owner of the
		// pipe could. Only processes that hold the pipe, or may trace one that does, can reach it by a path at all.
		w.Chmod(0o622)
		o.readers, o.writers = append(o.readers, r), append(o.writers, w)
		*dst = w
	}
	return o, nil
}

// started closes the writing ends that the process got, and forwards what it writes. Call it once the process started,
// or failed to.
func (o *outputPipes) started() {
	for _, w := range o.writers {
		w.Close()
	}
	for i, r := range o.readers {
		o.forwarding.Go(func() {
			defer r.Close()
			buf := make([]byte, pumpChunk)
			for {
				n, err := r.Read(buf)
				if n > 0 {
					o.activity[i].Add(1)
					o.sending[i].Store(true)
					sent := o.dsts[i].send(append([]byte(nil), buf[:n]...), o.done)
					o.activity[i].Add(1)
					o.sending[i].Store(false)
					if !sent {
						return
					}
				}
				if err != nil {
					return
				}
			}
		})
	}
	go func() {
		o.forwarding.Wait()
		o.mu.Lock()
		o.over = true
		if o.timer != nil {
			o.timer.Stop()
		}
		o.mu.Unlock()
		if o.ended != nil {
			o.ended()
		}
	}()
}

// stop ends forwarding after d, also of what the process, or what it started, still writes then, or waits to write.
func (o *outputPipes) stop(d time.Duration) {
	o.stopAfter(d, false)
}

// drain is stop, except that forwarding goes on after d while what it forwards is being written, if slowly, such as to
// a stdout that is read slowly: what the process wrote would be lost otherwise. It ends once a pump that forwarding
// waits for wrote nothing for drainProgress, as to a stdout that nobody reads, or when forwarding waits for none, as
// when what the process started keeps its pipes open without writing.
func (o *outputPipes) drain(d time.Duration) {
	o.stopAfter(d, true)
}

// drainProgress is how long a pump that forwarding waits for may write nothing before drain() gives up on it.
const drainProgress = time.Second

func (o *outputPipes) stopAfter(d time.Duration, extend bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.over {
		return
	}
	if o.timer != nil {
		o.timer.Stop()
	}
	o.extend, o.seen = extend, o.written()
	for i := range o.acted {
		o.acted[i] = o.activity[i].Load()
	}
	o.gen++
	gen := o.gen
	o.timer = time.AfterFunc(d, func() { o.expire(gen) })
}

// written returns how much each pump wrote, in pieces.
func (o *outputPipes) written() [2]uint64 {
	var w [2]uint64
	for i, p := range o.dsts {
		w[i] = p.written.Load()
	}
	return w
}

// expire ends forwarding, unless drain() set it to go on while what it forwards is written: a pump wrote since the
// last time, and its forwarder waits for it, or read or handed it more since, as it does between sends.
func (o *outputPipes) expire(gen uint64) {
	o.mu.Lock()
	if gen != o.gen {
		o.mu.Unlock()
		return // Another timer was set since this one fired.
	}
	if o.extend && !o.over {
		now := o.written()
		var sending [2]bool
		var acted [2]uint64
		for i := range o.dsts {
			// sending first: a send that completes after is counted before sending is cleared.
			sending[i] = o.sending[i].Load()
			acted[i] = o.activity[i].Load()
		}
		for i := range o.dsts {
			if now[i] != o.seen[i] && (sending[i] || acted[i] != o.acted[i]) {
				o.seen, o.acted = now, acted
				o.timer = time.AfterFunc(drainProgress, func() { o.expire(gen) })
				o.mu.Unlock()
				return
			}
		}
	}
	o.mu.Unlock()
	o.stopOnce.Do(func() {
		close(o.done)
		for _, r := range o.readers {
			r.Close()
		}
	})
}

const (
	// pumpChunk is the most that a forwarder reads at once.
	pumpChunk = 32 << 10
	// pumpPiece is the most that a pump writes at once, so that drain() sees it make progress to a slow reader. It is
	// PIPE_BUF, the most that a write to a pipe keeps together.
	pumpPiece = 4096
	// pumpQueue is how many chunks a pump holds. What forwarders read waits beyond that, and processes that write more
	// wait for their pipes.
	pumpQueue = 16
)

// pump writes what forwarders send it to a destination, from a goroutine of its own. A destination that does not take
// more, such as a stdout that nobody reads, then holds up that goroutine only: forwarders give up waiting for it when
// stopped. Errors writing are ignored, so that the processes can keep writing, as they could not if forwarding stopped.
type pump struct {
	written  atomic.Uint64 // How many pieces of at most pumpPiece bytes it wrote.
	in       chan pumpItem
	stopping chan struct{} // Closed by stop().
	done     chan struct{} // Closed once the pump stopped, after writing what was queued.
	stopOnce gosync.Once
}

// pumpItem is what a pump writes, or, if flushed is not nil, what it closes once it wrote what was queued before.
type pumpItem struct {
	b       []byte
	flushed chan struct{}
}

func newPump(w io.Writer) *pump {
	p := &pump{in: make(chan pumpItem, pumpQueue), stopping: make(chan struct{}), done: make(chan struct{})}
	do := func(it pumpItem) {
		if it.flushed != nil {
			close(it.flushed)
			return
		}
		for b := it.b; len(b) > 0; b = b[min(len(b), pumpPiece):] {
			w.Write(b[:min(len(b), pumpPiece)])
			p.written.Add(1)
		}
	}
	go func() {
		defer close(p.done)
		for {
			select {
			case it := <-p.in:
				do(it)
			case <-p.stopping:
				for {
					select {
					case it := <-p.in:
						do(it)
					default:
						return
					}
				}
			}
		}
	}()
	return p
}

// send queues b, unless done is closed or the pump stops first. It reports if it queued b.
func (p *pump) send(b []byte, done <-chan struct{}) bool {
	select {
	case p.in <- pumpItem{b: b}:
		return true
	case <-done:
		return false
	case <-p.stopping:
		return false
	}
}

// flush reports if the pump wrote what was queued before it was called, waiting for that until deadline, or for as long
// as it takes if deadline is zero.
func (p *pump) flush(deadline time.Time) bool {
	var expired <-chan time.Time
	if !deadline.IsZero() {
		t := time.NewTimer(time.Until(deadline))
		defer t.Stop()
		expired = t.C
	}
	flushed := make(chan struct{})
	select {
	case p.in <- pumpItem{flushed: flushed}:
	case <-expired:
		return false
	case <-p.stopping:
		return false
	}
	select {
	case <-flushed:
		return true
	case <-p.done:
		// Stopped before taking the marker, or after, as it writes what is queued first.
		select {
		case <-flushed:
			return true
		default:
			return false
		}
	case <-expired:
		return false
	}
}

// stop makes the pump end once it wrote what is queued.
func (p *pump) stop() {
	p.stopOnce.Do(func() { close(p.stopping) })
}

// pumpSet is a pump to each of stdout and stderr, as they were when it was made.
type pumpSet struct {
	key   [2]*os.File
	pumps []*pump
	outs  []io.WriteCloser // What the pumps write to, which they own; nil for one that discards.
	users int              // Processes whose output is being forwarded to the pumps.
	held  uint64           // How many times the set was held, so that what closes it sees that it was held again.
	// closing is set while a goroutine waits for the pumps to write everything, to close them unless held again. There
	// is one at most, as a set that is held up would otherwise gather one for each time it was let go of.
	closing bool
}

// sharedPumps are the pumps to stdout and stderr of every Spawner, made again when those are changed. A set is kept while
// processes forward to it, and until it wrote what they sent: its duplicates are closed then, so that what reads stdout,
// such as the test of an example, sees its end once the processes that wrote to it ended. A destination that takes no
// more, such as a stdout that nobody reads, holds up the goroutines of its set, as closing does not end a write that
// waits: sharing them means that one set is held up for each destination, not one for each Runtime.
var sharedPumps struct {
	mu   gosync.Mutex
	sets map[[2]*os.File]*pumpSet
}

// holdPumps returns the pumps to stdout and stderr for a process, which must let go of them with releasePumps().
func holdPumps() (*pumpSet, error) {
	sp := &sharedPumps
	sp.mu.Lock()
	defer sp.mu.Unlock()
	key := [2]*os.File{os.Stdout, os.Stderr}
	set := sp.sets[key]
	if set == nil {
		files, err := openOutputs(key)
		if err != nil {
			return nil, err
		}
		set = &pumpSet{key: key}
		for i, f := range files {
			var w io.Writer = io.Discard
			if f != nil {
				out := io.WriteCloser(f)
				if sameFile(key[i], f) {
					out = &follower{src: key[i], f: f}
				}
				w = out
				set.outs = append(set.outs, out)
			} else {
				set.outs = append(set.outs, nil)
			}
			set.pumps = append(set.pumps, newPump(w))
		}
		if sp.sets == nil {
			sp.sets = map[[2]*os.File]*pumpSet{}
		}
		sp.sets[key] = set
	}
	set.users++
	set.held++
	return set, nil
}

// releasePumps lets go of a set from holdPumps(). The last to let go closes it once it wrote what it was sent.
func releasePumps(set *pumpSet) {
	sp := &sharedPumps
	sp.mu.Lock()
	set.users--
	start := set.users == 0 && !set.closing
	set.closing = set.closing || start
	sp.mu.Unlock()
	if !start {
		return
	}
	go func() {
		sp.mu.Lock()
		defer sp.mu.Unlock()
		for {
			held := set.held
			sp.mu.Unlock()
			for _, p := range set.pumps {
				p.flush(time.Time{})
			}
			sp.mu.Lock()
			if set.users > 0 || sp.sets[set.key] != set {
				set.closing = false
				return // Held again, by a process that writes to it: the last to let go of it then closes it.
			}
			if set.held == held {
				break
			}
			// Held and let go of again while flushing, after what it was sent then may have been queued.
		}
		set.closing = false
		delete(sp.sets, set.key)
		for _, p := range set.pumps {
			p.stop()
		}
		for _, out := range set.outs {
			if out != nil {
				out.Close() // The pumps wrote everything, and nothing sends them more.
			}
		}
	}()
}

// outputs forwards what the jailed workers of a Spawner write to the stdout and stderr of this process.
type outputs struct {
	mu     gosync.Mutex
	active map[*outputPipes]*pumpSet
	used   map[*pumpSet]struct{} // Sets that workers forwarded to, whose pumps may still be writing what they sent.
	closed bool
}

// pipe makes cmd write its stdout and stderr to pipes that are forwarded to those of this process, see pipeOutput().
func (o *outputs) pipe(cmd *exec.Cmd) (*outputPipes, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return nil, fmt.Errorf("the output of workers is not forwarded anymore")
	}
	set, err := holdPumps()
	if err != nil {
		return nil, err
	}
	p, err := pipeOutput(cmd, set.pumps[0], set.pumps[1])
	if err != nil {
		releasePumps(set)
		return nil, err
	}
	if o.active == nil {
		o.active, o.used = map[*outputPipes]*pumpSet{}, map[*pumpSet]struct{}{}
	}
	for used := range o.used {
		if isDone(used.pumps[0].done) {
			delete(o.used, used) // Closed once it wrote everything; workers get another set after that.
		}
	}
	o.active[p] = set
	o.used[set] = struct{}{}
	p.ended = func() {
		o.mu.Lock()
		delete(o.active, p)
		o.mu.Unlock()
		releasePumps(set)
	}
	return p, nil
}

// close waits up to d for what workers wrote to be written to stdout and stderr, and then stops forwarding it. The
// workers must have exited.
func (o *outputs) close(d time.Duration) {
	o.mu.Lock()
	o.closed = true
	active := make([]*outputPipes, 0, len(o.active))
	for p := range o.active {
		active = append(active, p)
	}
	sets := o.used
	o.mu.Unlock()

	deadline := time.Now().Add(d)
	for _, p := range active {
		p.stop(time.Until(deadline))
	}
	for _, p := range active {
		p.forwarding.Wait() // Ends by the deadline, when p stops.
	}
	// Forwarding may only have ended at the deadline: what it sent last still gets a moment to be written.
	if least := time.Now().Add(100 * time.Millisecond); deadline.Before(least) {
		deadline = least
	}
	// Each is given until the deadline, also when another takes all of it, such as a stdout that nobody reads.
	var flushing gosync.WaitGroup
	for set := range sets {
		for _, p := range set.pumps {
			flushing.Go(func() { p.flush(deadline) })
		}
	}
	flushing.Wait()
}

// isDone reports if c is closed.
func isDone(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// openOutputs returns what the output of workers is forwarded to, duplicates of stdout and stderr, or nil for one that is
// nil or closed, whose output is discarded as when it is written to a closed file. Tests replace it.
var openOutputs = func(outs [2]*os.File) ([]*os.File, error) {
	var files []*os.File
	for _, f := range outs {
		if f == nil {
			files = append(files, nil)
			continue
		}
		dup, err := dupAbove2(f)
		switch {
		case stderrors.Is(err, unix.EBADF):
			dup = nil
		case err != nil:
			for _, f := range files {
				if f != nil {
					f.Close()
				}
			}
			return nil, fmt.Errorf("duplicate %s for the output of workers: %w", f.Name(), err)
		}
		files = append(files, dup)
	}
	return files, nil
}

// follower writes to a duplicate of src, which it makes again when the descriptor of src was made to lead to another
// file, as by dup2 onto stdout: what it writes goes where src leads, as for a process that inherits src. It does not
// write to the descriptor of src, on which Go ends the program with SIGPIPE, for stdout and stderr, once what reads it
// is gone.
type follower struct {
	src *os.File
	mu  gosync.Mutex
	f   *os.File
}

func (w *follower) Write(b []byte) (int, error) {
	w.mu.Lock()
	if w.f != nil && !sameFile(w.src, w.f) {
		if dup, err := dupAbove2(w.src); err == nil {
			w.f.Close()
			w.f = dup
		}
	}
	f := w.f
	w.mu.Unlock()
	if f == nil {
		return 0, os.ErrClosed
	}
	return f.Write(b)
}

func (w *follower) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return os.ErrClosed
	}
	err := w.f.Close()
	w.f = nil
	return err
}

// file returns the duplicate that w writes to now, nil once closed.
func (w *follower) file() *os.File {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f
}

// sameFile reports if a and b lead to the same file. It reports true if either cannot be inspected, such as a closed
// one, so that a follower keeps what it has.
func sameFile(a, b *os.File) bool {
	var stats [2]unix.Stat_t
	for i, f := range []*os.File{a, b} {
		rc, err := f.SyscallConn()
		if err != nil {
			return true
		}
		var serr error
		if err := rc.Control(func(fd uintptr) { serr = unix.Fstat(int(fd), &stats[i]) }); err != nil || serr != nil {
			return true
		}
	}
	return stats[0].Dev == stats[1].Dev && stats[0].Ino == stats[1].Ino
}

// dupAbove2 returns a duplicate of f at a descriptor above 2, which is not inherited by processes that this one starts.
func dupAbove2(f *os.File) (*os.File, error) {
	rc, err := f.SyscallConn()
	if err != nil {
		return nil, unix.EBADF // Closed.
	}
	fd := -1
	if cerr := rc.Control(func(old uintptr) { fd, err = unix.FcntlInt(old, unix.F_DUPFD_CLOEXEC, 3) }); cerr != nil {
		return nil, unix.EBADF
	}
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), f.Name()), nil
}
