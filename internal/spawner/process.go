package spawner

import (
	"fmt"
	"os/exec"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"

	"github.com/johnsiilver/goproc/internal/sock"
	"github.com/johnsiilver/goproc/internal/wire"
)

// process is a child process.
type process struct {
	id     uint64
	socket string // The socket it listens on for other nodes.
	cmd    *exec.Cmd
	start  time.Time

	// ready is closed when the process can be used.
	ready     chan struct{}
	readyOnce sync.Once
	// done is closed when the process is gone.
	done chan struct{}
	// exit describes how the process ended. Only valid once done is closed.
	exit string
	// rejected is why the spawner refused the process, if it did.
	rejected sync.AtomicValue[error]
	// admitted is set once the process has a session, as it can only have one.
	admitted atomic.Bool
	// session is the session with the process. Only set once it is ready.
	session sync.AtomicValue[*sock.Session]

	// sessions is how many leases there are on a shared process. Protected by Spawner.mu.
	sessions int
	// actors is how many actors there are. Protected by Spawner.mu.
	actors int
}

// load is used to pick the least busy process. Spawner.mu must be held.
func (p *process) load() int {
	return p.sessions + p.actors
}

// kill kills the process and everything it started that stayed in its process group.
func (p *process) kill() {
	if p.gone() {
		return // The ID could belong to something else by now.
	}
	syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
}

// gone reports if the process has ended.
func (p *process) gone() bool {
	_, _, closed := chans.TryGet(p.done)
	return closed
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
}

// Node implements call.Lease.
func (l *lease) Node() uint64 {
	return l.p.id
}

// Release implements call.Lease.
func (l *lease) Release(outcome wire.Outcome) string {
	if l.s.args.Shared > 0 {
		return l.releaseShared(outcome)
	}

	grace := l.s.args.CancelGrace
	switch outcome {
	case wire.OutcomeDetached:
		return ""
	case wire.OutcomeDone:
		// It exits by itself. Don't make the caller wait for that, but do make sure of it.
		l.s.submit(
			func() {
				if !l.p.wait(grace) {
					l.p.kill()
				}
			},
		)
		return ""
	case wire.OutcomeLost:
		// It is most likely exiting, so let it finish in order to learn why.
		l.p.wait(grace)
	}
	l.p.kill()
	if !l.p.wait(grace) {
		return ""
	}
	return l.p.exit
}

// releaseShared releases a shared process, which is never killed because others are using it.
func (l *lease) releaseShared(outcome wire.Outcome) string {
	l.s.mu.Lock()
	l.p.sessions--
	l.s.mu.Unlock()

	if outcome != wire.OutcomeLost || !l.p.wait(l.s.args.CancelGrace) {
		return ""
	}
	return l.p.exit
}

// exitString describes how a process ended.
func exitString(cmd *exec.Cmd, err error) string {
	if cmd.ProcessState != nil {
		return cmd.ProcessState.String()
	}
	return fmt.Sprintf("unknown exit status: %v", err)
}
