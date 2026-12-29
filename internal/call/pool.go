package call

import (
	"errors"
	"net"
	"os"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
)

const (
	// maxIdle limits how many streams are kept, as each one holds buffers here and in the other process.
	maxIdle = 64
	// maxIdleNode is the same, but for streams to a single node.
	maxIdleNode = 16
	// idleTimeout is how long a stream is kept without being used.
	idleTimeout = 30 * time.Second
)

// Pool holds deliver streams that are ready for another message. A stream that is in use is not in here, so it never
// has more than one user. Streams of a session that ended are dropped. It is safe for concurrent use. Create one with
// NewPool().
type Pool struct {
	timeout time.Duration

	mu      sync.Mutex // Protects everything below.
	closed  bool
	streams []idleStream // The one that was used last is at the end.
	timer   *time.Timer  // Calls expire(). nil if there are no streams.
}

type idleStream struct {
	*link
	node  uint64
	since time.Time
	// alive receives once watch() stops, if the stream is still usable.
	alive chan bool
}

// watch reads from an idle stream, on which nothing is to arrive, so that a stream whose other side ended, such as one
// to an actor that exited, is not used again. take() stops it with a deadline, which is the only way it should end.
func watch(l *link, alive chan<- bool) {
	var b [1]byte
	n, err := l.Conn.Stream.Read(b[:])
	var timeout net.Error
	alive <- n == 0 && (errors.Is(err, os.ErrDeadlineExceeded) || errors.As(err, &timeout) && timeout.Timeout())
}

// NewPool returns a Pool without streams.
func NewPool() *Pool {
	return &Pool{timeout: idleTimeout}
}

// take removes and returns a stream to a node, which is from then on closed when ctx ends. Streams of sessions that
// ended are dropped. ok is false if there are none left.
func (p *Pool) take(ctx context.Context, node uint64) (l *link, ok bool) {
	for {
		s, ok := p.pop(node)
		if !ok {
			return nil, false
		}
		l = s.link
		l.Conn.SetReadDeadline(time.Unix(1, 0))
		usable := <-s.alive
		if usable && l.Conn.SetReadDeadline(time.Time{}) == nil && !l.sess.Closed() {
			l.bind(ctx)
			return l, true
		}
		l.Reset()
	}
}

// pop removes and returns the stream to a node that was used last.
func (p *Pool) pop(node uint64) (s idleStream, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	for at := len(p.streams) - 1; at >= 0; at-- {
		if s := p.streams[at]; s.node == node {
			p.remove(at)
			return s, true
		}
	}
	return idleStream{}, false
}

// put hands over a stream that has no request in progress. It is closed if it can't be kept.
func (p *Pool) put(node uint64, l *link) {
	if !l.unbind() { // The Context ended, which closed it.
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	same := 0
	for _, s := range p.streams {
		if s.node == node {
			same++
		}
	}
	if p.closed || same >= maxIdleNode || l.sess.Closed() {
		l.Close()
		return
	}
	if len(p.streams) >= maxIdle {
		p.streams[0].Close()
		p.remove(0)
	}
	alive := make(chan bool, 1)
	go watch(l, alive) // Ends when the stream is taken or closed.
	p.streams = append(p.streams, idleStream{link: l, node: node, since: time.Now(), alive: alive})
	if p.timer == nil {
		p.timer = time.AfterFunc(p.timeout, p.expire)
	}
}

// remove removes a stream without closing it. p.mu must be held.
func (p *Pool) remove(at int) {
	copy(p.streams[at:], p.streams[at+1:])
	p.streams[len(p.streams)-1] = idleStream{} // Do not keep it in memory.
	p.streams = p.streams[:len(p.streams)-1]
}

// expire closes the streams that were not used for too long, and those of sessions that ended.
func (p *Pool) expire() {
	p.mu.Lock()
	defer p.mu.Unlock()

	kept := p.streams[:0]
	for _, s := range p.streams {
		if s.sess.Closed() || time.Since(s.since) >= p.timeout {
			s.Close()
			continue
		}
		kept = append(kept, s)
	}
	clear(p.streams[len(kept):]) // Do not keep them in memory.
	p.streams = kept

	p.timer = nil
	if len(p.streams) > 0 {
		p.timer = time.AfterFunc(p.timeout-time.Since(p.streams[0].since), p.expire)
	}
}

// Close closes all streams. Those that are in use are closed when they are done.
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.closed = true
	if p.timer != nil {
		p.timer.Stop()
	}
	for _, s := range p.streams {
		s.Close()
	}
	p.streams = nil
}
