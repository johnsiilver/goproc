package call

import (
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/goproc/internal/wire"
)

// Outbox keeps the streams whose last message was sent without waiting for an answer, such as the Release of a lease
// or the Ack that lets an actor run, until the other side closes them. The muxer drops what a stream received but was
// not read yet when its session ends, so if this process exits right after sending such a message, the message can be
// lost. A process that exits passes Conns() to sock.Finish() first. It is safe for concurrent use. Create one with
// NewOutbox(). A nil *Outbox closes the streams it is given, for a process whose exit ends everything anyway.
type Outbox struct {
	ctx context.Context // Supplies the worker pool.

	mu    sync.Mutex // Protects everything below.
	conns map[*wire.Conn]struct{}
}

// NewOutbox returns an empty Outbox. ctx only supplies values.
func NewOutbox(ctx context.Context) *Outbox {
	return &Outbox{ctx: context.WithoutCancel(ctx), conns: map[*wire.Conn]struct{}{}}
}

// add takes over conn, on which nothing more is sent and nothing is expected back. The other side reads EOF after what
// was sent, and conn is closed once the other side closes it as well.
func (o *Outbox) add(conn *wire.Conn) {
	if o == nil {
		conn.Close()
		return
	}
	conn.CloseWrite()

	o.mu.Lock()
	o.conns[conn] = struct{}{}
	o.mu.Unlock()
	if !context.Pool(o.ctx).Default().Submit( // Waits for the other side, which can take a while.
		o.ctx,
		func() {
			conn.Recv[wire.Ack]() // Nothing is sent, so this returns when the other side closes the stream.
			o.remove(conn)
		},
	) {
		o.remove(conn)
	}
}

// remove forgets and closes conn.
func (o *Outbox) remove(conn *wire.Conn) {
	o.mu.Lock()
	delete(o.conns, conn)
	o.mu.Unlock()
	conn.Close()
}

// Conns returns the streams whose message may not have arrived yet.
func (o *Outbox) Conns() []*wire.Conn {
	o.mu.Lock()
	defer o.mu.Unlock()

	conns := make([]*wire.Conn, 0, len(o.conns))
	for conn := range o.conns {
		conns = append(conns, conn)
	}
	return conns
}
