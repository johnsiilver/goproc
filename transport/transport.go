/*
Package transport defines how goproc carries many streams over one connection between two of its processes.

goproc connects its processes with Unix sockets, or with a socket pair for a jailed worker. It authenticates each
connection with a handshake of its own, and then hands the connection to a Mux, which turns it into a Session: any
number of streams, which both sides can open. goproc's messages, their framing and their encoding (see the codec
package) run on those streams, so a Mux only moves bytes. The default Mux is a fast multiplexer made for this; select
another with goproc.WithTransport(), for example one that runs on gRPC.

Like a codec, a Mux is identified by its type: every process makes its own as the zero value of that type, so the zero
value must be usable. All processes run the same executable, so they all have the type.
*/
package transport

import (
	"errors"
	"io"
	"net"
	"time"

	"context"
)

// ErrEnded is what errors from a Session or a Stream wrap when the session ended or the stream was reset: the other
// process is gone, or it gave up on the stream. goproc then reports the other process as lost.
var ErrEnded = errors.New("transport: session ended or stream reset")

// Config describes one end of a session.
type Config struct {
	// Client is true at the end that dialed the connection. Exactly one end of a session is the client.
	Client bool
	// Private is true for the session between the original process and a jailed worker. Both ends agree on it.
	Private bool
	// Untrusted is true at the original process's end of a private session: the jailed worker at the other end may be
	// hostile. The Session must then bound the memory that the worker can make it hold, such as data sent on streams
	// that nobody reads yet. goproc itself resets streams opened by the worker beyond MaxIncomingStreams.
	Untrusted bool
	// MaxIncomingStreams is how many streams that the other side opened may be open at once. 0 is no limit. A Session
	// may reset streams beyond it; goproc resets those it cannot handle anyway.
	MaxIncomingStreams int
}

// Mux starts sessions. Its zero value must be usable, see the package documentation.
type Mux interface {
	// Session starts a session on conn, which it owns from then on, including when it returns an error. ctx supplies
	// values, such as the logger, and limits how long starting may take. The session must not end when ctx does.
	Session(ctx context.Context, conn net.Conn, config Config) (Session, error)
}

// Session carries streams over one connection. It must be safe for concurrent use.
type Session interface {
	// Open opens a stream. It fails with an error that wraps ErrEnded once the session ended.
	Open(ctx context.Context) (Stream, error)
	// Accept returns the next stream that the other side opened. Any error means that the session ended.
	Accept() (Stream, error)
	// Close ends the session and all of its streams.
	Close() error
	// Done returns a channel that is closed once the session ended, for whatever reason.
	Done() <-chan struct{}
}

// Stream is a bidirectional byte stream of a Session. One goroutine may read while another writes.
//
// When Write fails, it must return the number of bytes that the other side may receive, as io.Writer does: goproc sends
// a message again on another stream if a write fails before it took all of it, and not if Write reported writing all of
// it. A Write that returns len(p) with an error is taken as possibly delivered.
type Stream interface {
	io.Reader
	io.Writer
	// Close ends the stream normally. The other side reads EOF once it read everything sent before. What arrives
	// afterwards may be dropped.
	Close() error
	// CloseWrite tells the other side that nothing more is sent: it reads EOF once it read everything sent before. This
	// side can still read.
	CloseWrite() error
	// Reset aborts the stream. Reads and writes fail on both sides, also for what was not received yet.
	Reset() error
	// SetDeadline sets the deadline of reads and writes, as net.Conn does.
	SetDeadline(t time.Time) error
	// SetReadDeadline sets the deadline of reads. A read that it ends returns an error that is os.ErrDeadlineExceeded or
	// a net.Error whose Timeout() is true, as net.Conn does: goproc tells that apart from the other side ending the
	// stream.
	SetReadDeadline(t time.Time) error
	// SetWriteDeadline sets the deadline of writes.
	SetWriteDeadline(t time.Time) error
}

// Flusher is a Stream that can wait until what was written was handed to the connection. A process that exits right
// after sending its last messages flushes the streams they were sent on. A Stream whose writes do not return before
// that does not need it.
type Flusher interface {
	// Flush returns once everything written before was written to the connection, or once it never will be, or when ctx
	// ends.
	Flush(ctx context.Context) error
}

// Syncer is a Session that can confirm that the other side received everything that was handed to the connection.
// A process that is about to exit, and with that to end its sessions, uses it to make sure that its last messages
// arrive. Without it, goproc can only flush them, and the other side can lose what it did not read before the session
// ended.
type Syncer interface {
	// Sync returns once the other side received everything that was written to the connection before, or when ctx ends.
	Sync(ctx context.Context) error
}
