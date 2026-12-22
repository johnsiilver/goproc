package sock

import (
	"encoding/gob"
	"fmt"
	"io"
	"math"
	"net"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/wire"
	splat "github.com/johnsiilver/splat"
	"github.com/johnsiilver/splat/buffers"
	"github.com/johnsiilver/splat/transport"
)

const (
	// writeTimeout is how long a write to the connection may block before the muxer gives up on the session. Both ends
	// are processes on this machine, so a write only blocks if the other process does not read: it is stopped, or very
	// busy. Neither means that it is dead, which shows as EOF at once, so this is long enough never to matter.
	writeTimeout = 365 * 24 * time.Hour
	// acceptBacklog is how many streams can be opened and not accepted yet. The opening side waits when there are this
	// many, so it limits bursts, not the number of streams. Streams are accepted as soon as they arrive.
	acceptBacklog = 1024
	// maxFrame is the largest frame the muxer cuts a write into. Its default, 64 KiB, made a 4 MiB message 64 frames,
	// each a wake-up of the reader: a 4 MiB exchange on one stream took 5.5 ms against 4.4 ms with 256 KiB frames
	// (PRP/projectplan-wire-performance.md, "Phase 1b result"). It is not larger because the muxer writes at most
	// 256 KiB per batch, except that the first frame of a batch always goes: a larger frame would delay the small
	// messages of other streams for longer than a batch does.
	maxFrame = 256 * sizes.KiB
	// window is the receive window of every stream: how much a sender may send before the receiver has read it. A
	// receiver here always reads a whole message, as goproc has no size limit, so the window only decides how often a
	// large message waits for a window update. The muxer allows no more.
	window = 16 * sizes.MiB
	// sockBuffer is the kernel's send and receive buffer of a session's connection. macOS gives a Unix socket 8 KiB
	// (net.local.stream.sendspace and recvspace), so a 4 MiB message took over 500 writes and as many reads, each
	// waiting for the other process to make room. With 256 KiB, a 4 MiB exchange on one stream took 1.3 ms instead of
	// 4.6 ms. Linux already gives about 208 KiB. The kernel only uses the memory while bytes are in flight.
	sockBuffer = 256 * sizes.KiB
)

// muxConfig returns the settings of every session.
func muxConfig() *splat.Config {
	c := splat.DefaultConfig()
	// A process that is stopped or busy must not be declared dead, and a dead one shows as EOF at once.
	c.EnableKeepAlive = false
	c.ConnectionWriteTimeout = writeTimeout
	// A stream is an operation that the other process is entitled to, such as a send that waits for space in a
	// mailbox or a monitor that waits for an actor to end. A limit would make those fail under load.
	c.MaxIncomingStreams = math.MaxUint32
	c.AcceptBacklog = acceptBacklog
	c.MaxMessageSize = maxFrame
	c.MaxReceiveFrameSize = maxFrame
	c.InitialStreamWindowSize = window
	c.MaxStreamWindowSize = window
	return c
}

// Ended reports if err means that the session ended or that the stream was reset: the other process is gone, or it
// gave up on the stream. This is the one place that recognises the errors of the muxer.
func Ended(err error) bool {
	return errors.Is(err, splat.ErrStreamReset) || errors.Is(err, splat.ErrSessionShutdown) || errors.Is(err, splat.ErrRemoteGoAway)
}

// exactReader reads from a connection without reading ahead, which a gob.Decoder does unless its reader is an
// io.ByteReader. The bytes after the answer to a Preface belong to the session.
type exactReader struct {
	c net.Conn
}

// Read implements io.Reader.
func (r exactReader) Read(p []byte) (int, error) {
	return r.c.Read(p)
}

// ReadByte implements io.ByteReader.
func (r exactReader) ReadByte() (byte, error) {
	var b [1]byte
	_, err := io.ReadFull(r.c, b[:])
	return b[0], err
}

// Conn is a connection that was accepted and is not a session yet. Read its Preface, then Admit() or Refuse() it.
type Conn struct {
	c   *net.UnixConn
	enc *gob.Encoder
	dec *gob.Decoder
}

// Preface receives the Preface. It must arrive before deadline, which also applies to Admit() and Refuse().
func (c *Conn) Preface(deadline time.Time) (wire.Preface, error) {
	if err := c.c.SetDeadline(deadline); err != nil {
		return wire.Preface{}, err
	}
	var p wire.Preface
	err := c.dec.Decode(&p)
	return p, err
}

// Refuse tells the other side why it is refused, and closes the connection.
func (c *Conn) Refuse(err error) {
	c.enc.Encode(wire.Admission{Ack: wire.NewAck(err)}) // Nothing to do if the other side is gone.
	c.c.Close()
}

// Admit accepts the other side with w and starts the session. ctx supplies the logger of the session.
func (c *Conn) Admit(ctx context.Context, w wire.Welcome) (*Session, error) {
	if err := c.enc.Encode(wire.Admission{Welcome: w}); err != nil {
		c.c.Close()
		return nil, err
	}
	if err := c.c.SetDeadline(time.Time{}); err != nil {
		c.c.Close()
		return nil, err
	}
	return newSession(ctx, c.c, false)
}

// Close closes the connection.
func (c *Conn) Close() error {
	return c.c.Close()
}

// Handshake sends a Preface on c, which was just dialed, and returns the answer. It reads nothing after that, as that
// belongs to the session. It gives up when ctx ends.
func Handshake(ctx context.Context, c net.Conn, pre wire.Preface) (wire.Admission, error) {
	if d, ok := ctx.Deadline(); ok {
		if err := c.SetDeadline(d); err != nil {
			return wire.Admission{}, err
		}
	}
	stop := context.AfterFunc(ctx, func() { c.SetDeadline(time.Unix(1, 0)) })

	var a wire.Admission
	err := gob.NewEncoder(c).Encode(pre)
	if err == nil {
		err = gob.NewDecoder(exactReader{c: c}).Decode(&a)
	}
	if !stop() {
		return wire.Admission{}, ctx.Err()
	}
	if err != nil {
		return wire.Admission{}, err
	}
	if err := c.SetDeadline(time.Time{}); err != nil {
		return wire.Admission{}, err
	}
	return a, nil
}

// DialSession connects to the socket at path, sends pre and starts the session if the other side admits it. A refusal
// is returned as the error the other side gave. ctx limits how long this takes and supplies the logger of the
// session. See Dial() for which errors are retried.
func DialSession(ctx context.Context, path string, pre wire.Preface) (*Session, wire.Welcome, error) {
	c, err := Dial(ctx, path)
	if err != nil {
		return nil, wire.Welcome{}, err
	}
	a, err := Handshake(ctx, c, pre)
	if err != nil {
		c.Close()
		return nil, wire.Welcome{}, fmt.Errorf("no answer to the preface: %w", err)
	}
	if err := a.Ack.Error(ctx); err != nil {
		c.Close()
		return nil, wire.Welcome{}, err
	}
	s, err := newSession(ctx, c, true)
	if err != nil {
		return nil, wire.Welcome{}, err
	}
	return s, a.Welcome, nil
}

// Session is a connection to another process that carries any number of streams. Both sides can open streams. It is
// safe for concurrent use.
type Session struct {
	mux *splat.Session
}

// newSession starts a session on c, which it closes if that fails. Exactly one side of c must be the client.
func newSession(ctx context.Context, c net.Conn, client bool) (*Session, error) {
	if u, ok := c.(*net.UnixConn); ok {
		// Errors are ignored: a smaller buffer only makes large messages slower, and the kernel caps what it grants.
		u.SetReadBuffer(sockBuffer)
		u.SetWriteBuffer(sockBuffer)
	}
	start := splat.Server
	if client {
		start = splat.Client
	}
	mux, err := start(ctx, c, muxConfig(), nil)
	if err != nil {
		c.Close()
		return nil, err
	}
	return &Session{mux: mux}, nil
}

// Open opens a stream. If the session ended, the error satisfies Ended().
func (s *Session) Open(ctx context.Context) (*wire.Conn, error) {
	st, err := s.mux.OpenStream(ctx)
	if err != nil {
		if s.mux.IsClosed() && !Ended(err) {
			// The error is how the connection ended, such as io.EOF.
			err = fmt.Errorf("%w: %w", splat.ErrSessionShutdown, err)
		}
		return nil, err
	}
	return wire.NewConn(Stream{Stream: st}), nil
}

// Accept returns the next stream that the other side opened. An error means that the session ended.
func (s *Session) Accept() (*wire.Conn, error) {
	st, err := s.mux.AcceptStream()
	if err != nil {
		return nil, err
	}
	return wire.NewConn(Stream{Stream: st}), nil
}

// Serve calls handle with every stream that the other side opens, each in a goroutine of its own, until the session
// ends. handle owns the stream.
func (s *Session) Serve(ctx context.Context, handle func(*wire.Conn)) {
	pool := context.Pool(ctx).Default() // Handlers can wait for a long time.
	for {
		c, err := s.Accept()
		if err != nil {
			return
		}
		if !pool.Submit(context.WithoutCancel(ctx), func() { handle(c) }) {
			c.Reset()
		}
	}
}

// Done returns a channel that is closed when the session has ended.
func (s *Session) Done() <-chan struct{} {
	return s.mux.CloseChan()
}

// Closed reports if the session has ended.
func (s *Session) Closed() bool {
	return s.mux.IsClosed()
}

// Close ends the session and all of its streams.
func (s *Session) Close() error {
	return s.mux.Close()
}

// Stream is a stream of a Session. It implements wire.Stream.
type Stream struct {
	*splat.Stream
}

// flush writes an empty frame, which comes after everything written before, and waits until the muxer is done with it:
// it was written to the connection, or it never will be.
func (s Stream) flush(ctx context.Context) error {
	done := make(chan struct{})
	if err := s.Stream.WriteVec(transport.NewBorrowedVec(buffers.Buffer{}, nil, func() { close(done) }, 0)); err != nil {
		return err
	}
	if _, r := chans.Get(ctx, done); !r.Closed() {
		return ctx.Err()
	}
	return nil
}

// pingsPerBatch is how many frames the send loop of the muxer surely writes together with a ping. It writes up to
// 16 + sparseCap*flowQuantum frames at a time, and the frames are small here.
const pingsPerBatch = 16

// Finish makes sure that the other side receives everything that was sent on conns, also if this process exits right
// after it returns. The muxer drops what a stream received but was not read yet when its session ends, but not after
// the stream received EOF. So each stream is flushed and closed for writing, and then a ping on its session, which
// the send loop writes together with what is queued, shows that the EOF went out as well. It gives up after timeout.
// The streams can still be read from afterwards.
func Finish(conns []*wire.Conn, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	// Wait() gives up when ctx ends, so what runs in a Group touches nothing that is used after Wait() returns.
	flushes := context.Pool(ctx).Default().Group()
	streams := map[*splat.Session]int{}
	for _, conn := range conns {
		st, ok := conn.Stream.(Stream)
		if !ok {
			continue
		}
		streams[st.Session()]++
		flushes.Go(
			ctx,
			func(ctx context.Context) error {
				st.flush(ctx) // A stream that broke has nothing to flush.
				st.CloseWrite()
				return nil
			},
		)
	}
	flushes.Wait(ctx)

	pings := context.Pool(ctx).Default().Group()
	for sess, n := range streams {
		pings.Go(
			ctx,
			func(ctx context.Context) error {
				// One more ping than needed, as a ping that joins one already on its way proves nothing.
				for i := 0; i < 2+n/pingsPerBatch && ctx.Err() == nil; i++ {
					ping(ctx, sess)
				}
				return nil
			},
		)
	}
	pings.Wait(ctx)
}

// ping pings the other side of sess, but waits no longer than ctx allows.
func ping(ctx context.Context, sess *splat.Session) {
	done := make(chan struct{})
	context.Pool(ctx).Default().Submit( // Waits as long as the session lasts, if the other side does not answer.
		context.WithoutCancel(ctx),
		func() {
			defer close(done)
			sess.Ping()
		},
	)
	chans.Get(ctx, done)
}
