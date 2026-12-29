package sock

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
	"github.com/johnsiilver/goproc/transport"
	splat "github.com/johnsiilver/splat"
	"github.com/johnsiilver/splat/buffers"
	splattransport "github.com/johnsiilver/splat/transport"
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
	// receiver here always reads a whole message, bounded by the wire payload limit, so the window only decides how
	// often a large message waits for a window update. The muxer allows no more.
	window = 16 * sizes.MiB
	// sockBuffer is the kernel's send and receive buffer of a session's connection. macOS gives a Unix socket 8 KiB
	// (net.local.stream.sendspace and recvspace), so a 4 MiB message took over 500 writes and as many reads, each
	// waiting for the other process to make room. With 256 KiB, a 4 MiB exchange on one stream took 1.3 ms instead of
	// 4.6 ms. Linux already gives about 208 KiB. The kernel only uses the memory while bytes are in flight.
	sockBuffer   = 256 * sizes.KiB
	maxAdmission = 32 * sizes.KiB
)

// Private sessions connect the parent with its workers when it has jail policies. The worker may be jailed and is not
// trusted, so the parent's end bounds what a worker can make it hold. The muxer gives every stream a receive window
// from the start, which the peer can fill without the receiver reading, so that bound is how many streams the worker
// may have open times the window.
const (
	// privateBacklog covers a whole worker-sized burst even when the opener closes streams before they are accepted.
	// The mux can return opening credit for those streams while they still occupy the receiver's backlog.
	privateBacklog = privateStreams
	// privateWindow is the receive window of a stream, the smallest that the muxer allows.
	privateWindow = 256 * sizes.KiB
	// privateFrame is under half the window: a receiver returns credit only once half its window is used, and a sender
	// waits for credit for a whole frame.
	privateFrame = 120 * sizes.KiB
	// privateStreams is how many streams opened by a worker can be open at the parent's end of its private session at
	// once, those not accepted yet included, and how many handlers of such streams can run there at once. A handler can
	// outlast its stream, as the worker can reset a stream while its handler still waits. The parent resets a stream
	// beyond either limit, so what a worker can make the parent buffer on streams that it opened is at most
	// privateStreams * privateWindow, 1 GiB, though pooled buffers can take up to about twice the data they hold.
	// Streams that the parent opens, such as relays to the worker and calls into it, are not counted, though their
	// receive windows hold what the worker sends back. A relay counts towards the limit of the worker that asked for
	// it, so one that relays to itself can make the parent hold up to twice as much, and calls by the parent are as
	// many as the parent makes.
	//
	// A call, invocation or actor operation of a worker holds a few streams, so this is far more than a worker uses.
	// Streams beyond it fail rather than wait: an open stream can wait for one that is not open yet, as a lease does
	// for its route, so waiting could deadlock.
	privateStreams = 4096
	// PolicyStreams is how many handlers of streams that its workers opened the workers of one jail policy together can
	// have running at the parent's end, see Budget. A jailed worker can have up to about 1024 workers started in its
	// policy, which would otherwise multiply what the parent can be made to hold by as much. It bounds what they make the
	// parent buffer on streams that they opened to PolicyStreams * privateWindow, 4 GiB, though pooled buffers can take
	// up to about twice the data they hold.
	PolicyStreams = 4 * privateStreams
)

// Budget bounds the handlers that several sessions run at once, those of the workers of one jail policy.
type Budget struct {
	running chan struct{}
}

// NewBudget returns a Budget of n handlers.
func NewBudget(n int) *Budget {
	return &Budget{running: make(chan struct{}, n)}
}

// end is which end of a session this process is, which decides its limits.
type end uint8

const (
	// direct is either end of a session on a same-user socket. Both sides trust each other.
	direct end = iota
	// privateParent is the parent's end of a private session. It limits the streams that the worker opens, and their
	// handlers.
	privateParent
	// privateWorker is a worker's end of a private session. The parent is trusted, so its streams are not limited.
	privateWorker
)

// muxConfig returns the settings of a session at end e.
func muxConfig(e end) *splat.Config {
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
	if e != direct {
		// Both ends must agree on these. Each opens as many streams without waiting as its own backlog, and the other
		// resets those beyond its backlog.
		c.AcceptBacklog = privateBacklog
		c.MaxMessageSize = privateFrame
		c.MaxReceiveFrameSize = privateFrame
		c.InitialStreamWindowSize = privateWindow
		c.MaxStreamWindowSize = privateWindow
	}
	if e == privateParent {
		c.MaxIncomingStreams = privateStreams
	}
	return c
}

// Ended reports if err means that the session ended or that the stream was reset: the other process is gone, or it
// gave up on the stream. This is the one place that recognises the errors of the muxers.
func Ended(err error) bool {
	return errors.Is(err, transport.ErrEnded) || errors.Is(err, splat.ErrStreamReset) || errors.Is(err, splat.ErrSessionShutdown) ||
		errors.Is(err, splat.ErrRemoteGoAway)
}

// MuxOf returns the Mux whose type is t, which is the zero Type for the default one.
func MuxOf(t target.Type) (transport.Mux, error) {
	if t == (target.Type{}) {
		return splatMux{}, nil
	}
	m, err := target.Zero[transport.Mux](t)
	if err != nil {
		return nil, fmt.Errorf("could not make the transport %s: %w", t, err)
	}
	return m, nil
}

// splatMux is the default Mux. It is configured for goproc's processes, see muxConfig().
type splatMux struct{}

// Session implements transport.Mux. Only newSession() uses it, with the end it knows.
func (splatMux) Session(ctx context.Context, c net.Conn, config transport.Config) (transport.Session, error) {
	e := direct
	switch {
	case config.Private && config.Untrusted:
		e = privateParent
	case config.Private:
		e = privateWorker
	}
	start := splat.Server
	if config.Client {
		start = splat.Client
	}
	mux, err := start(ctx, c, muxConfig(e), nil)
	if err != nil {
		c.Close()
		return nil, err
	}
	return splatSession{mux}, nil
}

// splatSession is a transport.Session of splatMux. Its streams are *splat.Stream.
type splatSession struct {
	*splat.Session
}

func (s splatSession) Open(ctx context.Context) (transport.Stream, error) {
	st, err := s.OpenStream(ctx)
	if err != nil {
		if s.IsClosed() && !Ended(err) {
			// The error is how the connection ended, such as io.EOF.
			err = fmt.Errorf("%w: %w", splat.ErrSessionShutdown, err)
		}
		return nil, err
	}
	return st, nil
}

func (s splatSession) Accept() (transport.Stream, error) {
	st, err := s.AcceptStream()
	if err != nil {
		return nil, err
	}
	return st, nil
}

func (s splatSession) Done() <-chan struct{} {
	return s.CloseChan()
}

// Sync implements transport.Syncer with a ping, which the send loop of the muxer writes after what is queued.
func (s splatSession) Sync(ctx context.Context) error {
	ping(ctx, s.Session)
	return ctx.Err()
}

func readAdmission(r io.Reader, msg any) error {
	var prefix [4]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return err
	}
	n := binary.LittleEndian.Uint32(prefix[:])
	if n == 0 || n > maxAdmission {
		return fmt.Errorf("invalid admission message length %d", n)
	}
	b := make([]byte, int(n))
	if _, err := io.ReadFull(r, b); err != nil {
		return err
	}
	return json.Unmarshal(b, msg)
}

func writeAdmission(w io.Writer, msg any) error {
	body, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	if len(body) > maxAdmission {
		return fmt.Errorf("admission message exceeds %d bytes", maxAdmission)
	}
	b := binary.LittleEndian.AppendUint32(make([]byte, 0, 4+len(body)), uint32(len(body)))
	_, err = w.Write(append(b, body...))
	return err
}

// Conn is a connection that was accepted and is not a session yet. Read its Preface, then Admit() or Refuse() it.
type Conn struct {
	c   net.Conn
	end end
}

// Connected wraps an already authenticated connection for admission.
func Connected(c net.Conn) *Conn {
	return &Conn{c: c}
}

// Preface receives the Preface. It must arrive before deadline, which also applies to Admit() and Refuse().
func (c *Conn) Preface(deadline time.Time) (wire.Preface, error) {
	if err := c.c.SetDeadline(deadline); err != nil {
		return wire.Preface{}, err
	}
	var p wire.Preface
	err := readAdmission(c.c, &p)
	return p, err
}

// Refuse tells the other side why it is refused, and closes the connection.
func (c *Conn) Refuse(err error) {
	writeAdmission(c.c, wire.Admission{Ack: wire.NewAck(err)}) // Nothing to do if the other side is gone.
	c.c.Close()
}

// Admit accepts the other side with w and starts the session with mux, or with the default one if mux is nil. ctx
// supplies the logger of the session.
func (c *Conn) Admit(ctx context.Context, w wire.Welcome, mux transport.Mux) (*Session, error) {
	if err := writeAdmission(c.c, wire.Admission{Welcome: w}); err != nil {
		c.c.Close()
		return nil, err
	}
	if err := c.c.SetDeadline(time.Time{}); err != nil {
		c.c.Close()
		return nil, err
	}
	return newMuxSession(ctx, c.c, mux, false, c.end)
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
	err := writeAdmission(c, pre)
	if err == nil {
		err = readAdmission(c, &a)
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
// is returned as the error the other side gave. The session uses mux, or if that is nil the transport of the Welcome
// that the other side answers with. ctx limits how long this takes and supplies the logger of the session. See Dial()
// for which errors are retried.
func DialSession(ctx context.Context, path string, pre wire.Preface, mux transport.Mux) (*Session, wire.Welcome, error) {
	c, err := Dial(ctx, path)
	if err != nil {
		return nil, wire.Welcome{}, err
	}
	return clientSession(ctx, c, pre, mux, direct)
}

// ClientSession sends a Preface and establishes a session on c, taking ownership of c, with the transport of the
// Welcome that the other side answers with. It is the worker's end of a private session.
func ClientSession(ctx context.Context, c net.Conn, pre wire.Preface) (*Session, wire.Welcome, error) {
	return clientSession(ctx, c, pre, nil, privateWorker)
}

func clientSession(ctx context.Context, c net.Conn, pre wire.Preface, mux transport.Mux, e end) (*Session, wire.Welcome, error) {
	a, err := Handshake(ctx, c, pre)
	if err != nil {
		c.Close()
		return nil, wire.Welcome{}, fmt.Errorf("no answer to the preface: %w", err)
	}
	if err := a.Ack.Error(ctx); err != nil {
		c.Close()
		return nil, wire.Welcome{}, err
	}
	if mux == nil {
		if mux, err = MuxOf(a.Welcome.Transport); err != nil {
			c.Close()
			return nil, wire.Welcome{}, err
		}
	}
	s, err := newMuxSession(ctx, c, mux, true, e)
	if err != nil {
		return nil, wire.Welcome{}, err
	}
	return s, a.Welcome, nil
}

// Session is a connection to another process that carries any number of streams. Both sides can open streams. It is
// safe for concurrent use.
type Session struct {
	mux transport.Session
	// handlers is how many handlers of streams that the other side opened Serve runs at once. 0 is no limit.
	handlers int
}

// newSession starts a session with the default transport, see newMuxSession().
func newSession(ctx context.Context, c net.Conn, client bool, e end) (*Session, error) {
	return newMuxSession(ctx, c, splatMux{}, client, e)
}

// newMuxSession starts a session on c with mux, or the default transport if mux is nil. It closes c if that fails.
// Exactly one side of c must be the client. e is the end of the session that this process is.
func newMuxSession(ctx context.Context, c net.Conn, mux transport.Mux, client bool, e end) (*Session, error) {
	if u, ok := c.(*net.UnixConn); ok {
		// Errors are ignored: a smaller buffer only makes large messages slower, and the kernel caps what it grants.
		u.SetReadBuffer(sockBuffer)
		u.SetWriteBuffer(sockBuffer)
	}
	if mux == nil {
		mux = splatMux{}
	}
	config := transport.Config{Client: client, Private: e != direct, Untrusted: e == privateParent}
	if e == privateParent {
		config.MaxIncomingStreams = privateStreams
	}
	ms, err := mux.Session(ctx, c, config)
	if err != nil {
		c.Close() // A Mux owns c, but closing twice does no harm.
		return nil, err
	}
	s := &Session{mux: ms}
	if e == privateParent {
		s.handlers = privateStreams
	}
	return s, nil
}

// conn makes a Conn of a stream of s.
func (s *Session) conn(st transport.Stream) *wire.Conn {
	if ss, ok := st.(*splat.Stream); ok {
		return wire.NewConn(Stream{Stream: ss, owner: s}) // Keeps the fast paths of the muxer, see wire.Conn.
	}
	return wire.NewConn(muxStream{Stream: st, owner: s})
}

// Open opens a stream. If the session ended, the error satisfies Ended().
func (s *Session) Open(ctx context.Context) (*wire.Conn, error) {
	st, err := s.mux.Open(ctx)
	if err != nil {
		if s.Closed() && !Ended(err) {
			err = fmt.Errorf("%w: %w", transport.ErrEnded, err)
		}
		return nil, err
	}
	return s.conn(st), nil
}

// Accept returns the next stream that the other side opened. An error means that the session ended.
func (s *Session) Accept() (*wire.Conn, error) {
	st, err := s.mux.Accept()
	if err != nil {
		return nil, err
	}
	return s.conn(st), nil
}

// Serve calls handle with every stream that the other side opens, each in a goroutine of its own, until the session
// ends. handle owns the stream. At the parent's end of a private session, a stream counts towards the worker's limit
// until it is closed or reset, and its handler until it returns, which can be later. A stream that would exceed the
// limit of handlers is reset at once, without waiting for one to return.
func (s *Session) Serve(ctx context.Context, handle func(*wire.Conn)) {
	s.ServeWithin(ctx, nil, handle)
}

// ServeWithin is Serve, where the handlers also count towards budget, unless it is nil, which this and other sessions
// share. A stream that would exceed it is reset at once too.
func (s *Session) ServeWithin(ctx context.Context, budget *Budget, handle func(*wire.Conn)) {
	pool := context.Pool(ctx).Default() // Handlers can wait for a long time.
	var running, shared chan struct{}
	if s.handlers > 0 {
		running = make(chan struct{}, s.handlers)
	}
	if budget != nil {
		shared = budget.running
	}
	done := func() {
		if running != nil {
			<-running
		}
		if shared != nil {
			<-shared
		}
	}
	for {
		c, err := s.Accept()
		if err != nil {
			return
		}
		if running != nil && !chans.TryPut(running, struct{}{}) {
			c.Reset()
			continue
		}
		if shared != nil && !chans.TryPut(shared, struct{}{}) {
			if running != nil {
				<-running
			}
			c.Reset()
			continue
		}
		if !pool.Submit(context.WithoutCancel(ctx), func() { defer done(); handle(c) }) {
			c.Reset()
			done()
		}
	}
}

// Done returns a channel that is closed when the session has ended.
func (s *Session) Done() <-chan struct{} {
	return s.mux.Done()
}

// Closed reports if the session has ended.
func (s *Session) Closed() bool {
	_, _, closed := chans.TryGet(s.mux.Done())
	return closed
}

// Close ends the session and all of its streams.
func (s *Session) Close() error {
	return s.mux.Close()
}

// sync waits until the other side received what was handed to the connection, if the transport can tell.
func (s *Session) sync(ctx context.Context) {
	if syncer, ok := s.mux.(transport.Syncer); ok {
		syncer.Sync(ctx)
	}
}

// Stream is a stream of a Session with the default transport. It implements wire.Stream.
type Stream struct {
	*splat.Stream
	owner *Session // nil if not made by a Session.
}

// flush writes an empty frame, which comes after everything written before, and waits until the muxer is done with it:
// it was written to the connection, or it never will be.
func (s Stream) flush(ctx context.Context) error {
	done := make(chan struct{})
	if err := s.Stream.WriteVec(splattransport.NewBorrowedVec(buffers.Buffer{}, nil, func() { close(done) }, 0)); err != nil {
		return err
	}
	if _, r := chans.Get(ctx, done); !r.Closed() {
		return ctx.Err()
	}
	return nil
}

// sync waits until the other side received what was flushed.
func (s Stream) sync(ctx context.Context) {
	if s.owner != nil {
		s.owner.sync(ctx)
		return
	}
	ping(ctx, s.Session())
}

// session identifies the session of the stream, for Finish().
func (s Stream) session() any {
	if s.owner != nil {
		return s.owner
	}
	return s.Session()
}

// muxStream is a stream of a Session with another transport. It implements wire.Stream.
type muxStream struct {
	transport.Stream
	owner *Session
}

func (s muxStream) flush(ctx context.Context) error {
	if f, ok := s.Stream.(transport.Flusher); ok {
		return f.Flush(ctx)
	}
	return nil
}

func (s muxStream) sync(ctx context.Context) { s.owner.sync(ctx) }
func (s muxStream) session() any             { return s.owner }

// finisher is a stream that Finish() can flush.
type finisher interface {
	flush(ctx context.Context) error
	sync(ctx context.Context)
	session() any
	CloseWrite() error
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
	streams := map[any]int{}
	syncers := map[any]finisher{}
	for _, conn := range conns {
		st, ok := conn.Stream.(finisher)
		if !ok {
			continue
		}
		streams[st.session()]++
		syncers[st.session()] = st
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
		st := syncers[sess]
		pings.Go(
			ctx,
			func(ctx context.Context) error {
				// One more ping than needed, as a ping that joins one already on its way proves nothing.
				for i := 0; i < 2+n/pingsPerBatch && ctx.Err() == nil; i++ {
					st.sync(ctx)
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
