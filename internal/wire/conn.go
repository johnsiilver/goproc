package wire

import (
	"encoding/binary"
	"fmt"
	"io"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/goproc/codec"
	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/splat/buffers"
	"github.com/johnsiilver/splat/transport"
)

/*
Frames.

Every message on a stream is one frame:

	header length    4 bytes, little endian
	payload length   8 bytes, little endian
	header           the message without its payload, encoded with codec.Gob
	payload          the codec bytes the message carries, as they are

Only Item, Result, Start, Message, Answer and Reply carry a payload (Payload, or Arg for Start). The payload is the
output of the Runtime's codec, written once: it is not encoded again inside the header. Messages are fixed types without
interfaces, so codec.Gob sends them without the descriptions of their types, and a stream has no encoder or decoder of
its own.

A payload larger than vecMin goes out in one vectored write behind its header, without being copied, and is read into a
pooled buffer, or taken over from the muxer without a copy when it arrived as one frame of its own.
*/

const (
	// prefixLen is the length of the header length and the payload length.
	prefixLen = 4 + 8
	// hdrInline is the largest header that is read without an allocation of its own.
	hdrInline = 256
	// vecMin is the smallest payload that is sent behind its header without copying it next to the header. Smaller ones
	// are copied, as two parts cost the muxer more than the copy.
	vecMin = 16 * sizes.KiB
	// keepMax is the largest buffer that goes back to a pool. Larger ones are left to the garbage collector, so a pool
	// never holds on to the memory of a rare large message.
	keepMax = sizes.MiB
	// outMax is the largest send buffer that goes back to outs.
	outMax = 64 * sizes.KiB
)

// header encodes and decodes headers.
var header codec.Gob

// outs holds the buffers that frames are assembled in. A stream holds one only while it has queued messages, so a new
// stream does not allocate one.
var outs = sync.NewPool(
	context.Background(),
	"wire.out",
	func() *[]byte {
		b := make([]byte, 0, 4*sizes.KiB)
		return &b
	},
)

// Stream is what a Conn sends and receives on: a stream of a session.
type Stream interface {
	io.Reader
	io.Writer
	// Close ends the stream normally. The other side reads EOF once it has read everything sent before.
	Close() error
	// CloseWrite tells the other side that nothing more is sent. It reads EOF once it has read everything sent before.
	CloseWrite() error
	// Reset aborts the stream. Reads and writes fail on both sides, also for what was not received yet.
	Reset() error
	// SetDeadline sets the deadline of reads and writes.
	SetDeadline(t time.Time) error
	// SetReadDeadline sets the deadline of reads.
	SetReadDeadline(t time.Time) error
	// SetWriteDeadline sets the deadline of writes.
	SetWriteDeadline(t time.Time) error
}

// vecWriter is a Stream that writes a header and a payload without copying the payload. See splat.Stream.WriteVec.
type vecWriter interface {
	WriteVec(v transport.Vec) error
}

// ownedReader is a Stream that hands over a frame it received whole without copying it. See splat.Stream.ReadOwned.
type ownedReader interface {
	ReadOwned(n int) (buffers.Buffer, error)
}

// carrier is a message with a payload. bare returns the message without it.
type carrier interface {
	payload() []byte
	bare() any
}

// receiver is a pointer to a message with a payload, which receive sets.
type receiver interface {
	receive(p []byte, r received)
}

// received holds the buffer of a payload that was received. Messages with a payload embed it.
type received struct {
	buf buffers.Buffer
}

// Release returns the buffer of a received payload to its pool. The payload must not be used afterwards, and Release
// must be called at most once for a message, not once per copy of it. Not calling it only costs an allocation later.
// It does nothing for a message that was not received.
func (r received) Release() {
	r.buf.Release(context.Background())
}

func (m Item) payload() []byte { return m.Payload }
func (m Item) bare() any {
	m.Payload = nil
	return m
}
func (m *Item) receive(p []byte, r received) { m.Payload, m.received = p, r }

func (m Result) payload() []byte { return m.Payload }
func (m Result) bare() any {
	m.Payload = nil
	return m
}
func (m *Result) receive(p []byte, r received) { m.Payload, m.received = p, r }

func (m Start) payload() []byte { return m.Arg }
func (m Start) bare() any {
	m.Arg = nil
	return m
}
func (m *Start) receive(p []byte, r received) { m.Arg, m.received = p, r }

func (m Message) payload() []byte { return m.Payload }
func (m Message) bare() any {
	m.Payload = nil
	return m
}
func (m *Message) receive(p []byte, r received) { m.Payload, m.received = p, r }

func (m Answer) payload() []byte { return m.Payload }
func (m Answer) bare() any {
	m.Payload = nil
	return m
}
func (m *Answer) receive(p []byte, r received) { m.Payload, m.received = p, r }

func (m Reply) payload() []byte { return m.Payload }
func (m Reply) bare() any {
	m.Payload = nil
	return m
}
func (m *Reply) receive(p []byte, r received) { m.Payload, m.received = p, r }

// Conn sends and receives messages on a Stream. One goroutine may send while another receives.
type Conn struct {
	// Stream is the underlying stream. Use it for closing and deadlines, never to read or write.
	Stream

	out *[]byte // Frames that are queued. nil while there are none. Only used by the sender.

	prefix [prefixLen]byte // Only used by the receiver.
	hdr    [hdrInline]byte // Same.
}

// NewConn returns a Conn that uses s.
func NewConn(s Stream) *Conn {
	return &Conn{Stream: s}
}

// Queue encodes a message that goes out with the next Send, in the same write to the stream. A payload is copied.
func (c *Conn) Queue[T any](msg T) error {
	p, err := c.frame(msg)
	if err != nil {
		c.drop()
		return err
	}
	*c.out = append(*c.out, p...)
	return nil
}

// Send sends a message, together with those queued before. Once it returns, the payload of msg is not used anymore.
func (c *Conn) Send[T any](msg T) error {
	p, err := c.frame(msg)
	if err != nil {
		c.drop()
		return err
	}
	return c.flush(p)
}

// Flush sends the messages that were queued.
func (c *Conn) Flush() error {
	return c.flush(nil)
}

// frame adds the header of msg to c.out and returns its payload, which goes right after.
func (c *Conn) frame(msg any) (payload []byte, err error) {
	if m, ok := msg.(carrier); ok {
		payload, msg = m.payload(), m.bare()
	}
	if c.out == nil {
		c.out = outs.Get(context.Background())
	}
	at := len(*c.out)
	b := append(*c.out, make([]byte, prefixLen)...)
	b, err = header.Append(b, msg)
	if err != nil {
		*c.out = b[:at]
		return nil, err
	}
	binary.LittleEndian.PutUint32(b[at:], uint32(len(b)-at-prefixLen))
	binary.LittleEndian.PutUint64(b[at+4:], uint64(len(payload)))
	*c.out = b
	return payload, nil
}

// flush writes what is queued, followed by payload.
func (c *Conn) flush(payload []byte) error {
	if c.out == nil {
		return nil
	}
	defer c.drop()

	vw, vec := c.Stream.(vecWriter)
	switch {
	case len(payload) < vecMin:
		*c.out = append(*c.out, payload...)
		_, err := c.Stream.Write(*c.out)
		return err
	case vec:
		head := buffers.Get(context.Background(), sync.NextOwner(), len(*c.out))
		copy(head.Bytes(), *c.out)
		// WriteVec fires done exactly once, whatever happens, and payload must not be touched before.
		done := make(chan struct{})
		err := vw.WriteVec(transport.NewBorrowedVec(head, payload, func() { close(done) }, 0))
		<-done
		return err
	}
	if _, err := c.Stream.Write(*c.out); err != nil {
		return err
	}
	_, err := c.Stream.Write(payload)
	return err
}

// drop forgets what was queued.
func (c *Conn) drop() {
	if c.out == nil {
		return
	}
	if cap(*c.out) <= outMax {
		*c.out = (*c.out)[:0]
		outs.Put(context.Background(), c.out)
	}
	c.out = nil
}

// Recv receives a message, which must be of the type the other side sent. If it has a payload, call its Release method
// once the payload is not needed anymore.
func (c *Conn) Recv[T any]() (T, error) {
	var msg T
	if _, err := io.ReadFull(c.Stream, c.prefix[:]); err != nil {
		return msg, err
	}
	hl := int(binary.LittleEndian.Uint32(c.prefix[:4]))
	pl := binary.LittleEndian.Uint64(c.prefix[4:])

	hdr := c.hdr[:0]
	if hl > len(c.hdr) {
		hdr = make([]byte, hl)
	}
	hdr = hdr[:hl]
	if _, err := io.ReadFull(c.Stream, hdr); err != nil {
		return msg, unexpected(err)
	}
	if err := header.Unmarshal(hdr, &msg); err != nil {
		return msg, fmt.Errorf("could not decode a %T: %w", msg, err)
	}
	if pl == 0 {
		return msg, nil
	}

	r, ok := any(&msg).(receiver)
	if !ok {
		return msg, fmt.Errorf("a %T came with a payload, which it cannot have", msg)
	}
	p, held, err := c.payload(int(pl))
	if err != nil {
		return msg, unexpected(err)
	}
	r.receive(p, held)
	return msg, nil
}

// payload reads a payload of n bytes.
func (c *Conn) payload(n int) ([]byte, received, error) {
	if or, ok := c.Stream.(ownedReader); ok {
		buf, err := or.ReadOwned(n)
		if err != nil {
			return nil, received{}, err
		}
		if !buf.IsZero() {
			return buf.Bytes(), received{buf: buf}, nil
		}
	}
	if n > keepMax {
		p := make([]byte, n)
		_, err := io.ReadFull(c.Stream, p)
		return p, received{}, err
	}
	buf := buffers.Get(context.Background(), sync.NextOwner(), n)
	if _, err := io.ReadFull(c.Stream, buf.Bytes()); err != nil {
		buf.Release(context.Background())
		return nil, received{}, err
	}
	return buf.Bytes(), received{buf: buf}, nil
}

// unexpected turns io.EOF in the middle of a frame into io.ErrUnexpectedEOF.
func unexpected(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}
