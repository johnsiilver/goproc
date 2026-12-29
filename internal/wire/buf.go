package wire

import (
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/goproc/codec"
)

// encoded holds the buffers that Encode() encodes into.
var encoded = sync.NewOwnedPool(
	context.Background(),
	"wire.encoded",
	func() encodingBuffer {
		return encodingBuffer{bytes: make([]byte, 0, 4*sizes.KiB)}
	},
)

type encodingBuffer struct{ bytes []byte }

func (b *encodingBuffer) Reset() {
	if cap(b.bytes) > keepMax {
		b.bytes = nil
	}
	b.bytes = b.bytes[:0]
}

// Buf is a value encoded by a codec, in a pooled buffer. The zero Buf holds no bytes.
type Buf struct {
	p     *sync.Owned[encodingBuffer]
	owner sync.OwnerID
}

// Encode encodes v with c and checks the wire payload limit. Free the buffer when it is no longer needed.
func Encode(c codec.Codec, v any) (Buf, error) {
	owner := sync.NextOwner()
	buf := Buf{p: encoded.Get(context.Background(), owner), owner: owner}
	p := buf.p.Ptr(owner)
	b, err := codec.Append(c, p.bytes[:0], v)
	if err == nil {
		p.bytes = b
		err = checkPayload(len(b))
	}
	if err != nil {
		buf.Free()
		return Buf{}, err
	}
	return buf, nil
}

// Bytes returns the encoded value.
func (b Buf) Bytes() []byte {
	if b.p == nil {
		return nil
	}
	return b.p.Ptr(b.owner).bytes
}

// Free returns the buffer to the pool, unless it grew larger than is worth keeping. The bytes must not be used
// afterwards.
func (b Buf) Free() {
	if b.p == nil {
		return
	}
	encoded.Put(context.Background(), b.owner, b.p)
}

// take moves a buffer to a transport completion callback, invalidating any earlier copies of the handle.
func (b *Buf) take() Buf {
	owner := sync.NextOwner()
	out := Buf{p: b.p.Transfer(b.owner, owner), owner: owner}
	*b = Buf{}
	return out
}
