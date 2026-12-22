package wire

import (
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/sizes"

	"github.com/johnsiilver/goproc/codec"
)

// encoded holds the buffers that Encode() encodes into.
var encoded = sync.NewPool(
	context.Background(),
	"wire.encoded",
	func() *[]byte {
		b := make([]byte, 0, 4*sizes.KiB)
		return &b
	},
)

// Buf is a value encoded by a codec, in a pooled buffer. The zero Buf holds no bytes.
type Buf struct {
	p *[]byte
}

// Encode encodes v with c. Call Free() on the result once nothing uses its bytes anymore, such as after the Send() of
// the message that carries them returned.
func Encode(c codec.Codec, v any) (Buf, error) {
	p := encoded.Get(context.Background())
	b, err := c.Append((*p)[:0], v)
	if err != nil {
		Buf{p: p}.Free()
		return Buf{}, err
	}
	*p = b // A codec that needed more room returned a new array, which replaces the old one.
	return Buf{p: p}, nil
}

// Bytes returns the encoded value.
func (b Buf) Bytes() []byte {
	if b.p == nil {
		return nil
	}
	return *b.p
}

// Free returns the buffer to the pool, unless it grew larger than is worth keeping. The bytes must not be used
// afterwards.
func (b Buf) Free() {
	if b.p == nil || cap(*b.p) > keepMax {
		return
	}
	*b.p = (*b.p)[:0]
	encoded.Put(context.Background(), b.p)
}
