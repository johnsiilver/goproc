package wire_test

import (
	"testing"

	"github.com/johnsiilver/goproc/codec"
	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
)

// BenchmarkHeader encodes and decodes the header of the messages of a round trip, which is what a hand-written binary
// encoding would replace. A Go call is an Item and a Result, a Send a Message and an Ack.
func BenchmarkHeader(b *testing.B) {
	msgs := []struct {
		name string
		msg  any
		new  func() any
	}{
		{name: "msg=Item", msg: wire.Item{}, new: func() any { return &wire.Item{} }},
		{name: "msg=Result", msg: wire.Result{Final: true}, new: func() any { return &wire.Result{} }},
		{name: "msg=ResultFailed", msg: wire.Result{Failed: true, Err: errors.ToRemote(errors.New("failed"))}, new: func() any { return &wire.Result{} }},
		{name: "msg=Message", msg: wire.Message{ID: 12, Msg: target.Type{Name: "github.com/johnsiilver/goproc.command", Data: 123456}, ReplyID: 1 << 60}, new: func() any { return &wire.Message{} }},
		{name: "msg=Ack", msg: wire.Ack{}, new: func() any { return &wire.Ack{} }},
	}
	var c codec.Gob
	for _, m := range msgs {
		b.Run(
			m.name,
			func(b *testing.B) {
				buf := make([]byte, 0, 256)
				b.ReportAllocs()
				for b.Loop() {
					enc, err := c.Append(buf[:0], m.msg)
					if err != nil {
						b.Fatal(err)
					}
					if err := c.Unmarshal(enc, m.new()); err != nil {
						b.Fatal(err)
					}
				}
			},
		)
	}
}
