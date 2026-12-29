package wire

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"
	"time"

	"github.com/johnsiilver/goproc/errors"
)

type fuzzStream struct {
	*bytes.Reader
}

func (fuzzStream) Write(p []byte) (int, error)      { return len(p), nil }
func (fuzzStream) Close() error                     { return nil }
func (fuzzStream) CloseWrite() error                { return nil }
func (fuzzStream) Reset() error                     { return nil }
func (fuzzStream) SetDeadline(time.Time) error      { return nil }
func (fuzzStream) SetReadDeadline(time.Time) error  { return nil }
func (fuzzStream) SetWriteDeadline(time.Time) error { return nil }

var _ io.ReadWriter = fuzzStream{}
var _ Stream = fuzzStream{}

func fuzzFrame(msg any) []byte {
	hdr, err := header.Append(nil, msg)
	if err != nil {
		panic(err)
	}
	frame := make([]byte, prefixLen, prefixLen+len(hdr))
	binary.LittleEndian.PutUint32(frame[:4], uint32(len(hdr)))
	return append(frame, hdr...)
}

func fuzzPayloadFrame(msg Item) []byte {
	hdr, err := header.Append(nil, msg.bare())
	if err != nil {
		panic(err)
	}
	frame := make([]byte, prefixLen, prefixLen+len(hdr)+len(msg.Payload))
	binary.LittleEndian.PutUint32(frame[:4], uint32(len(hdr)))
	binary.LittleEndian.PutUint64(frame[4:prefixLen], uint64(len(msg.Payload)))
	frame = append(frame, hdr...)
	return append(frame, msg.Payload...)
}

func FuzzConnRecv(f *testing.F) {
	f.Add(fuzzFrame(Preface{Role: RoleNode}))
	f.Add(fuzzFrame(Ack{Failed: true, Err: errors.Remote{
		Msg:      "fuzz",
		Category: errors.Ident{Pkg: "example", Name: "Category", Value: "category"},
		Type:     errors.Ident{Pkg: "example", Name: "Type", Value: "type"},
	}}))
	f.Add(fuzzFrame(Grant{Failed: true, Err: errors.Remote{Msg: "fuzz"}}))
	f.Add(fuzzPayloadFrame(Item{Payload: []byte{1, 2, 3}}))
	f.Add([]byte{})
	f.Add(make([]byte, prefixLen))

	tooLarge := make([]byte, prefixLen)
	binary.LittleEndian.PutUint32(tooLarge[:4], maxHeader+1)
	f.Add(tooLarge)
	tooLarge = make([]byte, prefixLen)
	binary.LittleEndian.PutUint64(tooLarge[4:], maxPayload+1)
	f.Add(tooLarge)

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<20 {
			t.Skip()
		}
		if len(data) >= prefixLen {
			hl := binary.LittleEndian.Uint32(data[:4])
			pl := binary.LittleEndian.Uint64(data[4:prefixLen])
			if hl <= maxHeader && pl <= maxPayload &&
				uint64(len(data)) < uint64(prefixLen)+uint64(hl)+pl {
				t.Skip()
			}
		}

		conn := NewConn(fuzzStream{Reader: bytes.NewReader(data)})
		_, _ = conn.Recv[Preface]()

		conn = NewConn(fuzzStream{Reader: bytes.NewReader(data)})
		_, _ = conn.Recv[Ack]()

		conn = NewConn(fuzzStream{Reader: bytes.NewReader(data)})
		_, _ = conn.Recv[Grant]()

		conn = NewConn(fuzzStream{Reader: bytes.NewReader(data)})
		if msg, err := conn.Recv[Item](); err == nil {
			msg.Release()
		}
	})
}
