package codec

import (
	"bytes"
	"encoding/gob"
	"testing"

	"github.com/gostdlib/base/values/sizes"
)

// oldGob is the Gob codec before priming: a new Encoder and Decoder per value, so every value carries the descriptions
// of its types.
type oldGob struct{}

func (oldGob) Append(dst []byte, v any) ([]byte, error) {
	buf := bytes.NewBuffer(dst)
	if err := gob.NewEncoder(buf).Encode(v); err != nil {
		return dst, err
	}
	return buf.Bytes(), nil
}

func (oldGob) Unmarshal(b []byte, v any) error {
	return gob.NewDecoder(bytes.NewReader(b)).Decode(v)
}

// BenchmarkGob encodes and decodes one value per op, into a reused buffer, with the Gob codec as it was before priming
// (codec=old) and as it is (codec=primed).
func BenchmarkGob(b *testing.B) {
	values := []struct {
		name string
		v    any
		new  func() any
	}{
		{name: "value=small", v: small{A: 1, B: "hello", C: []int{1, 2, 3}}, new: func() any { return &small{} }},
		{name: "value=struct4KiB", v: blob{Name: "blob", Data: bigBytes(4 * sizes.KiB)}, new: func() any { return &blob{} }},
		{name: "value=bytes4MiB", v: bigBytes(4 * sizes.MiB), new: func() any { return &[]byte{} }},
	}
	codecs := []struct {
		name string
		c    Codec
	}{
		{name: "codec=old", c: oldGob{}},
		{name: "codec=primed", c: Gob{}},
	}
	for _, value := range values {
		for _, c := range codecs {
			b.Run(
				value.name+"/"+c.name,
				func(b *testing.B) {
					buf := make([]byte, 0, 4*sizes.KiB)
					enc, err := c.c.Append(buf, value.v)
					if err != nil {
						b.Fatal(err)
					}
					b.ReportAllocs()
					for b.Loop() {
						enc, err := c.c.Append(buf[:0], value.v)
						if err != nil {
							b.Fatal(err)
						}
						if err := c.c.Unmarshal(enc, value.new()); err != nil {
							b.Fatal(err)
						}
					}
					b.ReportMetric(float64(len(enc)), "encoded-bytes")
				},
			)
		}
	}
}
