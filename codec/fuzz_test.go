package codec

import "testing"

func FuzzGobUnmarshal(f *testing.F) {
	var value small
	encoded, err := (Gob{}).Append(nil, value)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(encoded)

	encoded, err = (Gob{}).Append(nil, []byte{1, 2, 3})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(encoded)
	f.Add([]byte{})
	f.Add([]byte{flagPrimed})
	f.Add([]byte{flagSelf})
	f.Add([]byte{flagRaw, 0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<20 {
			t.Skip()
		}

		var decoded small
		_ = (Gob{}).Unmarshal(data, &decoded)

		var decodedBytes []byte
		_ = (Gob{}).Unmarshal(data, &decodedBytes)

		var decodedPointer *small
		_ = (Gob{}).Unmarshal(data, &decodedPointer)
	})
}
