package lv

import (
	"bytes"
	"errors"
	"io"
	"runtime"
	"testing"
)

// allocatedDuring reports how many bytes f allocated on the heap.
func allocatedDuring(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// A length field larger than the data that follows it is refused before
// anything is allocated for it: four bytes from a peer must not make the
// reader allocate 4 GiB.
func TestUnmarshalRefusesLengthPastTheData(t *testing.T) {
	inputs := map[string][]byte{
		"max length, no value":   {0xff, 0xff, 0xff, 0xff},
		"max length, some value": {0xff, 0xff, 0xff, 0xff, 1, 2, 3},
		"one byte short":         {0, 0, 0, 4, 1, 2, 3},
	}
	for name, in := range inputs {
		t.Run(name+"/big-endian", func(t *testing.T) {
			var err error
			n := allocatedDuring(func() { _, err = NewLVFromBinary(in) })
			if err == nil {
				t.Fatal("accepted")
			}
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Errorf("err = %v, want it to wrap io.ErrUnexpectedEOF", err)
			}
			if n > 1<<20 {
				t.Errorf("allocated %d bytes for a %d-byte input", n, len(in))
			}
		})
		le := append([]byte(nil), in...)
		le[0], le[1], le[2], le[3] = le[3], le[2], le[1], le[0]
		t.Run(name+"/little-endian", func(t *testing.T) {
			var err error
			n := allocatedDuring(func() { _, err = NewLVLEFromBinary(le) })
			if err == nil {
				t.Fatal("accepted")
			}
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Errorf("err = %v, want it to wrap io.ErrUnexpectedEOF", err)
			}
			if n > 1<<20 {
				t.Errorf("allocated %d bytes for a %d-byte input", n, len(le))
			}
		})
	}
}

// The same check holds inside Expand, where the length comes from a nested
// element.
func TestExpandRefusesNestedLengthPastTheData(t *testing.T) {
	outer := &LV{Value: []byte{0x7f, 0xff, 0xff, 0xff, 9}}
	outer.Length = uint32(len(outer.Value))
	var err error
	n := allocatedDuring(func() { _, err = outer.Expand() })
	if err == nil {
		t.Fatal("accepted")
	}
	if n > 1<<20 {
		t.Errorf("allocated %d bytes", n)
	}
}

func TestRoundTrip(t *testing.T) {
	for _, value := range [][]byte{{}, {1}, bytes.Repeat([]byte{7}, 1000)} {
		a, err := NewLV(value)
		if err != nil {
			t.Fatal(err)
		}
		b, err := NewLV([]byte("second"))
		if err != nil {
			t.Fatal(err)
		}
		combined, err := CombineLV(a, b)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := combined.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		back, err := NewLVFromBinary(raw)
		if err != nil {
			t.Fatal(err)
		}
		parts, err := back.Expand()
		if err != nil {
			t.Fatal(err)
		}
		if len(parts) != 2 || !bytes.Equal(parts[0].Value, value) || string(parts[1].Value) != "second" {
			t.Errorf("round trip of %d bytes changed the data", len(value))
		}

		le, err := NewLVLE(value)
		if err != nil {
			t.Fatal(err)
		}
		combinedLE, err := CombineLVLE(le)
		if err != nil {
			t.Fatal(err)
		}
		rawLE, err := combinedLE.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		backLE, err := NewLVLEFromBinary(rawLE)
		if err != nil {
			t.Fatal(err)
		}
		partsLE, err := backLE.Expand()
		if err != nil {
			t.Fatal(err)
		}
		if len(partsLE) != 1 || !bytes.Equal(partsLE[0].Value, value) {
			t.Errorf("little-endian round trip of %d bytes changed the data", len(value))
		}
	}
}
