// Copyright 2026 Donny Hardyanto. Use of this source code is governed by the
// BSD-style license in the LICENSE file beside it.

package websocket

import (
	"bytes"
	"crypto/rand"
	"testing"
)

// TestMaskKeyFromCryptoRand guards the GO-2026-6278 fix: the client's frame
// mask keys come from crypto/rand, not from the seedable math/rand source
// v1.5.3 used, so another party cannot predict them.
func TestMaskKeyFromCryptoRand(t *testing.T) {
	if maskRand != rand.Reader {
		t.Fatalf("maskRand is %T, want crypto/rand.Reader", maskRand)
	}
	seen := map[[4]byte]bool{}
	prev := newMaskKey()
	seen[prev] = true
	for i := 0; i < 64; i++ {
		k := newMaskKey()
		if k == prev {
			t.Fatalf("draw %d repeated the previous mask key %x", i+1, k)
		}
		seen[k] = true
		prev = k
	}
	if len(seen) < 60 {
		t.Fatalf("65 mask keys gave only %d distinct values", len(seen))
	}
}

// TestClientFrameUsesMaskRand checks the write path takes its mask key from
// maskRand: a client frame carries the key read from it, right after the
// header.
func TestClientFrameUsesMaskRand(t *testing.T) {
	want := []byte{0xde, 0xad, 0xbe, 0xef}
	prev := maskRand
	maskRand = bytes.NewReader(want)
	defer func() { maskRand = prev }()

	var buf bytes.Buffer
	c := newTestConn(nil, &buf, false)
	if err := c.WriteMessage(TextMessage, []byte("hi")); err != nil {
		t.Fatal(err)
	}
	frame := buf.Bytes()
	// Two header bytes (FIN+opcode, MASK bit + length 2), then the key.
	if len(frame) < 6 || frame[1]&maskBit == 0 {
		t.Fatalf("frame %x is not a masked client frame", frame)
	}
	if got := frame[2:6]; !bytes.Equal(got, want) {
		t.Fatalf("mask key %x, want %x", got, want)
	}
}
