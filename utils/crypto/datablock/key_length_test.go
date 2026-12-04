package datablock

import (
	"crypto/ed25519"
	"testing"

	"github.com/donnyhardyanto/dxlib/utils/lv"
)

// PackLVPayload and UnpackLVPayload passed the Ed25519 key to ed25519.Sign and
// ed25519.Verify without checking its length, and both panic on a key of the
// wrong length: a truncated key from a configuration or a peer's key store
// took the caller down instead of failing the call (BUG-081).
func TestPackAndUnpackRefuseAnEd25519KeyOfTheWrongLength(t *testing.T) {
	_, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	key := make([]byte, 32)
	payload, _ := lv.NewLV([]byte("hello"))

	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("PackLVPayload panicked on a short private key: %v", r)
			}
		}()
		if _, err := PackLVPayload("1", private[:10], key, payload); err == nil {
			t.Error("PackLVPayload accepted a 10-byte private key")
		}
	}()

	packed, err := PackLVPayload("1", private, key, payload)
	if err != nil {
		t.Fatalf("PackLVPayload: %v", err)
	}
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("UnpackLVPayload panicked on a short public key: %v", r)
			}
		}()
		if _, err := UnpackLVPayload("1", []byte{1, 2, 3}, key, packed); err == nil {
			t.Error("UnpackLVPayload accepted a 3-byte public key")
		}
	}()
}
