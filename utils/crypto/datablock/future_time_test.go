package datablock

import (
	"crypto/ed25519"
	"strings"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/utils/crypto/aes"
	"github.com/donnyhardyanto/dxlib/utils/lv"
)

// envelopeAt is PackLVPayload with the time of the data block set to at.
func envelopeAt(t *testing.T, sender peer, key []byte, at time.Time) string {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	payloads, err := lv.CombineLV(mustLV(t, "login"))
	must(err)
	data, err := payloads.MarshalBinary()
	must(err)
	block, err := NewDataBlock(data)
	must(err)
	must(block.Time.SetValue([]byte(at.UTC().Format(time.RFC3339))))
	must(block.PreKey.SetValue("7"))
	blockLV, err := block.AsLV()
	must(err)
	plain, err := blockLV.MarshalBinary()
	must(err)
	sealed, err := aes.EncryptAES(key, plain)
	must(err)
	sealedLV, err := lv.NewLV(sealed)
	must(err)
	signature, err := lv.NewLV(ed25519.Sign(sender.private, sealed))
	must(err)
	envelope, err := lv.CombineLV(sealedLV, signature)
	must(err)
	text, err := envelope.AsHexString()
	must(err)
	return text
}

// BUG-201: UnpackLVPayload checked only that the envelope is not too old, so
// one with a time in the future was accepted until that time plus
// PayloadUnpackTTL.
func TestUnpackRefusesATimeInTheFuture(t *testing.T) {
	sender, key := newPeer(t), randomKey(t)
	for _, c := range []struct {
		name string
		age  time.Duration
		want string
	}{
		{"now", 0, ""},
		{"four minutes old", 4 * time.Minute, ""},
		{"six minutes old", 6 * time.Minute, "TIME_EXPIRED"},
		{"a clock four minutes ahead", -4 * time.Minute, ""},
		{"a clock six minutes ahead", -6 * time.Minute, "TIME_IN_THE_FUTURE"},
		{"a year ahead", -365 * 24 * time.Hour, "TIME_IN_THE_FUTURE"},
		{"seven thousand years ahead", 0, "TIME_IN_THE_FUTURE"},
	} {
		at := time.Now().Add(-c.age)
		if c.name == "seven thousand years ahead" {
			at = time.Date(9000, 1, 1, 0, 0, 0, 0, time.UTC)
		}
		_, err := UnpackLVPayload("7", sender.public, key, envelopeAt(t, sender, key, at))
		if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%s: err = %v, want %q", c.name, err, c.want)
		}
	}
}
