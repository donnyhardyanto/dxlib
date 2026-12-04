package tls

import (
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/donnyhardyanto/dxlib/utils/tls/tlstest"
)

// Two handshakes that each see a different deny-file reload must not leave
// the older list in force. The first handshake is held just before it stores
// the config it built (at its TLS_DENY_FILE_APPLIED log line); the file is
// pushed again and a second handshake reloads it; then the first is let go.
// Whatever order they finish in, the config served afterwards and the
// certificate denies in force have to be the newest file's.
func TestGetConfigForClientKeepsTheNewestDenyFile(t *testing.T) {
	p := newPKI(t)
	denyFile := tlstest.WriteFile(t, p.dir, "deny.json", []byte("{}"))
	s := mustBuildServer(t, p.serverBlock(utils.JSON{"deny-file": denyFile}))

	paused := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	prev := log.OnError
	log.OnError = func(_ *log.DXLog, _ error, _ log.DXLogLevel, _ string, text string, _ string) error {
		if strings.HasPrefix(text, "TLS_DENY_FILE_APPLIED") {
			first := false
			once.Do(func() { first = true })
			if first {
				close(paused)
				<-release
			}
		}
		return nil
	}
	t.Cleanup(func() { log.OnError = prev })

	write := func(content string) {
		if err := os.WriteFile(denyFile, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	write(`{"deny-cipher-suites": ["AES-256"]}`)
	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		_, _ = s.getConfigForClient(nil)
	}()
	select {
	case <-paused:
	case <-time.After(5 * time.Second):
		t.Fatal("the first handshake never applied the AES-256 deny")
	}

	write(`{"deny-cipher-suites": ["CHACHA20"]}`)
	secondDone := make(chan struct{})
	go func() {
		defer close(secondDone)
		_, _ = s.getConfigForClient(nil)
	}()
	// The second handshake either finishes now or waits for the first; give
	// it the chance to finish before the first is let go.
	select {
	case <-secondDone:
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	for _, done := range []chan struct{}{firstDone, secondDone} {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("a handshake did not return")
		}
	}

	if got := s.DenyFile.List().SuiteTokens; len(got) != 1 || got[0] != "CHACHA20" {
		t.Fatalf("deny-file reloader holds %v, want the CHACHA20 push", got)
	}
	if got := s.DenyList().SuiteTokens; len(got) != 1 || got[0] != "CHACHA20" {
		t.Errorf("certificate denies in force come from %v, want the newest file (CHACHA20)", got)
	}
	// No further change on disk: the next handshake serves what is cached.
	cfg, _ := s.getConfigForClient(nil)
	if cfg == nil {
		t.Fatal("no reloaded config is cached")
	}
	want, err := s.Settings.Policy.effective(s.DenyFile.List())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(suiteList(cfg.CipherSuites), ",") != strings.Join(suiteList(want.suites), ",") {
		t.Errorf("served suites %v, want %v (the newest deny-file's)", suiteList(cfg.CipherSuites), suiteList(want.suites))
	}
}
