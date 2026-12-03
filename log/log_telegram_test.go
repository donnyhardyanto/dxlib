package log

import (
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"
)

type closeRecorder struct {
	io.Reader
	closed bool
}

func (c *closeRecorder) Close() error { c.closed = true; return nil }

type telegramFakeTransport struct {
	mu          sync.Mutex
	texts       []string
	bodies      []*closeRecorder
	hadDeadline []bool
}

func (f *telegramFakeTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	raw, _ := io.ReadAll(r.Body)
	values, _ := url.ParseQuery(string(raw))
	_, hasDeadline := r.Context().Deadline()
	body := &closeRecorder{Reader: strings.NewReader(`{"ok":true}`)}
	f.mu.Lock()
	f.texts = append(f.texts, values.Get("text"))
	f.bodies = append(f.bodies, body)
	f.hadDeadline = append(f.hadDeadline, hasDeadline)
	f.mu.Unlock()
	return &http.Response{StatusCode: 200, Body: body, Header: http.Header{}, Request: r}, nil
}

// An alert is cut to 4096 characters on a character boundary, carries a
// deadline, and its response body is closed. Before, it was cut at byte 4096
// (in the middle of a multi-byte character, which Telegram refuses as invalid
// UTF-8), the request had no timeout (a Telegram that never answers held the
// logging goroutine for ever) and the body was never closed, so each alert
// kept a connection (BUG-052).
func TestTelegramAlertIsCutOnACharacterAndClosed(t *testing.T) {
	fake := &telegramFakeTransport{}
	prevTransport, prevOnError := http.DefaultTransport, OnError
	t.Cleanup(func() { http.DefaultTransport, OnError = prevTransport, prevOnError })
	http.DefaultTransport = fake
	OnError = nil

	SetTelegramBot("000:token", []string{"1"})
	l := DXLog{Prefix: "svc"}
	_ = OnError(&l, nil, DXLogLevelError, "", strings.Repeat("é", 5000), "")

	if len(fake.texts) != 1 {
		t.Fatalf("sent %d alerts, want 1", len(fake.texts))
	}
	text := fake.texts[0]
	if !utf8.ValidString(text) {
		t.Errorf("the alert is not valid UTF-8 (cut inside a character)")
	}
	if n := utf8.RuneCountInString(text); n > 4096 {
		t.Errorf("the alert has %d characters, want at most 4096", n)
	}
	if !fake.hadDeadline[0] {
		t.Errorf("the alert request has no deadline: a Telegram that never answers holds the caller")
	}
	if !fake.bodies[0].closed {
		t.Errorf("the response body was not closed")
	}
}
