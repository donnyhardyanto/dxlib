package api

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"
)

// StopAll stops the servers StartAll started and returns. It only called
// ErrorGroupContext.Done(), which returns a channel and cancels nothing, then
// waited for a group that nothing told to stop; and a shutdown that came before
// the serving goroutine had set RuntimeIsActive (read and written without a
// lock) skipped Shutdown and left the server up (BUG-049).
func TestStopAllStopsTheServersItStarted(t *testing.T) {
	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		am := &DXAPIManager{Context: ctx, Cancel: cancel, APIs: map[string]*DXAPI{}}
		a, _ := am.NewAPI("stop-test")
		a.Address = "127.0.0.1:0"

		group, groupContext := errgroup.WithContext(context.Background())
		if err := am.StartAll(group, groupContext); err != nil {
			t.Fatalf("StartAll: %v", err)
		}
		stopped := make(chan error, 1)
		go func() { stopped <- am.StopAll() }()
		select {
		case err := <-stopped:
			if err != nil {
				t.Fatalf("StopAll: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("StopAll still waits 3s later: the servers were not told to stop")
		}
		cancel()
	}
}

// A bare IPv6 address (no port, as X-Real-IP or X-Forwarded-For carry it)
// came back as "": SplitHostPort refused it and its empty result was kept.
func TestGetIPAddressKeepsABareIPv6Address(t *testing.T) {
	cases := map[string]string{
		"2001:db8::1":           "2001:db8::1",
		"[2001:db8::1]":         "2001:db8::1",
		"[2001:db8::1]:8443":    "2001:db8::1",
		"2001:db8::1, 10.0.0.1": "2001:db8::1",
		"192.0.2.7:1234":        "192.0.2.7",
		"192.0.2.7":             "192.0.2.7",
	}
	for header, want := range cases {
		r := httptest.NewRequest("GET", "/", nil)
		r.Header.Set("X-Real-IP", header)
		if got := GetIPAddress(r); got != want {
			t.Errorf("X-Real-IP %q: got %q, want %q", header, got, want)
		}
	}
}
