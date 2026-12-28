package api

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/core"
	utilsHttp "github.com/donnyhardyanto/dxlib/utils/http"
	"golang.org/x/sync/errgroup"
)

// stopWhileARequestRuns starts an API with the timeout, sends the stop signal
// while a request of the length runs, and answers whether the request had
// ended when the stop was done, and how long the stop took.
func stopWhileARequestRuns(t *testing.T, timeoutSec int, length time.Duration) (finished bool, took time.Duration) {
	t.Helper()
	root, stop := context.WithCancel(context.Background())
	defer stop()
	setHook(t, &core.RootContext, root)

	am := &DXAPIManager{Context: root, APIs: map[string]*DXAPI{}}
	a, err := am.NewAPI("stop-test")
	if err != nil {
		t.Fatal(err)
	}
	a.Address = freeAddress(t)
	a.ShutdownTimeoutSec = timeoutSec
	entered := make(chan struct{})
	var ended atomic.Bool
	a.NewEndPoint("save", "", "/save", http.MethodGet, EndPointTypeHTTPJSON, utilsHttp.RequestContentTypeNone, nil,
		func(*DXAPIEndPointRequest) error {
			close(entered)
			time.Sleep(length)
			ended.Store(true)
			return nil
		}, nil, nil, nil, nil, 0, "")
	group, groupContext := errgroup.WithContext(root)
	if err := am.StartAll(group, groupContext); err != nil {
		t.Fatal(err)
	}
	answered := make(chan struct{})
	go func() {
		defer close(answered)
		for i := 0; i < 100; i++ {
			resp, err := http.Get("http://" + a.Address + "/save")
			if err == nil {
				_ = resp.Body.Close()
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	<-entered
	start := time.Now()
	stop()
	if err := group.Wait(); err != nil {
		t.Errorf("Wait = %v", err)
	}
	finished, took = ended.Load(), time.Since(start)
	<-answered
	return finished, took
}

// A stop signal ends core.RootContext, and the shutdown used that ended
// context, so it did not wait for a request that still ran.
func TestAStopWaitsForARunningRequest(t *testing.T) {
	if finished, _ := stopWhileARequestRuns(t, 10, 500*time.Millisecond); !finished {
		t.Error("the stop did not wait for the running request")
	}
}

// The wait has an end: the stop goes on and the log names the API and why.
func TestAStopWaitsNoLongerThanItsTimeout(t *testing.T) {
	logged := captureLogAt(t, slog.LevelWarn)
	finished, took := stopWhileARequestRuns(t, 1, 3*time.Second)
	if finished || took < 900*time.Millisecond {
		t.Errorf("request ended: %v, the stop took %v; want a stop after 1s with the request still running", finished, took)
	}
	lines := strings.Join(logged.lines("API_SHUTDOWN_NOT_COMPLETE"), "\n")
	if !strings.Contains(lines, "stop-test") || !strings.Contains(lines, "deadline exceeded") {
		t.Errorf("the log does not name the API and the end of the wait: %q", lines)
	}
}

// Without the setting a stop signal does not wait, as before it existed.
func TestAStopWithoutTheSettingDoesNotWait(t *testing.T) {
	if finished, took := stopWhileARequestRuns(t, 0, 2*time.Second); finished {
		t.Errorf("the stop waited %v for the request", took)
	}
}
