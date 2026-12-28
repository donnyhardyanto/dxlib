package api

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/core"
	utilsHttp "github.com/donnyhardyanto/dxlib/utils/http"
	"golang.org/x/sync/errgroup"
)

// A stop signal ends core.RootContext, and the shutdown used that ended
// context, so it did not wait for a request that still ran.
func TestAStopWaitsForARunningRequest(t *testing.T) {
	root, stop := context.WithCancel(context.Background())
	defer stop()
	setHook(t, &core.RootContext, root)

	am := &DXAPIManager{Context: root, APIs: map[string]*DXAPI{}}
	a, err := am.NewAPI("stop-test")
	if err != nil {
		t.Fatal(err)
	}
	a.Address = freeAddress(t)
	entered := make(chan struct{})
	var finished atomic.Bool
	a.NewEndPoint("save", "", "/save", http.MethodGet, EndPointTypeHTTPJSON, utilsHttp.RequestContentTypeNone, nil,
		func(*DXAPIEndPointRequest) error {
			close(entered)
			time.Sleep(500 * time.Millisecond)
			finished.Store(true)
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
	stop()
	if err := group.Wait(); err != nil {
		t.Errorf("Wait = %v", err)
	}
	if !finished.Load() {
		t.Error("the stop did not wait for the running request")
	}
	<-answered
}
