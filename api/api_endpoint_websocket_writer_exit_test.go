package api

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	websocket "github.com/donnyhardyanto/dxlib/websocket/gorillaws"
)

// When the write pump stops on its own (OnWSPeriodic fails, a write fails),
// the connection is closed and the read loop ends. Before, the read loop kept
// reading from a connection nobody wrote to: it waited in ReadMessage as long
// as the client stayed connected, and a client that kept sending filled Send
// and blocked the loop for ever, holding the goroutine and the socket
// (BUG-048).
func TestWebSocketReadLoopEndsWhenTheWriterStops(t *testing.T) {
	loopDone := make(chan struct{})
	p := &DXAPIEndPoint{
		WSPeriodicInterval: 20 * time.Millisecond,
		OnWSMessage: func(aepr *DXAPIEndPointRequest, message []byte) ([]byte, error) {
			return message, nil
		},
		OnWSPeriodic: func(aepr *DXAPIEndPointRequest) error {
			return errors.New("periodic push failed")
		},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := wsUpgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		aepr := &DXAPIEndPointRequest{
			Id:       "ws-test",
			Context:  r.Context(),
			EndPoint: p,
			WSClient: &DXAPIEndPointWebSocketClient{
				Id: "c1", Conn: conn, Send: make(chan []byte, 256),
			},
		}
		p.runWSLoop(aepr)
		close(loopDone)
		_ = conn.Close()
	}))
	defer server.Close()

	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = client.Close() }()

	select {
	case <-loopDone:
	case <-time.After(3 * time.Second):
		t.Fatal("the read loop still runs 3s after the write pump stopped; the connection is held open")
	}
}
