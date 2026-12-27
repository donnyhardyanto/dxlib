package api

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	websocket "github.com/donnyhardyanto/dxlib/websocket/gorillaws"
)

func wsEcho(_ *DXAPIEndPointRequest, message []byte) ([]byte, error) { return message, nil }

// wsDial opens the endpoint /ws of a started API.
func wsDial(t *testing.T, a *DXAPI, header http.Header) (*websocket.Conn, *http.Response) {
	t.Helper()
	conn, resp, err := websocket.DefaultDialer.Dial("ws://"+a.Address+"/ws", header)
	if err != nil && resp == nil {
		t.Fatalf("dial: %v", err)
	}
	if conn != nil {
		t.Cleanup(func() { _ = conn.Close() })
	}
	return conn, resp
}

// An error that a middleware or OnExecute of a WebSocket endpoint returned
// without an answer of its own was not logged, and the caller got an empty 200.
func TestAWebSocketRefusalIsAnsweredAndLogged(t *testing.T) {
	fail := func(*DXAPIEndPointRequest) error { return errors.New("the session store is down") }
	for name, c := range map[string]struct {
		middleware, onExecute DXAPIEndPointExecuteFunc
		status                int
		reason                string
	}{
		"middleware": {fail, nil, http.StatusBadRequest, "MIDDLEWARE_ERROR"},
		"onExecute":  {nil, fail, http.StatusInternalServerError, "INTERNAL_SERVER_ERROR"},
	} {
		t.Run(name, func(t *testing.T) {
			logged := captureLogAt(t, slog.LevelError)
			a := startAPI(t, "ws-refusal-"+name, nil, func(a *DXAPI) {
				a.NewWSEndPoint("ws", "", "/ws", http.MethodGet, nil, wsEcho, nil, nil, 0, nil, nil, "")
				if c.middleware != nil {
					a.EndPoints[0].Middlewares = []DXAPIEndPointExecuteFunc{c.middleware}
				}
				a.EndPoints[0].OnExecute = c.onExecute
			})
			conn, resp := wsDial(t, a, nil)
			if conn != nil {
				t.Fatal("the WebSocket was opened")
			}
			body, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != c.status || !strings.Contains(string(body), c.reason) {
				t.Errorf("answered %d %q, want %d %s", resp.StatusCode, body, c.status, c.reason)
			}
			if len(logged.lines("the session store is down")) == 0 {
				t.Error("the error is not in the log")
			}
		})
	}
}

// A middleware of an HTTP endpoint finds the headers of the request in
// EffectiveRequestHeader. For a WebSocket endpoint it was empty, so a session
// check that reads Authorization there refused each caller.
func TestAWebSocketMiddlewareSeesTheRequestHeaders(t *testing.T) {
	status := make(chan int, 1)
	a := startAPI(t, "ws-headers", nil, func(a *DXAPI) {
		a.OnAuditLogEnd = auditStatusTo(status)
		a.NewWSEndPoint("ws", "", "/ws", http.MethodGet, nil, wsEcho, nil, nil, 0, []DXAPIEndPointExecuteFunc{
			func(aepr *DXAPIEndPointRequest) error {
				if aepr.EffectiveRequestHeader["Authorization"] != "Bearer abc" {
					return aepr.WriteResponseAndNewErrorf(http.StatusUnauthorized, "", "AUTHORIZATION_HEADER_NOT_FOUND")
				}
				return nil
			}}, nil, "")
	})
	conn, resp := wsDial(t, a, http.Header{"Authorization": {"Bearer abc"}})
	if conn == nil {
		t.Fatalf("answered %d, want the WebSocket", resp.StatusCode)
	}
	_ = conn.Close()
	if got := <-status; got != http.StatusSwitchingProtocols {
		t.Errorf("the audit log has status %d for an opened WebSocket, want 101", got)
	}
}

// A call that is no WebSocket handshake gets a 400 from the upgrade, and the
// audit log had status 0 for it.
func TestAFailedWebSocketUpgradeIsRecordedWithItsStatus(t *testing.T) {
	status := make(chan int, 1)
	a := startAPI(t, "ws-upgrade", nil, func(a *DXAPI) {
		a.OnAuditLogEnd = auditStatusTo(status)
		a.NewWSEndPoint("ws", "", "/ws", http.MethodGet, nil, wsEcho, nil, nil, 0, nil, nil, "")
	})
	resp, err := http.Get("http://" + a.Address + "/ws")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || string(body) != "Bad Request\n" || resp.Header.Get("Sec-Websocket-Version") != "13" {
		t.Errorf("answered %d %q %v, want the 400 of the upgrade as before", resp.StatusCode, body, resp.Header)
	}
	if got := <-status; got != http.StatusBadRequest {
		t.Errorf("the audit log has status %d, the caller got 400", got)
	}
}

// After a panic in a WebSocket handler nobody closed the connection: it is
// not the server's any more, so the client waited on it for ever.
func TestAPanicInAWebSocketHandlerClosesTheConnection(t *testing.T) {
	a := startAPI(t, "ws-panic", nil, func(a *DXAPI) {
		a.NewWSEndPoint("ws", "", "/ws", http.MethodGet, nil,
			func(*DXAPIEndPointRequest, []byte) ([]byte, error) { panic("message handler broke") }, nil, nil, 0, nil, nil, "")
	})
	conn, _ := wsDial(t, a, nil)
	if err := conn.WriteMessage(websocket.TextMessage, []byte("x")); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, _, err := conn.ReadMessage()
	var timeout interface{ Timeout() bool }
	if errors.As(err, &timeout) && timeout.Timeout() {
		t.Fatal("the connection is still open 3s after the panic")
	}
}

// Each copy of an endpoint made its own set of clients, so a broadcast on the
// endpoint that NewWSEndPoint or FindEndPoint returned reached nobody.
func TestABroadcastReachesTheClientsOfTheServedEndPoint(t *testing.T) {
	var returned, found *DXAPIEndPoint
	a := startAPI(t, "ws-broadcast", nil, func(a *DXAPI) {
		returned = a.NewWSEndPoint("ws", "", "/ws", http.MethodGet, nil, wsEcho, nil, nil, 0, nil, nil, "")
		found = a.FindEndPoint(http.MethodGet, "/ws")
	})
	conn, _ := wsDial(t, a, nil)
	// One echo, so the client is registered.
	if err := conn.WriteMessage(websocket.TextMessage, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := conn.ReadMessage(); err != nil {
		t.Fatal(err)
	}
	for name, ep := range map[string]*DXAPIEndPoint{"returned": returned, "found": found} {
		if n := ep.WSBroadcast([]byte(name)); n != 1 || len(ep.WSClients()) != 1 {
			t.Errorf("%s endpoint: delivered to %d of %d clients, want 1 of 1", name, n, len(ep.WSClients()))
			continue
		}
		if _, message, err := conn.ReadMessage(); err != nil || string(message) != name {
			t.Errorf("the client read %q, %v; want %q", message, err, name)
		}
	}
}
