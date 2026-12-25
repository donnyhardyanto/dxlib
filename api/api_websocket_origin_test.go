package api

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/utils"
	utilsHttp "github.com/donnyhardyanto/dxlib/utils/http"
	wsclient "github.com/donnyhardyanto/dxlib/websocket/client"
	websocket "github.com/donnyhardyanto/dxlib/websocket/gorillaws"
)

// BUG-158: a WebSocket endpoint accepted a page of any website, although the
// API had a list of allowed websites (CORSAllowedOrigins). These tests open
// real connections to a started API.

const originTestList = "https://good.example, https://app.example:8443"

// lockedLog collects the process log while a server's goroutines still write.
type lockedLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *lockedLog) lines(substring string) (found []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range strings.Split(l.buf.String(), "\n") {
		if strings.Contains(line, substring) {
			found = append(found, line)
		}
	}
	return found
}

func captureServerLog(t *testing.T) *lockedLog {
	t.Helper()
	l := &lockedLog{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(l, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return l
}

// originCalls counts what ran for a request, in the order it would run.
type originCalls struct {
	middleware, onExecute, loop atomic.Int64
}

func originTestDefine(list string, calls *originCalls) func(a *DXAPI) {
	return func(a *DXAPI) {
		a.CORSAllowedOrigins = list
		a.NewEndPoint("live", "", "/live", "GET", EndPointTypeWS, utilsHttp.RequestContentTypeNone, nil,
			func(aepr *DXAPIEndPointRequest) error {
				calls.onExecute.Add(1)
				return nil
			},
			func(aepr *DXAPIEndPointRequest) error {
				calls.loop.Add(1)
				return aepr.WSClient.Conn.WriteMessage(websocket.TextMessage, []byte("open"))
			}, nil,
			[]DXAPIEndPointExecuteFunc{func(aepr *DXAPIEndPointRequest) error {
				calls.middleware.Add(1)
				return nil
			}}, nil, 0, "")
	}
}

// originHeader is the header of one call; host "" keeps the address dialled.
func originHeader(host string, origins ...string) http.Header {
	h := http.Header{}
	if len(origins) > 0 {
		h["Origin"] = origins
	}
	if host != "" {
		h.Set("Host", host)
	}
	return h
}

// originMustOpen dials and reads the endpoint's first message.
func originMustOpen(t *testing.T, url string, header http.Header) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, resp, err := wsclient.Dial(ctx, url, header)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		t.Fatalf("dial with %v: %v (status %d), want an open connection", header, err, status)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, message, err := conn.ReadMessage(); err != nil || string(message) != "open" {
		t.Fatalf("first message with %v = %q, %v; want \"open\"", header, message, err)
	}
}

// originMustRefuse dials and checks the plain 403.
func originMustRefuse(t *testing.T, url string, header http.Header) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, resp, err := wsclient.Dial(ctx, url, header)
	if err == nil {
		_ = conn.Close()
		t.Fatalf("dial with %v opened a connection, want 403", header)
	}
	if resp == nil {
		t.Fatalf("dial with %v: %v without an answer, want 403", header, err)
	}
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusForbidden || string(body) != "Forbidden" {
		t.Fatalf("dial with %v: status %d body %q, want 403 with no reason", header, resp.StatusCode, body)
	}
}

func (c *originCalls) check(t *testing.T, want int64) {
	t.Helper()
	if m, e, l := c.middleware.Load(), c.onExecute.Load(), c.loop.Load(); m != want || e != want || l != want {
		t.Errorf("ran middleware %d, OnExecute %d, OnWSLoop %d times; want %d each", m, e, l, want)
	}
}

func TestWebSocketOriginGoesOn(t *testing.T) {
	for _, c := range []struct {
		name, list string
		header     http.Header
	}{
		{"no Origin header: a program", originTestList, originHeader("")},
		{"same host over https, in front of a proxy that ends TLS", originTestList, originHeader("service.example", "https://service.example")},
		{"same host over http", originTestList, originHeader("service.example", "http://service.example")},
		{"same host and port", originTestList, originHeader("service.example:9000", "https://service.example:9000")},
		{"same host, a proxy writes the default https port", originTestList, originHeader("service.example:443", "https://service.example")},
		{"same host, a proxy writes the default http port", originTestList, originHeader("service.example:80", "http://service.example")},
		{"same host, Host in upper case", originTestList, originHeader("Service.Example", "https://service.example")},
		{"first of the list", originTestList, originHeader("", "https://good.example")},
		{"second of the list, after a space and with a port", originTestList, originHeader("", "https://app.example:8443")},
		{"empty list", "", originHeader("", "https://evil.example")},
		{"list *", "*", originHeader("", "https://evil.example")},
	} {
		t.Run(c.name, func(t *testing.T) {
			var calls originCalls
			a := openAPIStartAPI(t, "ws-origin-goes-on", originTestDefine(c.list, &calls))
			originMustOpen(t, "ws://"+a.Address+"/live", c.header)
			calls.check(t, 1)
		})
	}
}

func TestWebSocketOriginRefusedBeforeAnyMiddleware(t *testing.T) {
	for _, c := range []struct {
		name, list string
		header     http.Header
	}{
		{"another website", originTestList, originHeader("", "https://evil.example")},
		{"null", originTestList, originHeader("", "null")},
		{"another port than the list", originTestList, originHeader("", "https://good.example:8443")},
		{"no port where the list has one", originTestList, originHeader("", "https://app.example")},
		{"http in place of https", originTestList, originHeader("", "http://good.example")},
		{"a name that begins with a good name", originTestList, originHeader("", "https://good.example.evil.com")},
		{"a name that ends with a good name", originTestList, originHeader("", "https://evil-good.example")},
		{"a good name as user info", originTestList, originHeader("", "https://good.example@evil.example")},
		{"another port of the service's host", originTestList, originHeader("service.example", "https://service.example:8443")},
		{"a name that begins with the service's host", originTestList, originHeader("service.example", "https://service.example.evil.com")},
		{"the http port with https", originTestList, originHeader("service.example:80", "https://service.example")},
		{"an empty Origin header, and a list that ends with a comma", "https://good.example,", originHeader("", "")},
		{"two Origin headers, one good", originTestList, originHeader("", "https://good.example", "https://evil.example")},
		{"* beside another entry is no wildcard, as for the CORS answer", "https://good.example,*", originHeader("", "https://evil.example")},
	} {
		t.Run(c.name, func(t *testing.T) {
			var calls originCalls
			a := openAPIStartAPI(t, "ws-origin-refused", originTestDefine(c.list, &calls))
			originMustRefuse(t, "ws://"+a.Address+"/live", c.header)
			calls.check(t, 0)
		})
	}
}

// On a listener with TLS of its own the scheme of the service is known, so an
// http page of the same host is another website.
func TestWebSocketOriginSameHostOverTLS(t *testing.T) {
	p := newAPIPKI(t)
	var calls originCalls
	a := startAPI(t, "ws-origin-tls", p.serverBlock(nil), originTestDefine(originTestList, &calls))
	useOutboundTLS(t, p.clientBlock(nil))
	url := "wss://" + a.Address + "/live"

	originMustRefuse(t, url, originHeader("", "http://"+a.Address))
	calls.check(t, 0)
	originMustOpen(t, url, originHeader("", "https://"+a.Address))
	calls.check(t, 1)
}

// A refusal is a warning that names the website, on one line and cut short,
// since the caller writes it; the audit entry has the 403.
func TestWebSocketOriginRefusalIsLoggedAndAudited(t *testing.T) {
	logged := captureServerLog(t)
	audited := make(chan int, 1)
	var calls originCalls
	a := openAPIStartAPI(t, "ws-origin-logged", func(a *DXAPI) {
		originTestDefine(originTestList, &calls)(a)
		a.OnAuditLogEnd = func(ctx context.Context, id int64, e *DXAPIAuditLogEntry) (int64, error) {
			audited <- e.StatusCode
			return id, nil
		}
	})
	originMustRefuse(t, "ws://"+a.Address+"/live", originHeader("", "https://evil.example"))

	lines := logged.lines("WEBSOCKET_ORIGIN_REFUSED")
	if len(lines) != 1 {
		t.Fatalf("%d refusal lines, want 1: %q", len(lines), lines)
	}
	for _, want := range []string{"level=WARN", "https://evil.example", "/live", "ws-origin-logged", "cors-allowed-origins"} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("the warning does not name %q: %s", want, lines[0])
		}
	}
	select {
	case status := <-audited:
		if status != http.StatusForbidden {
			t.Errorf("audited status %d, want 403", status)
		}
	case <-time.After(5 * time.Second):
		t.Error("no audit entry for the refused call")
	}

	originMustRefuse(t, "ws://"+a.Address+"/live", originHeader("", "https://"+strings.Repeat("x", 5000)))
	lines = logged.lines("WEBSOCKET_ORIGIN_REFUSED")
	if len(lines) != 2 || len(lines[1]) > 1500 {
		t.Errorf("a 5000-character Origin was not cut short in the log: %d lines, last of %d bytes", len(lines), len(lines[len(lines)-1]))
	}
}

// Without a list every website is accepted, and the start says so once for an
// API that has a WebSocket endpoint.
func TestWebSocketOriginWarnsAtStartWithoutAList(t *testing.T) {
	const code = "WEBSOCKET_ORIGIN_NOT_CHECKED"
	for _, c := range []struct {
		name, list string
		webSocket  bool
		want       int
	}{
		{"empty list", "", true, 1},
		{"list *", "*", true, 1},
		{"a list", originTestList, true, 0},
		{"empty list, no WebSocket endpoint", "", false, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			logged := captureServerLog(t)
			var calls originCalls
			a := openAPIStartAPI(t, "ws-origin-start", func(a *DXAPI) {
				if c.webSocket {
					originTestDefine(c.list, &calls)(a)
					a.NewWSEndPoint("second", "", "/second", "GET", nil, nil, nil, nil, 0, nil, nil, "")
					return
				}
				outerMiddlewareDefine(nil)(a)
				a.CORSAllowedOrigins = c.list
			})
			if c.webSocket && c.want == 1 {
				originMustOpen(t, "ws://"+a.Address+"/live", originHeader("", "https://evil.example"))
			}
			lines := logged.lines(code)
			if len(lines) != c.want {
				t.Fatalf("%d lines %s, want %d: %q", len(lines), code, c.want, lines)
			}
			if c.want == 1 && (!strings.Contains(lines[0], "ws-origin-start") || !strings.Contains(lines[0], "cors-allowed-origins")) {
				t.Errorf("the warning does not name the API and the setting: %s", lines[0])
			}
		})
	}
}

// The list keeps its meaning for normal calls: the header names a website of
// the list, no other website, and * without a list. No call is refused.
func TestCORSAnswerOfNormalCallsIsUnchanged(t *testing.T) {
	for _, c := range []struct{ list, origin, want string }{
		{originTestList, "https://good.example", "https://good.example"},
		{originTestList, "https://app.example:8443", "https://app.example:8443"},
		{originTestList, "https://evil.example", ""},
		{"", "https://evil.example", "*"},
		{"*", "https://evil.example", "*"},
	} {
		t.Run(c.list+" "+c.origin, func(t *testing.T) {
			a := openAPIStartAPI(t, "cors-unchanged", func(a *DXAPI) {
				a.CORSAllowedOrigins = c.list
				a.NewEndPoint("list", "", "/members", "GET", EndPointTypeHTTPJSON, utilsHttp.RequestContentTypeNone, nil,
					func(aepr *DXAPIEndPointRequest) error {
						aepr.WriteResponseAsJSON(http.StatusOK, nil, utils.JSON{"handled": "list"})
						return nil
					}, nil, nil, nil, nil, 0, "")
			})
			req, err := http.NewRequest(http.MethodGet, "http://"+a.Address+"/members", nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Origin", c.origin)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if got := resp.Header.Get("Access-Control-Allow-Origin"); resp.StatusCode != http.StatusOK || got != c.want {
				t.Errorf("status %d, Access-Control-Allow-Origin %q; want 200, %q", resp.StatusCode, got, c.want)
			}
		})
	}
}
