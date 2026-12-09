package api

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/core"
	"github.com/donnyhardyanto/dxlib/utils"
	utilsHttp "github.com/donnyhardyanto/dxlib/utils/http"
	"golang.org/x/sync/errgroup"
)

// BUG-157: a project that refuses requests by client address or Host name in
// its own handler could not refuse what the server answered before that
// handler ran: the 200 to every OPTIONS request, the ServeMux's redirects for
// "/ui" (with "/ui/" registered), "//x" and "/a/../b", and "OPTIONS *".
// DXAPI.OuterMiddleware wraps the whole mux, so the guard answers first.

// outerGuardHeader marks a client the test guard lets through; every other
// request is refused, as a guard that checks the client address would.
const outerGuardHeader = "X-Test-Guard-Client"

func outerGuard(seen *atomic.Int64) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seen.Add(1)
			if r.Header.Get(outerGuardHeader) != "allowed" {
				w.Header().Set("X-Test-Guard", "refused")
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, "GUARD_REFUSED")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func outerMiddlewareDefine(guard func(http.Handler) http.Handler) func(a *DXAPI) {
	return func(a *DXAPI) {
		a.NewEndPoint("list", "", "/members", "GET", EndPointTypeHTTPJSON, utilsHttp.RequestContentTypeNone, nil,
			func(aepr *DXAPIEndPointRequest) error {
				aepr.WriteResponseAsJSON(http.StatusOK, nil, utils.JSON{"handled": "list"})
				return nil
			}, nil, nil, nil, nil, 0, "")
		a.RegisterRawHandler("/ui/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "ui")
		}))
		a.OuterMiddleware = guard
	}
}

type outerAnswer struct {
	code     int
	body     string
	guard    string
	location string
}

// outerDo sends one request without following a redirect, so the answer is
// the server's first one.
func outerDo(t *testing.T, method, url string, allowed bool) outerAnswer {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if allowed {
		req.Header.Set(outerGuardHeader, "allowed")
	}
	client := &http.Client{
		Timeout:       10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return outerAnswer{resp.StatusCode, string(b), resp.Header.Get("X-Test-Guard"), resp.Header.Get("Location")}
}

// outerOptionsStar sends "OPTIONS *", which http.NewRequest cannot express.
func outerOptionsStar(t *testing.T, address string, allowed bool) outerAnswer {
	t.Helper()
	request := "OPTIONS * HTTP/1.1\r\nHost: " + address + "\r\n"
	if allowed {
		request += outerGuardHeader + ": allowed\r\n"
	}
	return outerRaw(t, address, request+"Connection: close\r\n\r\n")
}

// outerRaw writes one request as given and reads the answer.
func outerRaw(t *testing.T, address, request string) outerAnswer {
	t.Helper()
	conn, err := net.DialTimeout("tcp", address, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("%q: %v", request, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return outerAnswer{resp.StatusCode, string(b), resp.Header.Get("X-Test-Guard"), resp.Header.Get("Location")}
}

func TestOuterMiddlewareAnswersBeforeTheMux(t *testing.T) {
	var seen atomic.Int64
	a := openAPIStartAPI(t, "outer-middleware-guard", outerMiddlewareDefine(outerGuard(&seen)))
	base := "http://" + a.Address

	refused := []struct{ method, path string }{
		{"OPTIONS", "/members"}, // dxlib's CORS middleware answers 200 without a guard
		{"OPTIONS", "/nothing"}, // no route: the ServeMux's 404 without a guard
		{"GET", "/ui"},          // the ServeMux's redirect to /ui/
		{"GET", "//members"},    // the ServeMux's path-cleaning redirect
		{"GET", "/x/../members"},
		{"GET", "/members"},
	}
	for _, c := range refused {
		before := seen.Load()
		got := outerDo(t, c.method, base+c.path, false)
		if got.code != http.StatusForbidden || got.guard != "refused" || got.body != "GUARD_REFUSED" || got.location != "" {
			t.Errorf("%s %s from a refused client: %+v, want the guard's 403 and no Location", c.method, c.path, got)
		}
		if seen.Load() != before+1 {
			t.Errorf("%s %s: the guard saw %d requests, want 1", c.method, c.path, seen.Load()-before)
		}
	}
	if got := outerOptionsStar(t, a.Address, false); got.code != http.StatusForbidden || got.guard != "refused" {
		t.Errorf("OPTIONS * from a refused client: %+v, want the guard's 403", got)
	}

	// A client the guard lets through is served by the mux exactly as before.
	if got := outerDo(t, "GET", base+"/members", true); got.code != http.StatusOK || !strings.Contains(got.body, `"list"`) {
		t.Errorf("GET /members let through: %+v", got)
	}
	if got := outerDo(t, "OPTIONS", base+"/members", true); got.code != http.StatusOK {
		t.Errorf("OPTIONS /members let through: %+v, want 200", got)
	}
	if got := outerDo(t, "GET", base+"/ui", true); got.code < 300 || got.code > 399 || got.location != "/ui/" {
		t.Errorf("GET /ui let through: %+v, want the ServeMux's redirect to /ui/", got)
	}
	// "OPTIONS *" let through reaches the ServeMux, which answers 400 to it.
	if got := outerOptionsStar(t, a.Address, true); got.code != http.StatusBadRequest {
		t.Errorf("OPTIONS * let through: %+v, want the ServeMux's 400", got)
	}
}

// With OpenTelemetry on, tracing wraps the guard, not the bare mux: the guard
// still answers first.
func TestOuterMiddlewareAnswersFirstWithOtelOn(t *testing.T) {
	saved := core.IsOtelEnabled
	core.IsOtelEnabled = true
	t.Cleanup(func() { core.IsOtelEnabled = saved })
	var seen atomic.Int64
	a := openAPIStartAPI(t, "outer-middleware-otel", outerMiddlewareDefine(outerGuard(&seen)))
	base := "http://" + a.Address

	for _, c := range []struct{ method, path string }{{"OPTIONS", "/members"}, {"GET", "/ui"}, {"GET", "//members"}} {
		if got := outerDo(t, c.method, base+c.path, false); got.code != http.StatusForbidden || got.guard != "refused" || got.location != "" {
			t.Errorf("%s %s from a refused client with otel on: %+v, want the guard's 403", c.method, c.path, got)
		}
	}
	if got := outerDo(t, "GET", base+"/members", true); got.code != http.StatusOK {
		t.Errorf("GET /members let through with otel on: %+v, want 200", got)
	}
	if seen.Load() != 4 {
		t.Errorf("the guard saw %d requests, want 4", seen.Load())
	}
}

// net/http refuses a request it cannot parse before any handler runs, the
// guard included: an HTTP/1.1 request without a Host header gets its 400.
// The documentation names this limit.
func TestOuterMiddlewareDoesNotSeeWhatNetHTTPRefuses(t *testing.T) {
	var seen atomic.Int64
	a := openAPIStartAPI(t, "outer-middleware-malformed", outerMiddlewareDefine(outerGuard(&seen)))
	got := outerRaw(t, a.Address, "GET /members HTTP/1.1\r\nConnection: close\r\n\r\n")
	if got.code != http.StatusBadRequest || got.guard != "" {
		t.Errorf("HTTP/1.1 without Host: %+v, want net/http's own 400", got)
	}
	if seen.Load() != 0 {
		t.Errorf("the guard saw %d requests, want 0", seen.Load())
	}
}

// With no OuterMiddleware the server answers as it always did: this is the
// gap BUG-157 names, kept for a project that sets no guard.
func TestOuterMiddlewareNilKeepsTheServer(t *testing.T) {
	a := openAPIStartAPI(t, "outer-middleware-nil", outerMiddlewareDefine(nil))
	base := "http://" + a.Address

	if a.HTTPServer.DisableGeneralOptionsHandler {
		t.Error("DisableGeneralOptionsHandler is on without a guard")
	}
	if got := outerDo(t, "OPTIONS", base+"/members", false); got.code != http.StatusOK {
		t.Errorf("OPTIONS /members: %+v, want 200", got)
	}
	if got := outerDo(t, "GET", base+"/ui", false); got.code < 300 || got.code > 399 || got.location != "/ui/" {
		t.Errorf("GET /ui: %+v, want the ServeMux's redirect to /ui/", got)
	}
	if got := outerDo(t, "GET", base+"//members", false); got.code < 300 || got.code > 399 || got.location != "/members" {
		t.Errorf("GET //members: %+v, want the ServeMux's redirect to /members", got)
	}
	if got := outerOptionsStar(t, a.Address, false); got.code != http.StatusOK {
		t.Errorf("OPTIONS *: %+v, want net/http's own 200", got)
	}
	if got := outerDo(t, "GET", base+"/members", false); got.code != http.StatusOK || !strings.Contains(got.body, `"list"`) {
		t.Errorf("GET /members: %+v", got)
	}
}

// A guard that returns no handler stops the start: a nil Handler would make
// the server serve http.DefaultServeMux instead.
func TestOuterMiddlewareReturningNilRefusesTheStart(t *testing.T) {
	a := openAPITestAPI(t, "outer-middleware-returns-nil")
	a.Address = "127.0.0.1:0"
	outerMiddlewareDefine(func(http.Handler) http.Handler { return nil })(a)
	group, _ := errgroup.WithContext(context.Background())
	err := a.StartAndWait(group)
	if err == nil || !strings.Contains(err.Error(), "OUTER_MIDDLEWARE_RETURNED_NIL:API=outer-middleware-returns-nil") {
		t.Fatalf("StartAndWait = %v, want OUTER_MIDDLEWARE_RETURNED_NIL naming the API", err)
	}
	if a.RuntimeIsActive || a.HTTPServer != nil {
		t.Errorf("a refused start left RuntimeIsActive=%v HTTPServer=%v", a.RuntimeIsActive, a.HTTPServer)
	}
}
