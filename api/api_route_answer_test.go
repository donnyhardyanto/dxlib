package api

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"math"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/donnyhardyanto/dxlib/core"
	"github.com/donnyhardyanto/dxlib/utils"
	utilsHttp "github.com/donnyhardyanto/dxlib/utils/http"
	"github.com/donnyhardyanto/dxlib/utils/lv"
)

// captureLogAt collects the process log from level up.
func captureLogAt(t *testing.T, level slog.Level) *lockedLog {
	t.Helper()
	l := &lockedLog{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(l, &slog.HandlerOptions{Level: level})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return l
}

// setHook puts a value into a package variable for the length of the test.
func setHook[T any](t *testing.T, target *T, value T) {
	t.Helper()
	prev := *target
	*target = value
	t.Cleanup(func() { *target = prev })
}

// routeOnce runs one JSON POST through the route handler of a.
func routeOnce(a *DXAPI, ep *DXAPIEndPoint, body string) *httptest.ResponseRecorder {
	ep.Owner, ep.Uri, ep.Method = a, "/probe", http.MethodPost
	ep.RequestContentType = utilsHttp.RequestContentTypeApplicationJSON
	r := httptest.NewRequest(http.MethodPost, "/probe", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	a.routeHandler(rec, r, ep)
	return rec
}

// A middleware that refuses a request writes the answer and may return nil:
// the handler is skipped because the answer is sent. On an encrypted endpoint
// whose answer could not be packed nothing recorded that an answer had gone
// out, so the handler ran for the refused caller.
func TestAnEncryptedRefusalThatCannotBePackedStillStopsTheHandler(t *testing.T) {
	empty := base64.StdEncoding.EncodeToString([]byte("{}"))
	packError := errors.New("the pack hook failed")

	setHook(t, &OnE2EEPrekeyUnPack, func(*DXAPIEndPointRequest, string, string) ([]*lv.LV, []byte, []byte, utils.JSON, error) {
		h, _ := lv.NewLV([]byte(empty))
		b, _ := lv.NewLV([]byte(empty))
		return []*lv.LV{h, b}, []byte("k"), []byte("p"), nil, nil
	})
	setHook(t, &OnE2EEV3Unpack, func(*DXAPIEndPointRequest, utils.JSON) ([]*lv.LV, utils.JSON, error) {
		h, _ := lv.NewLV([]byte(empty))
		b, _ := lv.NewLV([]byte(empty))
		return []*lv.LV{h, b}, utils.JSON{"mode": "bulk"}, nil
	})
	setHook(t, &OnE2EEV4Unpack, func(*DXAPIEndPointRequest, utils.JSON) ([]*lv.LVLE, utils.JSON, error) {
		h, _ := lv.NewLVLE([]byte(empty))
		b, _ := lv.NewLVLE([]byte(empty))
		return []*lv.LVLE{h, b}, utils.JSON{"mode": "bulk"}, nil
	})
	failing := func(t *testing.T) {
		setHook(t, &OnE2EEPrekeyPack, func(*DXAPIEndPointRequest, string, []byte, []byte, ...*lv.LV) (string, error) { return "", packError })
		setHook(t, &OnE2EEV3Pack, func(*DXAPIEndPointRequest, utils.JSON, ...*lv.LV) ([]byte, error) { return nil, packError })
		setHook(t, &OnE2EEV4Pack, func(*DXAPIEndPointRequest, utils.JSON, ...*lv.LVLE) ([]byte, error) { return nil, packError })
	}
	missing := func(t *testing.T) {
		setHook(t, &OnE2EEPrekeyPack, nil)
		setHook(t, &OnE2EEV3Pack, nil)
		setHook(t, &OnE2EEV4Pack, nil)
	}
	for _, c := range []struct {
		name   string
		hooks  func(t *testing.T)
		status int
	}{{"pack fails", failing, http.StatusBadRequest}, {"no pack hook", missing, http.StatusUnprocessableEntity}} {
		for _, endPointType := range []DXAPIEndPointType{EndPointTypeHTTPEndToEndEncryptionV2, EndPointTypeHTTPEndToEndEncryptionV3, EndPointTypeHTTPEndToEndEncryptionV4} {
			t.Run(c.name+"/"+endPointType.String(), func(t *testing.T) {
				c.hooks(t)
				executed, audited := 0, 0
				a := &DXAPI{NameId: "pack-test", OnAuditLogEnd: func(_ context.Context, id int64, e *DXAPIAuditLogEntry) (int64, error) {
					audited = e.StatusCode
					return id, nil
				}}
				rec := routeOnce(a, &DXAPIEndPoint{
					EndPointType: endPointType,
					Middlewares: []DXAPIEndPointExecuteFunc{func(aepr *DXAPIEndPointRequest) error {
						aepr.WriteResponseAsErrorMessageNotLogged(http.StatusUnauthorized, "SESSION_EXPIRED", "SESSION_EXPIRED")
						return nil
					}},
					OnExecute: func(*DXAPIEndPointRequest) error { executed++; return nil },
				}, `{"i":"1","d":"00"}`)
				if executed != 0 {
					t.Errorf("the handler ran %d times for a caller the middleware refused", executed)
				}
				if rec.Code != c.status {
					t.Errorf("answered %d, want %d", rec.Code, c.status)
				}
				if audited != c.status {
					t.Errorf("the audit log has status %d, the caller got %d", audited, rec.Code)
				}
			})
		}
	}
}

// An answer JSON cannot hold (NaN, a channel) was dropped with a warning, and
// the caller got an empty 200; a refusal of that kind let the handler run.
func TestAnAnswerThatCannotBeMarshalledIsA500(t *testing.T) {
	rec := routeOnce(&DXAPI{NameId: "marshal-test"}, &DXAPIEndPoint{OnExecute: func(aepr *DXAPIEndPointRequest) error {
		aepr.WriteResponseAsJSON(http.StatusOK, nil, utils.JSON{"data": utils.JSON{"ratio": math.NaN()}})
		return nil
	}}, `{}`)
	body := rec.Body.String()
	if rec.Code != http.StatusInternalServerError || !strings.Contains(body, "INTERNAL_SERVER_ERROR") || !strings.Contains(body, "NaN") {
		t.Errorf("answered %d %q, want 500 with the reason and the cause", rec.Code, body)
	}

	executed := false
	rec = routeOnce(&DXAPI{NameId: "marshal-test"}, &DXAPIEndPoint{
		Middlewares: []DXAPIEndPointExecuteFunc{func(aepr *DXAPIEndPointRequest) error {
			aepr.WriteResponseAsJSON(http.StatusForbidden, nil, utils.JSON{"limit": math.Inf(1)})
			return nil
		}},
		OnExecute: func(*DXAPIEndPointRequest) error { executed = true; return nil },
	}, `{}`)
	if executed || rec.Code != http.StatusInternalServerError {
		t.Errorf("handler ran: %v, status %d; want a 500 and no handler", executed, rec.Code)
	}
}

// The errors of the audit hooks were overwritten or dropped, so an audit log
// that could not be written left no trace.
func TestAuditHookErrorsAreLogged(t *testing.T) {
	logged := captureLogAt(t, slog.LevelError)
	hook := func(text string) DXAuditLogHandler {
		return func(context.Context, int64, *DXAPIAuditLogEntry) (int64, error) { return 0, errors.New(text) }
	}
	a := &DXAPI{NameId: "audit-test", OnAuditLogStart: hook("audit start refused"),
		OnAuditLogUserIdentified: hook("audit user refused"), OnAuditLogEnd: hook("audit end refused")}
	rec := routeOnce(a, &DXAPIEndPoint{
		Middlewares: []DXAPIEndPointExecuteFunc{func(aepr *DXAPIEndPointRequest) error { aepr.CurrentUser.Id = "7"; return nil }},
		OnExecute:   func(*DXAPIEndPointRequest) error { return nil },
	}, `{}`)
	if rec.Code != http.StatusOK {
		t.Errorf("answered %d: an audit error does not refuse the request", rec.Code)
	}
	for _, text := range []string{"audit start refused", "audit user refused", "audit end refused"} {
		if len(logged.lines(text)) == 0 {
			t.Errorf("%q is not in the log", text)
		}
	}
}

// The end of the route was traced before the panic was answered, so a request
// that got a 500 was traced and counted with status 0 and without an error.
func TestAPanicIsTracedWithItsStatus(t *testing.T) {
	logged := captureLogAt(t, slog.LevelInfo)
	rec := routeOnce(&DXAPI{NameId: "panic-test"}, &DXAPIEndPoint{OnExecute: func(*DXAPIEndPointRequest) error { panic("handler broke") }}, `{}`)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("answered %d, want 500", rec.Code)
	}
	ends := logged.lines("phase=route_end")
	if len(ends) != 1 || !strings.Contains(ends[0], "status_code=500") || !strings.Contains(ends[0], "handler broke") {
		t.Errorf("route_end = %v, want one line with status_code=500 and the panic", ends)
	}
}

// net/http deletes the temporary files of a multipart form on the request it
// made. Tracing and an OuterMiddleware hand on a copy, whose files stayed.
func TestMultipartFilesOfACopiedRequestAreDeleted(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	seen := make(chan int, 1)
	count := func() int {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Error(err)
		}
		return len(entries)
	}
	a := startAPI(t, "multipart-files", nil, func(a *DXAPI) {
		a.OuterMiddleware = func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), originCalls{}, 1)))
			})
		}
		a.NewEndPoint("upload", "", "/upload", http.MethodPost, EndPointTypeHTTPJSON, utilsHttp.RequestContentTypeMultiPartFormData, nil,
			func(*DXAPIEndPointRequest) error { seen <- count(); return nil }, nil, nil, nil, nil, 0, "")
	})
	var form bytes.Buffer
	w := multipart.NewWriter(&form)
	part, err := w.CreateFormFile("file", "photo.bin")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = part.Write(make([]byte, multiPartMaxMemoryBytes+1<<20))
	_ = w.Close()
	resp, err := http.Post("http://"+a.Address+"/upload", w.FormDataContentType(), &form)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || <-seen != 1 {
		t.Fatalf("answered %d; the handler should see one temporary file", resp.StatusCode)
	}
	deadline := time.Now().Add(3 * time.Second)
	for count() > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d temporary files are left 3s after the answer", count())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// The error of a shutdown was collected and then dropped.
func TestAShutdownErrorIsLogged(t *testing.T) {
	logged := captureLogAt(t, slog.LevelWarn)
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	setHook(t, &core.RootContext, context.Context(ended))

	am := &DXAPIManager{Context: context.Background(), APIs: map[string]*DXAPI{}}
	a, _ := am.NewAPI("shutdown-test")
	a.Address = freeAddress(t)
	entered, release := make(chan struct{}), make(chan struct{})
	a.NewEndPoint("wait", "", "/wait", http.MethodGet, EndPointTypeHTTPJSON, utilsHttp.RequestContentTypeNone, nil,
		func(*DXAPIEndPointRequest) error { close(entered); <-release; return nil }, nil, nil, nil, nil, 0, "")
	group, groupContext := errgroup.WithContext(context.Background())
	if err := am.StartAll(group, groupContext); err != nil {
		t.Fatal(err)
	}
	answered := make(chan struct{})
	go func() {
		defer close(answered)
		for i := 0; i < 100; i++ {
			resp, err := http.Get("http://" + a.Address + "/wait")
			if err == nil {
				_ = resp.Body.Close()
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	<-entered
	if err := am.StopAll(); err != nil {
		t.Errorf("StopAll = %v; the error of one shutdown is logged, not returned", err)
	}
	close(release)
	<-answered
	lines := logged.lines("shutdown-test")
	if len(lines) == 0 || !strings.Contains(strings.Join(lines, "\n"), "context canceled") {
		t.Errorf("the log does not say that the shutdown of the API failed and why: %v", lines)
	}
}
