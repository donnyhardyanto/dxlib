package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	neturl "net/url"
	"strings"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/utils"
	utilsHttp "github.com/donnyhardyanto/dxlib/utils/http"
)

// The route handler used to answer every failure with a fixed code and no
// cause (PREPROCESS_ERROR, MIDDLEWARE_ERROR, INTERNAL_SERVER_ERROR), so a
// caller could not tell what went wrong. Every error answer now carries the
// operation, the cause, the next step and the status, next to the older
// members existing clients read.

func TestErrorResponseBodyShape(t *testing.T) {
	body := ErrorResponseBody(http.StatusServiceUnavailable, "", "registering the client", "dial tcp 10.0.0.5:6379: connection refused", "check that Valkey is running")
	want := utils.JSON{
		"error":          "registering the client: dial tcp 10.0.0.5:6379: connection refused",
		"operation":      "registering the client",
		"cause":          "dial tcp 10.0.0.5:6379: connection refused",
		"next":           "check that Valkey is running",
		"status":         "Service Unavailable",
		"status_code":    http.StatusServiceUnavailable,
		"reason":         "SERVICE_UNAVAILABLE",
		"reason_message": "registering the client: dial tcp 10.0.0.5:6379: connection refused",
	}
	if fmt.Sprint(body) != fmt.Sprint(want) {
		t.Fatalf("body =\n%v\nwant\n%v", body, want)
	}

	if b := ErrorResponseBody(http.StatusConflict, "TAKEN", "", "", ""); b["error"] != "TAKEN" || b["reason"] != "TAKEN" {
		t.Fatalf("a body with only a code should name it as the error: %v", b)
	}
	if _, ok := ErrorResponseBody(http.StatusConflict, "TAKEN", "x", "", "")["next"]; ok {
		t.Fatal("an empty next should be left out")
	}
}

func TestRedactErrorText(t *testing.T) {
	cases := []struct{ in, gone, kept string }{
		{`pq: password authentication failed for user "app" (dsn host=db password=hunter2 dbname=x)`, "hunter2", "password authentication failed"},
		{`redis://default:s3cr3tpass@valkey:6379/0: connection refused`, "s3cr3tpass", "redis://default:***REDACTED***@valkey:6379/0"},
		{`upstream answered 401 for Authorization: Bearer eyJhbGciOi.payload.sig`, "eyJhbGciOi", "upstream answered 401"},
		{`GET /send?api_key=AKIA1234&chat=5 failed`, "AKIA1234", "chat=5"},
		{`config: smtp_password: "p@ss word" is rejected`, "p@ss word", "smtp_password: ***REDACTED***"},
	}
	for _, c := range cases {
		out := RedactErrorText(c.in)
		if strings.Contains(out, c.gone) {
			t.Errorf("RedactErrorText(%q) = %q, still carries %q", c.in, out, c.gone)
		}
		if !strings.Contains(out, c.kept) {
			t.Errorf("RedactErrorText(%q) = %q, lost %q", c.in, out, c.kept)
		}
	}
	// Error codes and prose that name a credential without carrying one keep
	// every word: the real reason must not be hidden.
	for _, plain := range []string{
		"dial tcp 10.0.0.5:5432: i/o timeout",
		"TOKEN_EXPIRED: session expired at 10:00",
		"TOKEN_NOT_FOUND: token header missing from the request",
		"SET_ENCRYPTION_SESSION_KEY_ERROR:app.session_key_name",
		"SESSION_KEY_INVALID: unknown session",
		"Basic authentication failed for user app",
		"the session token mismatched for device 7",
		"invalid token: signature mismatch",
		"Bearer token missing",
	} {
		if out := RedactErrorText(plain); out != plain {
			t.Errorf("text with no credential changed: %q became %q", plain, out)
		}
	}
	more := []struct{ in, gone, kept string }{
		{`Authorization: Bearer abcdefgh`, "abcdefgh", "Authorization: Bearer ***REDACTED***"},
		{`sent Basic dXNlcjpwYXNzd29yZA== upstream`, "dXNlcjpwYXNzd29yZA", "sent Basic ***REDACTED*** upstream"},
		{`login refused: password: letmein`, "letmein", "password: ***REDACTED***"},
		{`API_TOKEN=plainword rejected`, "plainword", "API_TOKEN=***REDACTED***"},
		{`refresh token: 9f8e7d6c5b4a rejected`, "9f8e7d6c5b4a", "token: ***REDACTED*** rejected"},
	}
	for _, c := range more {
		out := RedactErrorText(c.in)
		if strings.Contains(out, c.gone) || !strings.Contains(out, c.kept) {
			t.Errorf("RedactErrorText(%q) = %q, want %q gone and %q kept", c.in, out, c.gone, c.kept)
		}
	}
}

// BUG-233: the password of a URL was masked up to the first '/' or '@' in it, or
// not at all, so a part of it or the whole of it stayed in the text.
func TestRedactErrorTextMasksTheWholePasswordOfAURL(t *testing.T) {
	const masked = "***REDACTED***"
	for _, c := range []struct{ in, want string }{
		{`http://ana:hun@ter2@host: refused`, `http://ana:` + masked + `@host: refused`},
		{`http://ana:hun/ter2@host/x: refused`, `http://ana:` + masked + `@host/x: refused`},
		{`http://ana:h/u@n/t@er2@host refused`, `http://ana:` + masked + `@host refused`},
		{`http://ana:h?u#n/t@er2@host refused`, `http://ana:` + masked + `@host refused`},
		{`http://ana:h"u,n/t@er2@host refused`, `http://ana:` + masked + `@host refused`},
		{`redis://:hun/t@er2@valkey:6379/0: refused`, `redis://:` + masked + `@valkey:6379/0: refused`},
		{`redis://:hunter2@valkey:6379/0: refused`, `redis://:` + masked + `@valkey:6379/0: refused`},
		{`smtp://ana@corp.example:hun/t@er2@mail: refused`, `smtp://ana@corp.example:` + masked + `@mail: refused`},
		{`Get "http://ana:hun@ter2@host/x": refused`, `Get "http://ana:` + masked + `@host/x": refused`},
		{`dial "http://ana:hun@t er2@host/x" for bob@x.example`, `dial "http://ana:` + masked + `@host/x" for bob@x.example`},
		{`first http://ana:h@un@one then http://bob:t/er@two`, `first http://ana:` + masked + `@one then http://bob:` + masked + `@two`},
		// A password that starts as a port does cannot be told from a port, so
		// the text up to the last '@' goes.
		{`http://ana:12/34@host: refused`, `http://ana:` + masked + `@host: refused`},
		{`http://host:8080/users/bob@x.example: refused`, `http://host:` + masked + `@x.example: refused`},
	} {
		if got := RedactErrorText(c.in); got != c.want {
			t.Errorf("RedactErrorText(%q)\n got %q\nwant %q", c.in, got, c.want)
		} else if again := RedactErrorText(got); again != got {
			t.Errorf("a second pass changed %q to %q", got, again)
		}
	}
	// A URL in double quotes ends at its closing quote, also when the text was
	// quoted again, so an '@' after it does not make the mask longer.
	for _, c := range []struct{ in, want string }{
		{`Get "http://ana:hun@t er2@host/x": refused for bob@x.example`, `Get "http://ana:` + masked + `@host/x": refused for bob@x.example`},
		{`Get "http://ana:h\" u@n\\/t@er2@host/x\\": refused for bob@x.example`, `Get "http://ana:` + masked + `@host/x\\": refused for bob@x.example`},
		{`Get "http://host:8080/path": refused for bob@x.example`, `Get "http://host:8080/path": refused for bob@x.example`},
		{`Get "http://host:8080/path\\": refused for bob@x.example`, `Get "http://host:8080/path\\": refused for bob@x.example`},
		{`not "http://a:1/x" but "http://ana:h@u n@b" for bob@x.example`, `not "http://a:1/x" but "http://ana:` + masked + `@b" for bob@x.example`},
		// JSON with no white space after the closing quote.
		{`{"url":"http://host:8080/x","code":7,"mail":"bob@x.example"}`, `{"url":"http://host:8080/x","code":7,"mail":"bob@x.example"}`},
		{`["http://host:8080/x","bob@x.example"]`, `["http://host:8080/x","bob@x.example"]`},
		{`{"http://host:8080/x":"bob@x.example"}`, `{"http://host:8080/x":"bob@x.example"}`},
		{`[{"url":"http://host:8080/x"},"bob@x.example"]`, `[{"url":"http://host:8080/x"},"bob@x.example"]`},
		{`{"url":"http://ana:hun@t/er2@host/x","mail":"bob@x.example"}`, `{"url":"http://ana:` + masked + `@host/x","mail":"bob@x.example"}`},
		{`["http://ana:h/u n@one","http://two:80/x","http://bob:t@er@three","bob@x.example"]`, `["http://ana:` + masked + `@one","http://two:80/x","http://bob:` + masked + `@three","bob@x.example"]`},
		{`{"url":"http://host/x?to=http://ana:h/un@two","mail":"bob@x.example"}`, `{"url":"http://host/x?to=http://ana:` + masked + `@two","mail":"bob@x.example"}`},
		// The URL has no quote right before it, so its end is not known.
		{`{"msg":"see http://host:8080/x","mail":"bob@x.example"}`, `{"msg":"see http://host:` + masked + `@x.example"}`},
		// A quote in the password that nobody escaped does not end the URL.
		{`Get "http://ana:hu"n/t@host/x": refused for bob@x.example`, `Get "http://ana:` + masked + `@host/x": refused for bob@x.example`},
		{`Get "http://ana:h@u"n t"@host/x": refused for bob@x.example`, `Get "http://ana:` + masked + `@host/x": refused for bob@x.example`},
		{`Get "http://ana:h"nt://er@host/x": refused for bob@x.example`, `Get "http://ana:` + masked + `@host/x": refused for bob@x.example`},
	} {
		for again := 0; again < 4; again++ {
			if got := RedactErrorText(c.in); got != c.want {
				t.Errorf("quoted %d times more: RedactErrorText(%s)\n got %s\nwant %s", again, c.in, got, c.want)
			}
			c.in, c.want = fmt.Sprintf("answer %q", c.in), fmt.Sprintf("answer %q", c.want)
		}
	}
	// A text that was cut before the closing quote.
	for _, c := range []struct{ in, want string }{
		{`Get "http://ana:hun/t@er2@host`, `Get "http://ana:` + masked + `@host`},
		{`Get "http://ana:h\"nt://er\":2@host`, `Get "http://ana:` + masked + `@host`},
		{`Get "http://ana:hu"n/t@er2@host refused`, `Get "http://ana:` + masked + `@host refused`},
		{`["http://host:8080/x","http://ana:hun/t@er2@host`, `["http://host:8080/x","http://ana:` + masked + `@host`},
	} {
		if got := RedactErrorText(c.in); got != c.want {
			t.Errorf("RedactErrorText(%s)\n got %s\nwant %s", c.in, got, c.want)
		}
	}
	for _, plain := range []string{
		"http://host:8080/path: refused",
		"http://host:8080/path refused for bob@x.example",
		"http://host/users/bob@x.example: refused",
		`Get "http://host:8080/path" refused for bob@x.example`,
		`invalid character "x" in the name, invalid port "80a" in the file`,
	} {
		if got := RedactErrorText(plain); got != plain {
			t.Errorf("a URL with no password changed: %q became %q", plain, got)
		}
	}
}

// The error of net/url for a URL that does not parse has the URL and, for some
// reasons, a part of it once more. Both can hold a part of the password (BUG-233).
func TestRedactErrorTextMasksThePasswordInAURLParseError(t *testing.T) {
	for _, c := range []struct{ url, want string }{
		{`http://ana:hun/ter2@host`, `parse "http://ana:***REDACTED***": invalid port after host`},
		{`http://ana:hun/t#er2@host`, `parse "http://ana:***REDACTED***": invalid port after host`},
		{`http://ana:hu"n/ter2@host`, `parse "http://ana:***REDACTED***": invalid port after host`},
		{`http://ana:hun@t:er/2@host`, `parse "http://ana:***REDACTED***": invalid port after host`},
		{`http://ana:hun@ter 2@host`, `parse "http://ana:***REDACTED***": net/url: invalid userinfo`},
		{`http://ana:hu%zn@ter2@host`, `parse "http://ana:***REDACTED***": invalid URL escape`},
		{`http://ana:h@un/%zz#ter2@host`, `parse "http://ana:***REDACTED***": invalid URL escape`},
		{`http://ana:hun@t er2/x@host`, `parse "http://ana:***REDACTED***": invalid character in host name`},
		{`http://ana:h@[un]/ter2@host`, `parse "http://ana:***REDACTED***": invalid host: ParseAddr: unable to parse IP`},
		{`redis://:hun/ter2@valkey:6379/0`, `parse "redis://:***REDACTED***": invalid port after host`},
		// Go cuts the URL at the '#', so no '@' is left in these.
		{`http://ana:h[un#t/er2@host`, `parse "http://ana:***REDACTED***": invalid IP-literal`},
		{"http://ana:hun\x01#t/er2@host", `parse "http://ana:***REDACTED***": net/url: invalid control character in URL`},
		{`http://ana:h": un/#t@er2@host`, `parse "http://ana:***REDACTED***": invalid port after host`},
		{`http://ana:h@[un:ter2]/x@host`, `parse "http://ana:***REDACTED***": invalid host: ParseAddr: each colon-separated field must have at least one digit`},
		{`http://ana:h@[1:2ter]/x@host`, `parse "http://ana:***REDACTED***": invalid host: ParseAddr: unexpected character, want colon`},
		{`http://ana:/hun%zz#er@host`, `parse "http://ana:***REDACTED***": invalid URL escape`},
		{`http://ana:12/%zz#er@host`, `parse "http://ana:***REDACTED***": invalid URL escape`},
		{"http://ana:12?hun\x01/#er@host", `parse "http://ana:***REDACTED***": net/url: invalid control character in URL`},
		{`http://ana:/%"hun@host`, `parse "http://ana:***REDACTED***": invalid URL escape`},
		{`http://ana:h@[1:2"):hun]/x@host`, `parse "http://ana:***REDACTED***": invalid host: ParseAddr: unexpected character, want colon`},
		// So nothing tells a port and a path from a password here, and they go.
		{`http://host:8080/%zz`, `parse "http://host:***REDACTED***": invalid URL escape`},
		{`http://[::1]:8080/%zz`, `parse "http://[::1]:***REDACTED***": invalid URL escape`},
		{`http://[::1]/%zz`, `parse "http://[::1]/%zz": invalid URL escape`},
		{`http://host/%zz`, `parse "http://host/%zz": invalid URL escape`},
	} {
		_, err := neturl.Parse(c.url)
		if err == nil {
			t.Errorf("%q parses, so it does not test the error text", c.url)
			continue
		}
		if got := RedactErrorText(err.Error()); got != c.want {
			t.Errorf("RedactErrorText(%q)\n got %q\nwant %q", err.Error(), got, c.want)
		}
		// The same text quoted again, as an error in a JSON answer is.
		in, want := err.Error(), c.want
		for again := 1; again < 4; again++ {
			in, want = fmt.Sprintf("answer %q", in), fmt.Sprintf("answer %q", want)
			if got := RedactErrorText(in); got != want {
				t.Errorf("quoted %d times more\n got %s\nwant %s", again, got, want)
			}
		}
	}
}

// The text of an error can come from a caller (INVALID_EMAIL_FORMAT names the whole
// value), so the time must not grow with the square of its length. The text has the
// start of many URLs in double quotes and no closing quote. It is compared with a
// text of the same length and no double quotes, on the same machine: it takes about
// 2 times as long, and at least 9 times as long with a search of the rest of the
// text for each URL (measured with the race detector; without it 200 times).
func TestRedactErrorTextTakesNoLongerForURLsWithNoClosingQuote(t *testing.T) {
	timeOf := func(s string) time.Duration {
		text := strings.Repeat(s, 300_000/len(s))
		start := time.Now()
		maskURLPasswords(text)
		return time.Since(start)
	}
	var took, plain time.Duration
	for range 3 { // again when the machine was busy
		plain, took = timeOf(` http://a:b`), timeOf(`"http://a`)
		if took <= 5*plain {
			return
		}
	}
	t.Errorf("URLs with no closing quote took %v, more than 5 times the %v of a text with no double quotes", took, plain)
}

// The user name of a URL in double quotes can have a double quote that nobody
// escaped. Before a comma it reads as the end of the URL, and the comment of
// RedactErrorText says that the password stays. Escaped, it does not end the URL.
func TestRedactErrorTextWithAQuoteInTheUserName(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{`Get "http://an",a:hunter2@host/x": refused`, `Get "http://an",a:hunter2@host/x": refused`},
		{`Get "http://an\",a:hunter2@host/x": refused`, `Get "http://an\",a:***REDACTED***@host/x": refused`},
		{`Get "http://an"a:hunter2@host/x": refused`, `Get "http://an"a:***REDACTED***@host/x": refused`},
	} {
		if got := RedactErrorText(c.in); got != c.want {
			t.Errorf("RedactErrorText(%s)\n got %s\nwant %s", c.in, got, c.want)
		}
	}
}

// routeTo builds an endpoint on a bare DXAPI and runs one request through the
// real route handler. OmitServerErrorCause is left at its default, false, so
// the answer carries the cause and these tests can check its text.
func routeTo(t *testing.T, ep *DXAPIEndPoint, body string) (*httptest.ResponseRecorder, utils.JSON) {
	t.Helper()
	a := &DXAPI{NameId: "error-answer-test"}
	ep.Owner = a
	ep.Uri = "/probe"
	ep.Method = http.MethodPost
	ep.EndPointType = EndPointTypeHTTPJSON
	ep.RequestContentType = utilsHttp.RequestContentTypeApplicationJSON
	r := httptest.NewRequest(http.MethodPost, "/probe", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	a.routeHandler(rec, r, ep)
	return rec, decodeBody(t, rec)
}

func wantErrorAnswer(t *testing.T, rec *httptest.ResponseRecorder, body utils.JSON, status int, reason string, causeHas string) {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("status = %d, want %d: %v", rec.Code, status, body)
	}
	if body["reason"] != reason {
		t.Fatalf("reason = %v, want %s", body["reason"], reason)
	}
	if body["status_code"] != float64(status) {
		t.Fatalf("status_code = %v, want %d", body["status_code"], status)
	}
	for _, k := range []string{"error", "operation", "cause", "next", "reason_message", "error_log_ref"} {
		if s, _ := body[k].(string); s == "" {
			t.Fatalf("answer has no %q: %v", k, body)
		}
	}
	if !strings.Contains(body["cause"].(string), causeHas) {
		t.Fatalf("cause = %q, want it to carry %q", body["cause"], causeHas)
	}
	if body["error"] != body["reason_message"] {
		t.Fatalf("reason_message should repeat error: %v", body)
	}
}

func TestMiddlewareErrorNamesTheCause(t *testing.T) {
	ep := &DXAPIEndPoint{
		Middlewares: []DXAPIEndPointExecuteFunc{
			func(*DXAPIEndPointRequest) error { return nil },
			func(*DXAPIEndPointRequest) error { return fmt.Errorf("SESSION_NOT_FOUND: no session for the token") },
		},
		OnExecute: func(*DXAPIEndPointRequest) error { t.Fatal("OnExecute ran after a middleware refused"); return nil },
	}
	rec, body := routeTo(t, ep, `{}`)
	wantErrorAnswer(t, rec, body, http.StatusBadRequest, "MIDDLEWARE_ERROR", "SESSION_NOT_FOUND: no session for the token")
	if op := body["operation"].(string); !strings.Contains(op, "middleware 2 of 2") || !strings.Contains(op, "POST /probe") {
		t.Fatalf("operation = %q, want it to name the middleware and the endpoint", op)
	}
}

func TestMiddlewareAPIErrorKeepsItsStatus(t *testing.T) {
	ep := &DXAPIEndPoint{
		Middlewares: []DXAPIEndPointExecuteFunc{
			func(*DXAPIEndPointRequest) error {
				return NewAPIError(http.StatusUnauthorized, "SESSION_EXPIRED", "checking the session", fmt.Errorf("session expired at 10:00"), "log in again")
			},
		},
	}
	rec, body := routeTo(t, ep, `{}`)
	wantErrorAnswer(t, rec, body, http.StatusUnauthorized, "SESSION_EXPIRED", "session expired at 10:00")
	if body["next"] != "log in again" || body["operation"] != "checking the session" {
		t.Fatalf("the API error's own operation and next should be answered: %v", body)
	}
}

func TestExecuteErrorNamesTheCause(t *testing.T) {
	ep := &DXAPIEndPoint{
		OnExecute: func(*DXAPIEndPointRequest) error {
			return fmt.Errorf("INSERT INTO client: dial tcp 10.0.0.5:5432 (dsn password=hunter2): connection refused")
		},
	}
	rec, body := routeTo(t, ep, `{}`)
	wantErrorAnswer(t, rec, body, http.StatusInternalServerError, "INTERNAL_SERVER_ERROR", "connection refused")
	if strings.Contains(rec.Body.String(), "hunter2") {
		t.Fatalf("a credential in the cause reached the answer: %s", rec.Body.String())
	}
}

func TestExecuteAPIErrorAnswersItsStatus(t *testing.T) {
	ep := &DXAPIEndPoint{
		OnExecute: func(*DXAPIEndPointRequest) error {
			return fmt.Errorf("handler: %w", NewAPIError(http.StatusNotFound, "CONFIG_NOT_REGISTERED", "sending the message", fmt.Errorf("no config named %q", "fcm-main"), "register it with POST /config"))
		},
	}
	rec, body := routeTo(t, ep, `{}`)
	if rec.Code != http.StatusNotFound || body["reason"] != "CONFIG_NOT_REGISTERED" || body["next"] != "register it with POST /config" {
		t.Fatalf("answer = %d %v", rec.Code, body)
	}
	if _, ok := body["error_log_ref"]; ok {
		t.Fatalf("a 4xx is logged at Warn and has no error_log_ref: %v", body)
	}
}

func TestPanicNamesThePanic(t *testing.T) {
	ep := &DXAPIEndPoint{
		OnExecute: func(*DXAPIEndPointRequest) error { panic("index out of range [3] with length 2") },
	}
	rec, body := routeTo(t, ep, `{}`)
	wantErrorAnswer(t, rec, body, http.StatusInternalServerError, "INTERNAL_SERVER_ERROR", "index out of range [3] with length 2")
}

func TestPreprocessErrorNamesTheCause(t *testing.T) {
	rec, body := routeTo(t, &DXAPIEndPoint{OnExecute: func(*DXAPIEndPointRequest) error { return nil }}, `{"password":"hunter2",`)
	if rec.Code < 400 {
		t.Fatalf("a broken body was accepted: %d %v", rec.Code, body)
	}
	if strings.Contains(rec.Body.String(), "hunter2") {
		t.Fatalf("the request body was echoed in the answer: %s", rec.Body.String())
	}
	if c, _ := body["cause"].(string); !strings.Contains(c, "REQUEST_BODY_CANT_BE_PARSED_AS_JSON") {
		t.Fatalf("the cause does not say the body is not JSON: %v", body)
	}
	for _, k := range []string{"error", "operation", "next"} {
		if s, _ := body[k].(string); s == "" {
			t.Fatalf("answer has no %q: %v", k, body)
		}
	}
}

func TestOmitServerErrorCauseWithholdsOnly5xx(t *testing.T) {
	newRequest := func() (*DXAPIEndPointRequest, *httptest.ResponseRecorder) {
		r := httptest.NewRequest(http.MethodPost, "/probe", strings.NewReader(`{}`))
		r.Header.Set("Content-Type", "application/json")
		return newPreProcessContext(r, &DXAPIEndPoint{
			Owner:              &DXAPI{OmitServerErrorCause: true},
			Uri:                "/probe",
			Method:             http.MethodPost,
			EndPointType:       EndPointTypeHTTPJSON,
			RequestContentType: utilsHttp.RequestContentTypeApplicationJSON,
		})
	}

	aepr, rec := newRequest()
	aepr.WriteResponseAsInternalServerError("EXECUTE_ERROR", fmt.Errorf("pq: relation member does not exist"))
	body := decodeBody(t, rec)
	if strings.Contains(rec.Body.String(), "relation") {
		t.Fatalf("the 5xx answer carries the driver text: %s", rec.Body.String())
	}
	for _, k := range []string{"operation", "next", "error_log_ref"} {
		if s, _ := body[k].(string); s == "" {
			t.Fatalf("a withheld answer should still carry %q: %v", k, body)
		}
	}
	if c, _ := body["cause"].(string); !strings.Contains(c, "withheld") || !strings.Contains(c, body["error_log_ref"].(string)) {
		t.Fatalf("cause should say it was withheld and where it is logged: %v", body)
	}

	aepr, rec = newRequest()
	aepr.WriteResponseAsAPIError(http.StatusConflict, "registering the client", fmt.Errorf("nameid %q is taken", "app-1"), "choose another nameid")
	if !strings.Contains(rec.Body.String(), "is taken") {
		t.Fatalf("a 4xx answer should keep its cause: %s", rec.Body.String())
	}
}

type fakeDBError struct{ cause error }

func (e *fakeDBError) Error() string {
	return "DB_UPDATE_ERROR table=member data=set={full_name=Ana Putri} where={id=7}: " + e.cause.Error()
}
func (e *fakeDBError) Unwrap() error              { return e.cause }
func (e *fakeDBError) DBOperation() string        { return "UPDATE" }
func (e *fakeDBError) DBTableName() string        { return "member" }
func (e *fakeDBError) DBMaskedDataString() string { return "set={full_name=Ana Putri} where={id=7}" }

func TestResponseCauseLeavesRowValuesInTheLog(t *testing.T) {
	err := fmt.Errorf("saving the profile: %w", &fakeDBError{cause: fmt.Errorf("pq: deadlock detected")})
	got := responseCause(err)
	want := "saving the profile: DB_UPDATE_ERROR table=member: pq: deadlock detected"
	if got != want {
		t.Fatalf("responseCause = %q, want %q", got, want)
	}
	if got := responseCause(fmt.Errorf("DB_QUERY_ERROR data={email=a@b.c}: timeout")); strings.Contains(got, "a@b.c") {
		t.Fatalf("a data block outside a DB error reached the cause: %q", got)
	}
}

func TestAPIErrorBodyLeavesRowValuesInTheLog(t *testing.T) {
	body := NewAPIError(http.StatusConflict, "", "saving the profile", &fakeDBError{cause: fmt.Errorf("pq: deadlock detected")}, "retry").ResponseBody()
	if c := body["cause"].(string); strings.Contains(c, "Ana Putri") || !strings.Contains(c, "deadlock") {
		t.Fatalf("cause = %q", c)
	}
}

// helperRequest is a request on an endpoint of an API with the given
// omit-server-error-cause setting, for the older answer helpers.
func helperRequest(omit bool) (*DXAPIEndPointRequest, *httptest.ResponseRecorder) {
	r := httptest.NewRequest(http.MethodPost, "/probe", strings.NewReader(`{}`))
	r.Header.Set("Content-Type", "application/json")
	return newPreProcessContext(r, &DXAPIEndPoint{
		Owner:              &DXAPI{OmitServerErrorCause: omit},
		Uri:                "/probe",
		Method:             http.MethodPost,
		EndPointType:       EndPointTypeHTTPJSON,
		RequestContentType: utilsHttp.RequestContentTypeApplicationJSON,
	})
}

// The older helpers answer through the same path as the route handler: no
// member of the body carries a masked credential or a DB error's row values,
// and with omit-server-error-cause a 5xx carries none of the error text.
func TestHelperAnswersMaskAndWithhold(t *testing.T) {
	dbErr := fmt.Errorf("saving the profile (password=hunter2): %w", &fakeDBError{cause: fmt.Errorf("pq: deadlock detected")})
	helpers := map[string]func(*DXAPIEndPointRequest, int){
		"WriteResponseAsError": func(a *DXAPIEndPointRequest, status int) { a.WriteResponseAsError(status, dbErr) },
		"WriteResponseAndLogAsError": func(a *DXAPIEndPointRequest, status int) {
			a.WriteResponseAndLogAsError(status, "", dbErr)
		},
		"WriteResponseAndNewErrorf": func(a *DXAPIEndPointRequest, status int) {
			_ = a.WriteResponseAndNewErrorf(status, "", "%s", dbErr.Error())
		},
		// The error text passed as the code, which then becomes reason.
		"WriteResponseAndNewErrorf with the text as code": func(a *DXAPIEndPointRequest, status int) {
			_ = a.WriteResponseAndNewErrorf(status, dbErr.Error(), "")
		},
	}
	for name, write := range helpers {
		aepr, rec := helperRequest(false)
		write(aepr, http.StatusBadGateway)
		raw := rec.Body.String()
		for _, secret := range []string{"hunter2", "Ana Putri"} {
			if strings.Contains(raw, secret) {
				t.Errorf("%s: the answer carries %q: %s", name, secret, raw)
			}
		}
		if !strings.Contains(decodeBody(t, rec)["cause"].(string), "deadlock detected") {
			t.Errorf("%s: the cause lost the driver error: %s", name, raw)
		}

		aepr, rec = helperRequest(true)
		write(aepr, http.StatusBadGateway)
		raw = rec.Body.String()
		for _, text := range []string{"deadlock", "saving the profile", "member"} {
			if strings.Contains(raw, text) {
				t.Errorf("%s: with omit-server-error-cause the 5xx answer carries %q: %s", name, text, raw)
			}
		}
		body := decodeBody(t, rec)
		if c, _ := body["cause"].(string); !strings.Contains(c, "withheld") {
			t.Errorf("%s: cause should say it was withheld: %v", name, body)
		}

		aepr, rec = helperRequest(true)
		write(aepr, http.StatusBadRequest)
		if !strings.Contains(rec.Body.String(), "deadlock detected") {
			t.Errorf("%s: a 4xx answer should keep its cause with omit-server-error-cause: %s", name, rec.Body.String())
		}
	}
}

// A bare code is not error text: with omit-server-error-cause on, the status
// text a helper defaults reason to and dxlib's own upper snake case causes
// answer exactly as with the switch off.
func TestHelperBareCodesSurviveOmit(t *testing.T) {
	for _, omit := range []bool{false, true} {
		aepr, rec := helperRequest(omit)
		_ = aepr.WriteResponseAndNewErrorf(http.StatusInternalServerError, "", "CANNOT_GET_ID_FROM_ROW")
		body := decodeBody(t, rec)
		if body["reason"] != "INTERNAL SERVER ERROR" || body["cause"] != "CANNOT_GET_ID_FROM_ROW" {
			t.Errorf("omit=%v: reason %q cause %q, want INTERNAL SERVER ERROR and CANNOT_GET_ID_FROM_ROW", omit, body["reason"], body["cause"])
		}

		aepr, rec = helperRequest(omit)
		aepr.WriteResponseAndLogAsError(http.StatusBadGateway, "", fmt.Errorf("dial tcp 10.0.0.5:443: connection refused"))
		body = decodeBody(t, rec)
		if body["reason"] != "BAD GATEWAY" {
			t.Errorf("omit=%v: reason %q, want BAD GATEWAY", omit, body["reason"])
		}
	}
}

// The helpers that log at Error give the answer that log line's error_log_ref,
// and a withheld cause names it; WriteResponseAsError logs nothing and has none.
func TestHelperAnswersCarryTheLogRef(t *testing.T) {
	aepr, rec := helperRequest(true)
	aepr.WriteResponseAndLogAsError(http.StatusInternalServerError, "", fmt.Errorf("pq: deadlock detected"))
	body := decodeBody(t, rec)
	ref, _ := body["error_log_ref"].(string)
	if ref == "" {
		t.Fatalf("no error_log_ref: %v", body)
	}
	if c, _ := body["cause"].(string); !strings.Contains(c, "withheld") || !strings.HasSuffix(c, "entry "+ref) {
		t.Errorf("the withheld cause does not name the log entry %q: %q", ref, c)
	}

	aepr, rec = helperRequest(true)
	aepr.WriteResponseAsError(http.StatusInternalServerError, fmt.Errorf("pq: deadlock detected"))
	if _, ok := decodeBody(t, rec)["error_log_ref"]; ok {
		t.Errorf("WriteResponseAsError logs nothing but answers an error_log_ref: %s", rec.Body.String())
	}
}

// A DXAPIError returned from a handler is logged with the whole chain: the
// wrapper's text and the DB context, not only the DXAPIError's own text.
func TestExecuteAPIErrorLogsTheWholeChain(t *testing.T) {
	logged := captureLog(t)
	ep := &DXAPIEndPoint{
		OnExecute: func(*DXAPIEndPointRequest) error {
			return fmt.Errorf("handler wrapper: %w", NewAPIError(http.StatusServiceUnavailable, "", "saving the profile",
				&fakeDBError{cause: fmt.Errorf("pq: deadlock detected")}, "retry"))
		},
	}
	rec, _ := routeTo(t, ep, `{}`)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d", rec.Code)
	}
	log := logged.String()
	for _, want := range []string{"handler wrapper", "DB_CONTEXT: UPDATE table=member"} {
		if !strings.Contains(log, want) {
			t.Errorf("the log lacks %q: %s", want, log)
		}
	}
}
