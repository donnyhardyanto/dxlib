package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	dxlibTypes "github.com/donnyhardyanto/dxlib/types"
	"github.com/donnyhardyanto/dxlib/utils"
)

// auditStatusTo sends the status of each finished request to ch.
func auditStatusTo(ch chan<- int) DXAuditLogHandler {
	return func(_ context.Context, id int64, e *DXAPIAuditLogEntry) (int64, error) {
		ch <- e.StatusCode
		return id, nil
	}
}

// A refusal goes to the log and back to the caller. Most masked the value of a
// secret parameter; these wrote it as it was sent.
func TestARefusalNeverShowsTheValueOfASecretParameter(t *testing.T) {
	const secret = "hunter2' OR 1=1 --"
	for parameterType, value := range map[dxlibTypes.APIParameterType]any{
		dxlibTypes.APIParameterTypeProtectedString:         secret,
		dxlibTypes.APIParameterTypeProtectedNonEmptyString: secret,
		dxlibTypes.APIParameterTypeProtectedSQLString:      secret + "; DROP TABLE x",
		dxlibTypes.APIParameterTypeEmail:                   secret,
		dxlibTypes.APIParameterTypePhoneNumber:             secret,
		dxlibTypes.APIParameterTypeNPWP:                    secret,
		dxlibTypes.APIParameterTypeInt64:                   secret,
		dxlibTypes.APIParameterTypeInt32:                   secret,
		dxlibTypes.APIParameterTypeMoney:                   secret,
		dxlibTypes.APIParameterTypeISO8601:                 secret,
		dxlibTypes.APIParameterTypeDate:                    secret,
		dxlibTypes.APIParameterTypeTime:                    secret,
		dxlibTypes.APIParameterTypeJSON:                    secret,
		dxlibTypes.APIParameterTypeArrayJSONTemplate:       []any{secret},
		dxlibTypes.APIParameterTypeArrayInt64:              []any{secret},
	} {
		t.Run(string(parameterType), func(t *testing.T) {
			logged := captureLogAt(t, slog.LevelDebug)
			refusal := func(name string) string {
				aepr := &DXAPIEndPointRequest{}
				p := &DXAPIEndPointRequestParameterValue{Owner: aepr, Metadata: DXAPIEndPointParameter{NameId: name, Type: parameterType}}
				err := p.SetRawValue(value, name)
				if err == nil {
					err = p.Validate()
				}
				if err == nil {
					t.Fatalf("%v was accepted", value)
				}
				return err.Error()
			}
			if text := refusal("password"); strings.Contains(text, "hunter2") {
				t.Errorf("the refusal shows the value: %s", text)
			}
			if lines := logged.lines("hunter2"); len(lines) > 0 {
				t.Errorf("the log shows the value: %v", lines)
			}
			if text := refusal("remark"); !strings.Contains(text, "hunter2") {
				t.Errorf("the refusal of a parameter that is no secret lost its value: %s", text)
			}
		})
	}
}

// The Debug lines of an outbound call wrote the query, the request body and
// the response body as they were.
func TestAnOutboundCallIsLoggedMasked(t *testing.T) {
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":"OK","access_token":"answersecret"}`))
	}))
	defer downstream.Close()
	logged := captureLogAt(t, slog.LevelDebug)

	parameters := utils.JSON{"user": "ana", "password": "asksecret"}
	calls := map[string]func(aepr *DXAPIEndPointRequest) (string, error){
		"HTTPClient GET": func(aepr *DXAPIEndPointRequest) (string, error) {
			_, r, err := aepr.HTTPClient(http.MethodGet, downstream.URL, parameters, nil)
			return fmt.Sprint(r["access_token"]), err
		},
		"HTTPClient2 POST": func(aepr *DXAPIEndPointRequest) (string, error) {
			_, r, err := aepr.HTTPClient2(http.MethodPost, downstream.URL, parameters, nil)
			return fmt.Sprint(r["access_token"]), err
		},
		"HTTPClientDoBodyAsJSONString": func(aepr *DXAPIEndPointRequest) (string, error) {
			_, err := aepr.HTTPClientDoBodyAsJSONString(http.MethodPost, downstream.URL, `{"user":"ana","password":"asksecret"}`, nil)
			return "answersecret", err
		},
	}
	for name, call := range calls {
		aepr, _ := proxyRequest(t)
		got, err := call(aepr)
		if err != nil || got != "answersecret" {
			t.Errorf("%s: the caller got %q, %v; want the answer unmasked", name, got, err)
		}
	}
	for _, s := range []string{"asksecret", "answersecret"} {
		if lines := logged.lines(s); len(lines) > 0 {
			t.Errorf("%d log lines show %s, the first: %s", len(lines), s, lines[0])
		}
	}
	if len(logged.lines("ana")) == 0 {
		t.Error("the log lost the fields that are no secret")
	}

	aepr, _ := proxyRequest(t)
	if _, err := aepr.HTTPClientDo(http.MethodGet, "http://127.0.0.1:1/x", parameters, nil); err == nil {
		t.Fatal("a call to a closed port succeeded")
	}
	if lines := logged.lines("asksecret"); len(lines) > 0 {
		t.Errorf("the failed call shows the query: %s", lines[0])
	}
}

// Go writes the URL quoted in the error of a call, so one with a quote mark or a
// control character is not in the text as it was given.
func TestAFailedOutboundCallNeverShowsASecretOfItsURL(t *testing.T) {
	logged := captureLogAt(t, slog.LevelDebug)
	for _, url := range []string{
		"http://127.0.0.1:1/x?user=ana&password=hunter2",
		"http://127.0.0.1:1/x?user=ana&password=hunter2\"q",
		"http://127.0.0.1:1/x?user=ana&password=hunter2\x7f",
		"http://ana:hunter2@127.0.0.1:1/x\x7f",
	} {
		for name, call := range map[string]func(aepr *DXAPIEndPointRequest) error{
			"HTTPClientDo": func(aepr *DXAPIEndPointRequest) error {
				_, err := aepr.HTTPClientDo(http.MethodPost, url, nil, nil)
				return err
			},
			"HTTPClientDoBodyAsJSONString": func(aepr *DXAPIEndPointRequest) error {
				_, err := aepr.HTTPClientDoBodyAsJSONString(http.MethodPost, url, "{}", nil)
				return err
			},
		} {
			aepr, recorder := proxyRequest(t)
			err := call(aepr)
			if err == nil {
				t.Fatalf("%s %q succeeded", name, url)
			}
			if strings.Contains(err.Error(), "hunter2") || strings.Contains(recorder.Body.String(), "hunter2") {
				t.Errorf("%s %q shows the password: error %v, answer %s", name, url, err, recorder.Body.String())
			}
			if !strings.Contains(err.Error(), "127.0.0.1:1/x") {
				t.Errorf("%s %q: the error lost the address: %v", name, url, err)
			}
		}
	}
	if lines := logged.lines("hunter2"); len(lines) > 0 {
		t.Errorf("%d log lines show the password, the first: %s", len(lines), lines[0])
	}
}

// A JSON text outside an object has no field name to mask it by.
func TestRequestDumpLeavesOutABareJSONValue(t *testing.T) {
	for _, body := range []string{`"hunter2"`, `["hunter2"]`, `[["hunter2"],{"name":"ana"}]`} {
		dump := dumpOf(t, http.MethodPost, "/x", "application/json", body)
		if strings.Contains(dump, "hunter2") {
			t.Errorf("the dump of %s shows the text:\n%s", body, dump)
		}
		if strings.Contains(body, "ana") && !strings.Contains(dump, `"name":"ana"`) {
			t.Errorf("the dump of %s lost the object:\n%s", body, dump)
		}
	}
}

// A mandatory parameter without a value was answered with 422, and the getter
// told the handler that all was well, so the handler went on.
func TestAGetterReturnsTheErrorOfAMissingMandatoryParameter(t *testing.T) {
	for name, get := range map[string]func(aepr *DXAPIEndPointRequest) error{
		"string":              func(a *DXAPIEndPointRequest) error { _, _, err := a.GetParameterValueAsString("k"); return err },
		"string with default": func(a *DXAPIEndPointRequest) error { _, _, err := a.GetParameterValueAsString("k", "d"); return err },
		"nullable string":     func(a *DXAPIEndPointRequest) error { _, _, err := a.GetParameterValueAsNullableString("k"); return err },
		"nullable string, nil": func(a *DXAPIEndPointRequest) error {
			_, _, err := a.GetParameterValueAsNullableString("k", nil)
			return err
		},
		"nullable int64": func(a *DXAPIEndPointRequest) error { _, _, err := a.GetParameterValueAsNullableInt64("k"); return err },
		"nullable int64 default": func(a *DXAPIEndPointRequest) error {
			_, _, err := a.GetParameterValueAsNullableInt64("k", int64(1))
			return err
		},
		"bool with default": func(a *DXAPIEndPointRequest) error { _, _, err := a.GetParameterValueAsBool("k", true); return err },
	} {
		aepr, recorder := proxyRequest(t)
		aepr.ParameterValues = map[string]*DXAPIEndPointRequestParameterValue{
			"k": {Owner: aepr, Metadata: DXAPIEndPointParameter{NameId: "k", IsMustExist: true}}}
		if err := get(aepr); err == nil || recorder.Code != http.StatusUnprocessableEntity {
			t.Errorf("%s: error %v, status %d; want an error and 422", name, err, recorder.Code)
		}
	}
}

// The message of a default of the wrong type showed the empty result of the
// type check, so the developer did not see which default was wrong.
func TestAGetterNamesTheDefaultOfTheWrongType(t *testing.T) {
	for name, get := range map[string]func(aepr *DXAPIEndPointRequest) error{
		"string": func(a *DXAPIEndPointRequest) error { _, _, err := a.GetParameterValueAsString("k", 4711); return err },
		"nullable string": func(a *DXAPIEndPointRequest) error {
			_, _, err := a.GetParameterValueAsNullableString("k", 4711)
			return err
		},
		"nullable int64": func(a *DXAPIEndPointRequest) error {
			_, _, err := a.GetParameterValueAsNullableInt64("k", 4711)
			return err
		},
		"nullable int32": func(a *DXAPIEndPointRequest) error {
			_, _, err := a.GetParameterValueAsNullableInt32("k", 4711)
			return err
		},
	} {
		aepr, _ := proxyRequest(t)
		if err := get(aepr); err == nil || !strings.Contains(err.Error(), "k=4711") {
			t.Errorf("%s: error %v, want one that shows k=4711", name, err)
		}
	}
}

// A whole number in a map of texts was written with an exponent from 1e+06 up.
func TestMapStringStringKeepsTheDigitsOfANumber(t *testing.T) {
	p := &DXAPIEndPointRequestParameterValue{Owner: &DXAPIEndPointRequest{}, Metadata: DXAPIEndPointParameter{NameId: "m", Type: dxlibTypes.APIParameterTypeMapStringString}}
	if err := p.SetRawValue(map[string]any{"id": float64(12345678), "ratio": 0.5, "on": true}, "m"); err != nil {
		t.Fatal(err)
	}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(p.Value); got != "map[id:12345678 on:true ratio:0.5]" {
		t.Errorf("value = %s", got)
	}
}
