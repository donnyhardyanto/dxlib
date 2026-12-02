package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	dxlibTypes "github.com/donnyhardyanto/dxlib/types"
	utilsHttp "github.com/donnyhardyanto/dxlib/utils/http"
)

// BUG-004: a POST to an operation that declares no request body fell to the
// "content-type is not supported yet" arm and was refused with 422.
func noBodyEndPoint(params ...DXAPIEndPointParameter) *DXAPIEndPoint {
	return &DXAPIEndPoint{
		Method:             http.MethodPost,
		Uri:                "/v1/session/refresh",
		EndPointType:       EndPointTypeHTTPJSON,
		RequestContentType: utilsHttp.RequestContentTypeNone,
		Parameters:         params,
	}
}

func TestPostWithoutDeclaredBodyAcceptsNoBodyAndEmptyObject(t *testing.T) {
	for _, tc := range []struct {
		name, body, contentType string
	}{
		{"nothing", "", ""},
		{"nothing with a JSON content type", "", "application/json"},
		{"empty object", "{}", "application/json"},
		{"empty object with white space", " {\n } \n", "application/json"},
		{"white space only", "  \n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/v1/session/refresh", strings.NewReader(tc.body))
			if tc.contentType != "" {
				r.Header.Set("Content-Type", tc.contentType)
			}
			aepr, rec := newPreProcessContext(r, noBodyEndPoint())
			if err := aepr.PreProcessRequest(); err != nil {
				t.Fatalf("refused: %v (status %d, body %s)", err, rec.Code, rec.Body.String())
			}
			if aepr.ResponseHeaderSent {
				t.Fatalf("an answer was written before the handler ran: %d %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestPostWithoutDeclaredBodyRefusesABody(t *testing.T) {
	for _, body := range []string{`{"a":1}`, `[]`, `null`, `x`} {
		r := httptest.NewRequest(http.MethodPost, "/v1/session/refresh", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		aepr, rec := newPreProcessContext(r, noBodyEndPoint())
		err := aepr.PreProcessRequest()
		if err == nil {
			t.Fatalf("body %q accepted", body)
		}
		if rec.Code != http.StatusUnprocessableEntity || !strings.Contains(err.Error(), "REQUEST_BODY_NOT_DECLARED") {
			t.Fatalf("body %q: status %d, err %v", body, rec.Code, err)
		}
	}
}

func TestPostWithoutDeclaredBodyStillHonoursTheCap(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/v1/session/refresh", strings.NewReader(strings.Repeat(" ", 64)))
	r.ContentLength = -1
	ep := noBodyEndPoint()
	ep.RequestMaxContentLength = 8
	aepr, rec := newPreProcessContext(r, ep)
	if err := aepr.PreProcessRequest(); err == nil || rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status %d, err %v", rec.Code, err)
	}
}

func TestPostWithoutDeclaredBodyChecksMandatoryXVarParameters(t *testing.T) {
	param := DXAPIEndPointParameter{NameId: "device_id", Type: dxlibTypes.APIParameterTypeString, IsMustExist: true}

	r := httptest.NewRequest(http.MethodPost, "/v1/session/refresh", nil)
	aepr, rec := newPreProcessContext(r, noBodyEndPoint(param))
	if err := aepr.PreProcessRequest(); err == nil || !strings.Contains(err.Error(), "MANDATORY_PARAMETER_NOT_EXIST:device_id") {
		t.Fatalf("missing mandatory X-Var accepted: status %d, err %v", rec.Code, err)
	}

	r = httptest.NewRequest(http.MethodPost, "/v1/session/refresh", strings.NewReader("{}"))
	r.Header.Set("X-Var", `{"device_id":"d-1"}`)
	aepr, rec = newPreProcessContext(r, noBodyEndPoint(param))
	if err := aepr.PreProcessRequest(); err != nil {
		t.Fatalf("refused: %v (status %d)", err, rec.Code)
	}
	if _, v, err := aepr.GetParameterValueAsString("device_id"); err != nil || v != "d-1" {
		t.Fatalf("device_id = %q, %v", v, err)
	}
}

// BUG-005: PreProcessRequest replaced LocalData with a new map, so what
// OnBeforePreProcessRequest stored there was gone before the middlewares ran.
func TestLocalDataSetBeforeTheBodyIsReadSurvives(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/v1/things", strings.NewReader(`{"name":"a"}`))
	r.Header.Set("Content-Type", "application/json")
	aepr, rec := newPreProcessContext(r, &DXAPIEndPoint{
		Method:             http.MethodPost,
		EndPointType:       EndPointTypeHTTPJSON,
		RequestContentType: utilsHttp.RequestContentTypeApplicationJSON,
		Parameters:         []DXAPIEndPointParameter{{NameId: "name", Type: dxlibTypes.APIParameterTypeString}},
	})
	aepr.LocalData = map[string]any{"tenant": "t-1"}
	if err := aepr.PreProcessRequest(); err != nil {
		t.Fatalf("refused: %v (status %d)", err, rec.Code)
	}
	if aepr.LocalData["tenant"] != "t-1" {
		t.Fatalf("LocalData = %v", aepr.LocalData)
	}

	// A request built without NewEndPointRequest still gets a map to write to.
	r = httptest.NewRequest(http.MethodGet, "/v1/things", nil)
	aepr, _ = newPreProcessContext(r, &DXAPIEndPoint{Method: http.MethodGet, EndPointType: EndPointTypeHTTPJSON})
	if err := aepr.PreProcessRequest(); err != nil {
		t.Fatal(err)
	}
	if aepr.LocalData == nil {
		t.Fatal("LocalData is nil")
	}
}
