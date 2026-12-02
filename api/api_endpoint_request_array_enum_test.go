package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	dxlibTypes "github.com/donnyhardyanto/dxlib/types"
	utilsHttp "github.com/donnyhardyanto/dxlib/utils/http"
)

// BUG-006: an array parameter whose items have an enum was not checked item
// by item. A document's items.enum was dropped by the reader, and an Enum
// declared in Go on an array type was compared with the whole array's
// formatted text, which no scalar member ever matches.

func arrayEnumPreProcess(t *testing.T, params []DXAPIEndPointParameter, body string) (error, *httptest.ResponseRecorder, *DXAPIEndPointRequest) {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, "/v1/report", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	aepr, rec := newPreProcessContext(r, &DXAPIEndPoint{
		Method:             http.MethodPost,
		Uri:                "/v1/report",
		EndPointType:       EndPointTypeHTTPJSON,
		RequestContentType: utilsHttp.RequestContentTypeApplicationJSON,
		Parameters:         params,
	})
	return aepr.PreProcessRequest(), rec, aepr
}

func TestArrayItemsAreCheckedAgainstTheEnum(t *testing.T) {
	params := []DXAPIEndPointParameter{
		{NameId: "severities", Type: dxlibTypes.APIParameterTypeArrayString, Enum: []any{"low", "high"}},
		{NameId: "codes", Type: dxlibTypes.APIParameterTypeArrayInt64, Enum: []any{10, 20}},
		{NameId: "any_items", Type: dxlibTypes.APIParameterTypeArray, Enum: []any{"x", "y"}},
	}

	err, rec, aepr := arrayEnumPreProcess(t, params, `{"severities":["low","HIGH"],"codes":[20,10,20],"any_items":["y"]}`)
	if err != nil {
		t.Fatalf("members refused: %v (status %d)", err, rec.Code)
	}
	if _, v, err := aepr.GetParameterValueAsStrings("severities"); err != nil || len(v) != 2 {
		t.Fatalf("severities = %v, %v", v, err)
	}

	err, _, _ = arrayEnumPreProcess(t, params, `{"severities":[],"codes":[]}`)
	if err != nil {
		t.Fatalf("empty arrays refused: %v", err)
	}

	for body, want := range map[string]string{
		`{"severities":["low","urgent"]}`: "INVALID_ENUM_VALUE:severities[1]=urgent",
		`{"codes":[10,30]}`:               "INVALID_ENUM_VALUE:codes[1]=30",
		`{"any_items":["x","z"]}`:         "INVALID_ENUM_VALUE:any_items[1]=z",
	} {
		err, rec, _ := arrayEnumPreProcess(t, params, body)
		if err == nil || rec.Code != http.StatusUnprocessableEntity || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: status %d, err %v, want %s", body, rec.Code, err, want)
		}
	}
}

func TestDocumentItemsEnumIsBoundAndEnforced(t *testing.T) {
	a := openAPITestAPI(t, "openapi-items-enum")
	doc := openAPIMustRead(t, `openapi: 3.1.0
info: {title: a, version: '1'}
paths:
  /v1/report:
    post:
      operationId: report
      requestBody:
        content:
          application/json:
            schema:
              type: object
              properties:
                severities: {type: array, items: {type: string, enum: [low, high]}}
                codes: {type: array, items: {type: integer, format: int64, enum: [10, 20]}}
`)
	a.RegisterHandler("report", noop)
	if err := a.BindOpenAPI(doc); err != nil {
		t.Fatal(err)
	}
	var params []DXAPIEndPointParameter
	for _, ep := range a.EndPoints {
		if ep.Uri == "/v1/report" {
			params = ep.Parameters
		}
	}
	if len(params) != 2 || len(params[0].Enum) != 2 || len(params[1].Enum) != 2 {
		t.Fatalf("items.enum not carried onto the parameters: %+v", params)
	}
	if err, _, _ := arrayEnumPreProcess(t, params, `{"severities":["high"],"codes":[10]}`); err != nil {
		t.Fatalf("members refused: %v", err)
	}
	if err, _, _ := arrayEnumPreProcess(t, params, `{"severities":["high","none"]}`); err == nil {
		t.Fatal("an item outside items.enum was accepted")
	}

	// The emitted document says items.enum, not enum on the array.
	out, err := a.OpenAPIDocument()
	if err != nil {
		t.Fatal(err)
	}
	item, ok := out.Paths.Get("/v1/report")
	if !ok {
		t.Fatal("/v1/report not emitted")
	}
	op := item.Post
	mt, _ := op.RequestBody.Content.Get("application/json")
	sev, _ := mt.Schema.Properties.Get("severities")
	if len(sev.Enum) != 0 || sev.Items == nil || len(sev.Items.Enum) != 2 {
		t.Fatalf("severities emitted as enum=%v items=%+v", sev.Enum, sev.Items)
	}
}

func TestDocumentEnumOnTheArrayItselfIsRefused(t *testing.T) {
	a := openAPITestAPI(t, "openapi-array-level-enum")
	doc := openAPIMustRead(t, "openapi: 3.1.0\ninfo: {title: a, version: '1'}\npaths:\n  /x:\n    get:\n      operationId: x\n      parameters:\n        - {name: q, in: query, schema: {type: array, items: {type: string}, enum: [a, b]}}\n")
	a.RegisterHandler("x", noop)
	err := a.BindOpenAPI(doc)
	if err == nil || !strings.Contains(err.Error(), "enum:ON_array") || !strings.Contains(err.Error(), "DECLARE_IT_ON_items") {
		t.Fatalf("err = %v", err)
	}
}
