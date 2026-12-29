package tables

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-206: a filter, search column or sort order the table does not accept is a
// fault of the client. The list and download handlers returned a plain error,
// which the route handler answers with 500.
func TestAWrongListRequestHasTheStatusOfTheClient(t *testing.T) {
	raw := func(r DXRawTable) DXRawTable {
		r.SearchTextFieldNames = []string{"name"}
		r.OrderByFieldNames = []string{"id", "name"}
		r.FilterableFieldNames = []string{"name", "is_deleted"}
		return r
	}
	handlers := map[string]func(r DXRawTable, a *api.DXAPIEndPointRequest) error{
		"DXRawTable list":     func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return r.RequestSearchPagingList(a) },
		"DXRawTable download": func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return r.RequestSearchPagingDownload(a) },
		"DXTable list": func(r DXRawTable, a *api.DXAPIEndPointRequest) error {
			return (&DXTable{DXRawTable: r}).RequestSearchPagingList(a)
		},
		"DXTable download": func(r DXRawTable, a *api.DXAPIEndPointRequest) error {
			return (&DXTable{DXRawTable: r}).RequestSearchPagingDownload(a)
		},
		"DXTableAuditOnly list": func(r DXRawTable, a *api.DXAPIEndPointRequest) error {
			return (&DXTableAuditOnly{DXRawTable: r}).RequestSearchPagingList(a)
		},
	}
	order := func(field, direction string) []any {
		return []any{utils.JSON{"field_name": field, "direction": direction}}
	}
	for _, c := range []struct {
		name, parameter string
		value           any
		listOnly        bool
	}{
		{"a filter on an unknown field", "filter_key_values", utils.JSON{"nmae": "x"}, false},
		{"a filter with a wrong field text", "filter_key_values", utils.JSON{"a b": "x"}, false},
		{"an unknown operator", "filter_key_values", utils.JSON{"name": utils.JSON{"op": "near", "value": "x"}}, false},
		{"a mixed list", "filter_key_values", utils.JSON{"name": []any{"x", float64(1)}}, false},
		{"a sort on an unknown field", "order_by", order("nmae", "asc"), false},
		{"a wrong sort direction", "order_by", order("name", "up"), false},
		{"an operator on a field that is in no list", "filter_key_values", utils.JSON{"secret": utils.JSON{"op": "gt", "value": "x"}}, false},
		{"an unknown search column", "search_columns", []string{"nmae"}, true},
	} {
		for name, h := range handlers {
			if c.listOnly && strings.HasSuffix(name, "download") {
				continue
			}
			err := h(raw(builtInFieldsRaw(refusingDB(t, nil))), listRequest(c.parameter, c.value))
			var refused *api.DXAPIError
			if !errors.As(err, &refused) || refused.StatusCode != http.StatusUnprocessableEntity || refused.Code != "LIST_REQUEST_NOT_ACCEPTED" {
				t.Errorf("%s, %s: %v has no status 422", name, c.name, err)
				continue
			}
			if body := fmt.Sprint(refused.ResponseBody()); strings.Contains(body, "widget") {
				t.Errorf("%s, %s: the answer names the table: %s", name, c.name, body)
			}
			if !strings.Contains(refused.Operation, c.parameter) || refused.Cause == nil {
				t.Errorf("%s, %s: the answer does not name %s and the cause: %v", name, c.name, c.parameter, err)
			}
		}
	}
}

// A mistake in the table definition stays the server's.
func TestAListOfAWrongTableDefinitionIsAServerError(t *testing.T) {
	r := builtInFieldsRaw(refusingDB(t, nil))
	r.SearchTextFieldNames, r.OrderByFieldNames, r.FilterableFieldNames = []string{"name"}, []string{"id"}, []string{"name"}
	err := (&DXTable{DXRawTable: r}).RequestSearchPagingList(listRequest("filter_key_values", utils.JSON{"name": "x"}))
	var refused *api.DXAPIError
	if err == nil || errors.As(err, &refused) {
		t.Fatalf("err = %v, want a plain error: is_deleted is in no list of the table", err)
	}
}

func listRequest(parameter string, value any) *api.DXAPIEndPointRequest {
	a, _ := newCreateRequest()
	for k, v := range map[string]any{"search_text": "x", "row_per_page": int64(10), "page_index": int64(0), "format": "csv", parameter: value} {
		a.ParameterValues[k] = &api.DXAPIEndPointRequestParameterValue{Value: v}
	}
	return a
}
