package api

import (
	"strings"
	"testing"
)

// The columns of a paging list come from the operation's 200 response, both
// when the template starts at the body (data.list.rows) and when it starts at
// data (list.rows), and a document's response schema binds to them.
func TestDeclaredListColumnsFromABoundDocument(t *testing.T) {
	a := openAPITestAPI(t, "openapi-declared-list-columns")
	doc := openAPIMustRead(t, `openapi: 3.1.0
info: {title: a, version: '1'}
paths:
  /v1/event/list:
    post:
      operationId: eventList
      responses:
        "200":
          description: ok
          content:
            application/json:
              schema:
                type: object
                properties:
                  data:
                    type: object
                    properties:
                      list:
                        type: object
                        properties:
                          rows:
                            type: array
                            items:
                              type: object
                              properties:
                                id: {type: integer, format: int64}
                                severity: {type: string}
                                source_name: {type: string}
                          total_rows: {type: integer, format: int64}
        "422":
          description: refused
  /v1/plain/list:
    post:
      operationId: plainList
`)
	a.RegisterHandler("eventList", noop)
	a.RegisterHandler("plainList", noop)
	if err := a.BindOpenAPI(doc); err != nil {
		t.Fatal(err)
	}
	for _, ep := range a.EndPoints {
		columns, ok, err := ep.DeclaredListColumns()
		switch ep.Uri {
		case "/v1/event/list":
			if err != nil || !ok || strings.Join(columns, ",") != "id,severity,source_name" {
				t.Fatalf("event list: %v %v %v", columns, ok, err)
			}
		case "/v1/plain/list":
			if err != nil || ok {
				t.Fatalf("plain list: %v %v %v", columns, ok, err)
			}
		}
	}
}

func TestDeclaredListColumnsMustAgreeBetweenResponses(t *testing.T) {
	rows := func(names ...string) []*DXAPIEndPointParameter {
		var children []DXAPIEndPointParameter
		for _, n := range names {
			children = append(children, DXAPIEndPointParameter{NameId: n})
		}
		return []*DXAPIEndPointParameter{{NameId: "list", Children: []DXAPIEndPointParameter{{NameId: "rows", Children: children}}}}
	}
	ep := &DXAPIEndPoint{Method: "POST", Uri: "/v1/x/list", ResponsePossibilities: &DXAPIEndPointResponsePossibilities{
		"a": {StatusCode: 200, DataTemplate: rows("id", "name")},
		"b": {StatusCode: 200, DataTemplate: rows("id")},
	}}
	if _, _, err := ep.DeclaredListColumns(); err == nil || !strings.Contains(err.Error(), "LIST_COLUMNS_DIFFER_BETWEEN_RESPONSES") {
		t.Fatalf("err = %v", err)
	}
	var nilEP *DXAPIEndPoint
	if _, ok, err := nilEP.DeclaredListColumns(); ok || err != nil {
		t.Fatal("nil endpoint")
	}
}
