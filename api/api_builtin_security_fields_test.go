package api

import (
	"context"
	"strings"
	"testing"

	"golang.org/x/sync/errgroup"

	"github.com/donnyhardyanto/dxlib/base"
	dxlibTypes "github.com/donnyhardyanto/dxlib/types"
)

// BUG-044: an endpoint may not declare a built-in security field as a
// parameter, at the top level or nested in an object that maps onto a row,
// in any case; a filter or sort parameter may name one.
func TestRegistrationRefusesEachBuiltInSecurityField(t *testing.T) {
	ep := func(params ...DXAPIEndPointParameter) *DXAPIEndPoint {
		return &DXAPIEndPoint{Method: "POST", Uri: "/widget/create", Parameters: params}
	}
	str := func(name string) DXAPIEndPointParameter {
		return DXAPIEndPointParameter{NameId: name, Type: dxlibTypes.APIParameterTypeString}
	}
	obj := func(name string, children ...DXAPIEndPointParameter) DXAPIEndPointParameter {
		return DXAPIEndPointParameter{NameId: name, Type: dxlibTypes.APIParameterTypeJSON, Children: children}
	}
	for _, field := range base.BuiltInSecurityFields {
		for name, c := range map[string]struct {
			ep   *DXAPIEndPoint
			path string
		}{
			"top level":       {ep(str("name"), str(field)), field},
			"upper case":      {ep(str(strings.ToUpper(field))), strings.ToUpper(field)},
			"nested in new":   {ep(str("id"), obj("new", str("name"), str(field))), "new." + field},
			"two levels down": {ep(obj("new", obj("address", str(field)))), "new.address." + field},
		} {
			t.Run(field+"/"+name, func(t *testing.T) {
				err := checkBuiltInSecurityParameters(c.ep)
				if err == nil {
					t.Fatalf("an endpoint declaring %s was accepted", c.path)
				}
				msg := err.Error()
				for _, want := range []string{"BUILT_IN_SECURITY_FIELD_DECLARED_AS_PARAMETER", "ENDPOINT=POST /widget/create", "PARAMETER=" + c.path, "no request may set it"} {
					if !strings.Contains(msg, want) {
						t.Errorf("error %q does not name %q", msg, want)
					}
				}
			})
		}
	}

	// A parameter linked to its parent by Parent (NewParameter's flat form).
	newParam := DXAPIEndPointParameter{NameId: "new", Type: dxlibTypes.APIParameterTypeJSON}
	flat := ep(newParam)
	flat.Parameters = append(flat.Parameters, DXAPIEndPointParameter{NameId: "created_by_user_id", Type: dxlibTypes.APIParameterTypeString, Parent: &newParam})
	if err := checkBuiltInSecurityParameters(flat); err == nil || !strings.Contains(err.Error(), "PARAMETER=new.created_by_user_id") {
		t.Errorf("a flat child parameter: err = %v", err)
	}

	// Allowed: other names, and the fields inside a filter or a sort order.
	filter := DXAPIEndPointParameter{NameId: "filter_key_values", Type: dxlibTypes.APIParameterTypeJSON}
	for name, ok := range map[string]*DXAPIEndPoint{
		"ordinary":          ep(str("id"), obj("new", str("name"), str("created_by"))),
		"filter children":   ep(obj("filter_key_values", str("is_deleted"), str("created_at"))),
		"order_by children": ep(obj("order_by", str("created_at"))),
		"flat filter child": {Method: "POST", Uri: "/x", Parameters: []DXAPIEndPointParameter{filter, {NameId: "is_deleted", Parent: &filter}}},
		"nil":               nil,
	} {
		if err := checkBuiltInSecurityParameters(ok); err != nil {
			t.Errorf("%s: refused: %v", name, err)
		}
	}
}

// BindOpenAPI returns the error and binds nothing, for a body property, a
// nested body property and a query or path parameter.
func TestOpenAPIBindRefusesABuiltInSecurityField(t *testing.T) {
	for name, src := range map[string]string{
		"body": `openapi: 3.1.0
info: {title: a, version: "1"}
paths:
  /x:
    post:
      operationId: x
      requestBody:
        content:
          application/json:
            schema:
              type: object
              properties:
                name: {type: string}
                created_by_user_nameid: {type: string}
`,
		"nested body": `openapi: 3.1.0
info: {title: a, version: "1"}
paths:
  /x:
    post:
      operationId: x
      requestBody:
        content:
          application/json:
            schema:
              type: object
              properties:
                new:
                  type: object
                  properties:
                    is_deleted: {type: boolean}
`,
		"query": `openapi: 3.1.0
info: {title: a, version: "1"}
paths:
  /x:
    get:
      operationId: x
      parameters:
        - {name: last_modified_at, in: query, schema: {type: string}}
`,
		"path": `openapi: 3.1.0
info: {title: a, version: "1"}
paths:
  /x/{created_at}:
    get:
      operationId: x
      parameters:
        - {name: created_at, in: path, required: true, schema: {type: string}}
`,
	} {
		t.Run(name, func(t *testing.T) {
			a := openAPITestAPI(t, "openapi-bind-builtin-"+strings.ReplaceAll(name, " ", "-"))
			a.RegisterHandler("x", noop)
			err := a.BindOpenAPI(openAPIMustRead(t, src))
			if err == nil || !strings.Contains(err.Error(), "BUILT_IN_SECURITY_FIELD_DECLARED_AS_PARAMETER") {
				t.Fatalf("err = %v", err)
			}
			if len(a.EndPoints) != 0 {
				t.Errorf("%d endpoints bound after the refusal", len(a.EndPoints))
			}
		})
	}
}

// StartAndWait checks every endpoint before it listens, so one that got its
// parameter some other way than NewEndPoint does not serve.
func TestStartAndWaitRefusesABuiltInSecurityField(t *testing.T) {
	a := openAPITestAPI(t, "builtin-start")
	a.Address = "127.0.0.1:0"
	a.EndPoints = append(a.EndPoints, DXAPIEndPoint{Owner: a, Method: "POST", Uri: "/x", EndPointType: EndPointTypeHTTPJSON,
		Parameters: []DXAPIEndPointParameter{{NameId: "is_deleted", Type: dxlibTypes.APIParameterTypeBoolean}}})
	group, _ := errgroup.WithContext(context.Background())
	err := a.StartAndWait(group)
	if err == nil || !strings.Contains(err.Error(), "PARAMETER=is_deleted") {
		t.Fatalf("err = %v", err)
	}
	if a.RuntimeIsActive || a.HTTPServer != nil {
		t.Errorf("the server was set up after the refusal")
	}
}
