package api

import (
	"strings"
	"testing"
)

// A POST or PUT body is bound only in a media type PreProcessRequest reads.
//
// application/x-www-form-urlencoded and text/plain bodies were bound, so the
// service started, and then every call to the operation was answered 422
// "Request content-type is not supported yet": the document promised an
// operation that could never be called. The binder now refuses it at load,
// naming the media type and the operation.
func TestOpenAPIBindRefusesABodyPreProcessRequestCannotRead(t *testing.T) {
	for name, content := range map[string]string{
		"form": "application/x-www-form-urlencoded:\n            schema:\n              type: object\n              properties:\n                a: {type: string}\n",
		"text": "text/plain:\n            schema: {type: string}\n",
	} {
		t.Run(name, func(t *testing.T) {
			a := openAPITestAPI(t, "openapi-bind-media-"+name)
			doc := openAPIMustRead(t, "openapi: 3.1.0\ninfo: {title: a, version: '1'}\npaths:\n  /x:\n    post:\n      operationId: x\n      requestBody:\n        content:\n          "+content)
			a.RegisterHandler("x", noop)
			err := a.BindOpenAPI(doc)
			if err == nil {
				t.Fatal("bound a body that every call would be refused for with 422")
			}
			for _, want := range []string{"OPENAPI_UNSUPPORTED_MEDIA_TYPE", "/paths/~1x/post/requestBody/content/"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not name %q", err, want)
				}
			}
			if len(a.EndPoints) != 0 {
				t.Errorf("%d endpoints bound; a refused document binds none", len(a.EndPoints))
			}
		})
	}
}

// A GET keeps its declared content type: dxlib ignores it at request time, so
// it is no reason to refuse the operation.
func TestOpenAPIBindKeepsAContentTypeOnAGET(t *testing.T) {
	a := openAPITestAPI(t, "openapi-bind-media-get")
	doc := openAPIMustRead(t, "openapi: 3.1.0\ninfo: {title: a, version: '1'}\npaths:\n  /x:\n    get:\n      operationId: x\n      x-dxlib-request-content-type: text/plain\n")
	a.RegisterHandler("x", noop)
	if err := a.BindOpenAPI(doc); err != nil {
		t.Fatalf("a GET with a declared content type was refused: %v", err)
	}
}
