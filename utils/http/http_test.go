package http

import "testing"

// String names every request content type by its registered media type.
func TestRequestContentTypeString(t *testing.T) {
	want := map[RequestContentType]string{
		RequestContentTypeNone:                          "",
		RequestContentTypeApplicationOctetStream:        "application/octet-stream",
		RequestContentTypeTextPlain:                     "text/plain",
		RequestContentTypeApplicationJSON:               "application/json",
		RequestContentTypeApplicationXWwwFormUrlEncoded: "application/x-www-form-urlencoded",
		RequestContentTypeMultiPartFormData:             "multipart/form-data",
	}
	for ct, name := range want {
		if got := ct.String(); got != name {
			t.Errorf("RequestContentType(%d).String() = %q, want %q", int(ct), got, name)
		}
	}
}
