package object_storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/core"
	dxerrors "github.com/donnyhardyanto/dxlib/errors"
	dxlibOtel "github.com/donnyhardyanto/dxlib/otel"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

const (
	spanTestObject = "alice-private-hiv-test-result.pdf"
	spanTestFolder = "patients"
)

// recordSpans turns tracing on for one test and returns the recorder.
func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	savedTP := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	savedEnabled := core.IsOtelEnabled
	core.IsOtelEnabled = true
	t.Cleanup(func() {
		otel.SetTracerProvider(savedTP)
		core.IsOtelEnabled = savedEnabled
	})
	if dxlibOtel.HTTPClientDuration == nil {
		if err := dxlibOtel.InitMetrics(); err != nil {
			t.Fatal(err)
		}
	}
	return rec
}

// spanText is everything a span carries, as one text.
func spanText(s sdktrace.ReadOnlySpan) string {
	var b strings.Builder
	fmt.Fprintln(&b, s.Name(), s.Status().Code, s.Status().Description)
	for _, a := range s.Attributes() {
		fmt.Fprintln(&b, a.Key, a.Value.Emit())
	}
	for _, e := range s.Events() {
		fmt.Fprintln(&b, e.Name)
		for _, a := range e.Attributes {
			fmt.Fprintln(&b, a.Key, a.Value.Emit())
		}
	}
	return b.String()
}

// storageOf is a DXObjectStorage on a server that answers with h.
func storageOf(t *testing.T, h http.HandlerFunc) (*DXObjectStorage, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	client, err := NewS3Client(strings.TrimPrefix(srv.URL, "http://"), S3ClientOptions{AccessKey: "access", SecretKey: "secret-key"})
	if err != nil {
		t.Fatal(err)
	}
	return &DXObjectStorage{NameId: "files", BucketName: "bucket", BasePath: "/" + spanTestFolder, Client: client, Connected: true, IsConfigured: true}, srv
}

// isBucketCall tells a call on the bucket from a call on an object in it.
func isBucketCall(r *http.Request) bool { return strings.Trim(r.URL.Path, "/") == "bucket" }

func s3ErrorAnswer(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0"?><Error><Code>%s</Code><Message>%s/%s is refused</Message><Key>%s/%s</Key></Error>`,
		code, spanTestFolder, spanTestObject, spanTestFolder, spanTestObject)
}

func upload(ctx context.Context, r *DXObjectStorage, body io.Reader, size int64) error {
	_, err := r.UploadStream(ctx, body, spanTestObject, spanTestObject, "application/pdf", false, size)
	return err
}

// checkFailedSpan runs one call that must fail. Its span must have the status
// Error with the operation and the reason, and no part of the object path. The
// returned error still has inError.
func checkFailedSpan(t *testing.T, rec *tracetest.SpanRecorder, op, reason, inError string, call func() error) {
	t.Helper()
	before := len(rec.Ended())
	err := call()
	if err == nil {
		t.Fatal("the call succeeded, want an error")
	}
	if !strings.Contains(err.Error(), inError) {
		t.Errorf("the returned error has no %q: %v", inError, err)
	}
	spans := rec.Ended()[before:]
	if len(spans) != 1 {
		t.Fatalf("%d spans, want 1", len(spans))
	}
	s := spans[0]
	text := spanText(s)
	for _, part := range []string{spanTestObject, spanTestFolder} {
		if strings.Contains(text, part) {
			t.Errorf("the span holds %q of the object path:\n%s", part, text)
		}
	}
	d := s.Status().Description
	if s.Status().Code != codes.Error || !strings.HasPrefix(d, "object_storage "+op+": ") || !strings.Contains(d, reason) {
		t.Errorf("span status %v %q, want Error with the operation %s and %q", s.Status().Code, d, op, reason)
	}
}

type failingReader struct{ err error }

func (f failingReader) Read([]byte) (int, error) { return 0, f.err }

// BUG-167: a failed upload wrote the text of its error, with the bucket and
// the path of the object in it, into the status of its span.
func TestAFailedUploadPutsNoObjectPathIntoTheSpan(t *testing.T) {
	rec := recordSpans(t)
	const path = spanTestFolder + "/" + spanTestObject
	ctx := context.Background()

	t.Run("the server refuses the object", func(t *testing.T) {
		r, _ := storageOf(t, func(w http.ResponseWriter, req *http.Request) {
			if isBucketCall(req) {
				return
			}
			s3ErrorAnswer(w, http.StatusForbidden, "AccessDenied")
		})
		checkFailedSpan(t, rec, "PutObject", "S3 PutObject: HTTP 403 AccessDenied", path, func() error { return upload(ctx, r, strings.NewReader("x"), 1) })
	})

	t.Run("the server answers with a code that is not known", func(t *testing.T) {
		r, _ := storageOf(t, func(w http.ResponseWriter, req *http.Request) {
			if isBucketCall(req) {
				return
			}
			s3ErrorAnswer(w, http.StatusTeapot, spanTestObject)
		})
		checkFailedSpan(t, rec, "PutObject", "S3 PutObject: HTTP 418", path, func() error { return upload(ctx, r, strings.NewReader("x"), 1) })
	})

	t.Run("the bucket cannot be made", func(t *testing.T) {
		r, _ := storageOf(t, func(w http.ResponseWriter, req *http.Request) {
			if req.Method == http.MethodHead {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			s3ErrorAnswer(w, http.StatusForbidden, "AccessDenied")
		})
		checkFailedSpan(t, rec, "PutObject", "S3 MakeBucket: HTTP 403 AccessDenied", "FAILED_TO_CREATE_BUCKET", func() error { return upload(ctx, r, strings.NewReader("x"), 1) })
	})

	t.Run("the connection closes", func(t *testing.T) {
		r, _ := storageOf(t, func(w http.ResponseWriter, req *http.Request) {
			if isBucketCall(req) {
				return
			}
			panic(http.ErrAbortHandler)
		})
		checkFailedSpan(t, rec, "PutObject", "EOF", path, func() error { return upload(ctx, r, strings.NewReader("x"), 1) })
	})

	t.Run("the server is gone", func(t *testing.T) {
		r, srv := storageOf(t, func(http.ResponseWriter, *http.Request) {})
		srv.Close()
		checkFailedSpan(t, rec, "PutObject", "connection refused", "FAILED_TO_CREATE_BUCKET", func() error { return upload(ctx, r, strings.NewReader("x"), 1) })
	})

	t.Run("a cancelled context", func(t *testing.T) {
		r, _ := storageOf(t, func(http.ResponseWriter, *http.Request) {})
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		checkFailedSpan(t, rec, "PutObject", "context canceled", "FAILED_TO_CREATE_BUCKET", func() error { return upload(cancelled, r, strings.NewReader("x"), 1) })
	})

	t.Run("a body that cannot be read", func(t *testing.T) {
		r, _ := storageOf(t, func(http.ResponseWriter, *http.Request) {})
		body := failingReader{errors.New("cannot read /home/" + path)}
		checkFailedSpan(t, rec, "PutObject", "S3_READ_ERROR", path, func() error { return upload(ctx, r, body, 1) })
	})

	t.Run("a body that is too short", func(t *testing.T) {
		r, _ := storageOf(t, func(http.ResponseWriter, *http.Request) {})
		checkFailedSpan(t, rec, "PutObject", "S3_SHORT_BODY", path, func() error { return upload(ctx, r, strings.NewReader("x"), 5) })
	})
}

// BUG-167: the same for a failed download.
func TestAFailedDownloadPutsNoObjectPathIntoTheSpan(t *testing.T) {
	rec := recordSpans(t)
	r, _ := storageOf(t, func(w http.ResponseWriter, _ *http.Request) { s3ErrorAnswer(w, http.StatusNotFound, "NoSuchKey") })
	checkFailedSpan(t, rec, "GetObject", "S3 GetObject: HTTP 404 NoSuchKey", spanTestFolder+"/"+spanTestObject, func() error {
		_, err := r.DownloadStream(context.Background(), spanTestObject)
		return err
	})
}

// An upload that succeeds leaves the status unset, also when the bucket had to
// be made first or another process made it at the same moment.
func TestAnUploadThatSucceedsHasNoStatus(t *testing.T) {
	rec := recordSpans(t)
	heads := 0
	r, _ := storageOf(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodHead:
			if heads++; heads == 1 {
				w.WriteHeader(http.StatusNotFound)
			}
		case isBucketCall(req):
			s3ErrorAnswer(w, http.StatusConflict, "BucketAlreadyOwnedByYou")
		}
	})
	if err := upload(context.Background(), r, strings.NewReader("x"), 1); err != nil {
		t.Fatal(err)
	}
	spans := rec.Ended()
	if len(spans) != 1 {
		t.Fatalf("%d spans, want 1", len(spans))
	}
	if st := spans[0].Status(); st.Code != codes.Unset || st.Description != "" {
		t.Errorf("span status %v %q, want none", st.Code, st.Description)
	}
	if text := spanText(spans[0]); strings.Contains(text, spanTestObject) {
		t.Errorf("the span holds the object path:\n%s", text)
	}
}

// The reasons that no server answer above gives.
func TestSpanErrorReason(t *testing.T) {
	const path = "bucket/" + spanTestFolder + "/" + spanTestObject
	secret := errors.New("cannot use " + path)
	const leftOut = "error of type *errors.errorString; its text is left out, it can hold the path of the object"
	type reasonCase struct {
		name string
		err  error
		want string
	}
	cases := []reasonCase{
		{"a known code", &ErrorResponse{Operation: "PutObject", StatusCode: 503, Code: "SlowDown", Message: path, Key: path}, "S3 PutObject: HTTP 503 SlowDown"},
		{"the text of the status as the code", &ErrorResponse{Operation: "PutObject", StatusCode: 502, Code: "Bad Gateway"}, "S3 PutObject: HTTP 502 Bad Gateway"},
		{"the text of another status as the code", &ErrorResponse{Operation: "PutObject", StatusCode: 503, Code: "Bad Gateway"}, "S3 PutObject: HTTP 503 (the code of the server is not a known one and is left out)"},
		{"a code that is not known", &ErrorResponse{Operation: "PutObject", StatusCode: 400, Code: path}, "S3 PutObject: HTTP 400 (the code of the server is not a known one and is left out)"},
		{"no code, and a status without a text", &ErrorResponse{Operation: "PutObject", StatusCode: 599}, "S3 PutObject: HTTP 599"},
		{"a wrapped answer of the server", dxerrors.Wrapf(&ErrorResponse{Operation: "GetObject", StatusCode: 404, Code: "NoSuchKey", Key: path}, "DOWNLOAD_STEAM_ERROR:%s", path), "S3 GetObject: HTTP 404 NoSuchKey"},
		{"a request body over its limit", &http.MaxBytesError{Limit: 5}, "http: request body too large"},
		{"a request body over its limit, in an error of S3Client", dxerrors.Wrapf(&http.MaxBytesError{Limit: 5}, "S3_READ_ERROR:%s", path), "S3_READ_ERROR: http: request body too large"},
		{"a context error in an error of S3Client", dxerrors.Wrapf(context.DeadlineExceeded, "S3_REQUEST_ERROR:PutObject %s", path), "S3_REQUEST_ERROR: context deadline exceeded"},
		{"an error that is not known", secret, leftOut},
		{"a name that S3Client does not have", dxerrors.Wrapf(secret, "OTHER_ERROR:%s", path), leftOut},
	}
	for _, name := range spanS3ClientErrors {
		cases = append(cases, reasonCase{name, dxerrors.Wrapf(secret, "%s:%s", name, path), name + ": " + leftOut})
	}
	for _, tc := range cases {
		if got := spanErrorReason(tc.err); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}
