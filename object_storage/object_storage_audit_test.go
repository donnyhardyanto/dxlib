package object_storage

import (
	"bytes"
	"context"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/configuration"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// fakeS3 answers the calls UploadStream and SendStreamObject make: bucket
// location and existence, single and multipart uploads, and a GET of one
// object with the headers given.
type fakeS3 struct {
	mu        sync.Mutex
	received  int64
	getHeader http.Header
	getBody   string
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	n, _ := io.Copy(io.Discard, r.Body)
	f.mu.Lock()
	f.received += n
	f.mu.Unlock()
	switch {
	case q.Has("location"):
		_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>`)
	case r.Method == http.MethodHead && strings.Count(strings.Trim(r.URL.Path, "/"), "/") == 0:
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodPost && q.Has("uploads"):
		_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>up1</UploadId></InitiateMultipartUploadResult>`)
	case r.Method == http.MethodPost && q.Has("uploadId"):
		_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><ETag>"e"</ETag></CompleteMultipartUploadResult>`)
	case r.Method == http.MethodDelete && q.Has("uploadId"):
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPut:
		w.Header().Set("ETag", `"e"`)
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodGet || r.Method == http.MethodHead:
		for k, v := range f.getHeader {
			w.Header()[k] = v
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(f.getBody)))
		w.Header().Set("ETag", `"e"`)
		w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, f.getBody)
		}
	default:
		w.WriteHeader(http.StatusNotImplemented)
	}
}

func newFakeStorage(t *testing.T, f *fakeS3) *DXObjectStorage {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	client, err := minio.New(strings.TrimPrefix(srv.URL, "http://"), &minio.Options{
		Creds: credentials.NewStaticV4("access", "secret-key", ""), Secure: false, Region: "us-east-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	return &DXObjectStorage{NameId: "files", BucketName: "bucket", BasePath: "/", Client: client, Connected: true, IsConfigured: true}
}

// BUG-104: an upload with no length (a chunked request body) made minio-go
// allocate a part buffer sized for a 5 TiB object, over 500 MiB per upload.
func TestUploadStreamUnknownSizeKeepsPartBufferSmall(t *testing.T) {
	f := &fakeS3{}
	r := newFakeStorage(t, f)
	payload := bytes.Repeat([]byte("x"), 4096)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if _, err := r.UploadStream(context.Background(), bytes.NewReader(payload), "a.bin", "a.bin", "application/octet-stream", false, -1); err != nil {
		t.Fatalf("UploadStream: %v", err)
	}
	runtime.ReadMemStats(&after)
	allocated := after.TotalAlloc - before.TotalAlloc
	if allocated > 128<<20 {
		t.Fatalf("a 4 KiB upload of unknown size allocated %d MiB", allocated>>20)
	}
	if f.received < int64(len(payload)) {
		t.Fatalf("the server received %d bytes, want at least %d", f.received, len(payload))
	}
}

func newUploadRequest(t *testing.T, body io.Reader, maxContentLength int64) (*api.DXAPIEndPointRequest, *httptest.ResponseRecorder) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/upload", body)
	req.ContentLength = -1
	rec := httptest.NewRecorder()
	var w http.ResponseWriter = rec
	return &api.DXAPIEndPointRequest{
		Context:        context.Background(),
		Request:        req,
		ResponseWriter: &w,
		EndPoint:       &api.DXAPIEndPoint{RequestMaxContentLength: maxContentLength},
	}, rec
}

// BUG-104: a chunked body passed the endpoint's RequestMaxContentLength, which
// was checked against the declared Content-Length only.
func TestReceiveStreamObjectEnforcesEndPointLimitOnChunkedBody(t *testing.T) {
	f := &fakeS3{}
	r := newFakeStorage(t, f)
	aepr, rec := newUploadRequest(t, bytes.NewReader(bytes.Repeat([]byte("y"), 8192)), 1024)
	err := r.ReceiveStreamObject(aepr, "big.bin")
	if err == nil {
		t.Fatal("an 8 KiB chunked body passed a 1 KiB endpoint limit")
	}
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status %d, want 413 (%v)", rec.Code, err)
	}

	small, _ := newUploadRequest(t, bytes.NewReader([]byte("ok")), 1024)
	if err := r.ReceiveStreamObject(small, "small.bin"); err != nil {
		t.Fatalf("a body under the limit was refused: %v", err)
	}
}

// BUG-105: the name went into Content-Disposition unescaped. BUG-106: the
// stored file name (x-amz-meta-filename) was never found.
func TestSendStreamObjectContentDisposition(t *testing.T) {
	for _, tc := range []struct{ bug, stored, objectName, want string }{
		{"BUG-106", "report 2026.pdf", "obj-1", "report 2026.pdf"},
		{"BUG-105", "", `a"; filename*=x.exe`, `a"; filename*=x.exe`},
		{"BUG-106", "laporan-é.pdf", "obj-2", "laporan-é.pdf"},
	} {
		t.Run(tc.bug+"/"+tc.objectName, func(t *testing.T) {
			f := &fakeS3{getHeader: http.Header{}, getBody: "data"}
			if tc.stored != "" {
				f.getHeader.Set("X-Amz-Meta-Filename", mime.QEncoding.Encode("utf-8", tc.stored))
			}
			r := newFakeStorage(t, f)
			aepr, rec := newUploadRequest(t, nil, 0)
			aepr.Request = httptest.NewRequest(http.MethodGet, "/download", nil)
			if err := r.SendStreamObject(aepr, tc.objectName); err != nil {
				t.Fatalf("SendStreamObject(%q): %v", tc.objectName, err)
			}
			cd := rec.Header().Get("Content-Disposition")
			disposition, params, err := mime.ParseMediaType(cd)
			if err != nil || disposition != "attachment" {
				t.Fatalf("Content-Disposition %q does not parse as an attachment: %v", cd, err)
			}
			if len(params) != 1 || params["filename"] != tc.want {
				t.Fatalf("Content-Disposition %q gives %v, want only filename=%q", cd, params, tc.want)
			}
		})
	}
}

// BUG-107: ConnectAll and ConnectAllAtStart replaced the configuration error
// with a message that named neither the field nor the cause.
func TestConnectAllKeepsConfigurationError(t *testing.T) {
	configuration.Manager.NewIfNotExistConfiguration("object_storage", "object_storage.json", "json", false, false, utils.JSON{
		"nobucket": utils.JSON{"address": "127.0.0.1:1"},
	}, nil)
	m := DXObjectStorageManager{ObjectStorages: map[string]*DXObjectStorage{}}
	m.NewObjectStorage("nobucket", true, false)
	for name, connect := range map[string]func() error{"ConnectAll": m.ConnectAll, "ConnectAllAtStart": m.ConnectAllAtStart} {
		err := connect()
		if err == nil || !strings.Contains(err.Error(), "bucket_name") || !strings.Contains(err.Error(), "nobucket") {
			t.Fatalf("%s: want the error naming bucket_name and the storage, got %v", name, err)
		}
	}
}
