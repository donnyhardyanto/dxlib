//go:build integration

package object_storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/errors"
)

// The integration tests run against a real S3-compatible server named by
// DXLIB_S3_ENDPOINT, DXLIB_S3_ACCESS_KEY and DXLIB_S3_SECRET_KEY;
// testdata/integration/run.sh starts SeaweedFS and runs them.

// md5Guard fails the test on any request that carries Content-MD5 and counts
// the requests sent.
type md5Guard struct {
	t    *testing.T
	mu   sync.Mutex
	sent int
}

func (g *md5Guard) RoundTrip(req *http.Request) (*http.Response, error) {
	g.mu.Lock()
	g.sent++
	g.mu.Unlock()
	if v := req.Header.Get("Content-Md5"); v != "" {
		g.t.Errorf("%s %s carries Content-MD5 %q", req.Method, req.URL, v)
	}
	if req.Header.Get("X-Amz-Content-Sha256") == "" {
		g.t.Errorf("%s %s carries no x-amz-content-sha256", req.Method, req.URL)
	}
	return http.DefaultTransport.RoundTrip(req)
}

func integrationStorage(t *testing.T, secret string) (*DXObjectStorage, *md5Guard) {
	t.Helper()
	endpoint := os.Getenv("DXLIB_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("DXLIB_S3_ENDPOINT is not set; run testdata/integration/run.sh")
	}
	if secret == "" {
		secret = os.Getenv("DXLIB_S3_SECRET_KEY")
	}
	guard := &md5Guard{t: t}
	c, err := NewS3Client(endpoint, S3ClientOptions{
		AccessKey:  os.Getenv("DXLIB_S3_ACCESS_KEY"),
		SecretKey:  secret,
		HTTPClient: &http.Client{Transport: guard},
	})
	if err != nil {
		t.Fatal(err)
	}
	bucket := fmt.Sprintf("dxlib-it-%d", time.Now().UnixNano())
	return &DXObjectStorage{NameId: "it", BucketName: bucket, BasePath: "/", Client: c, Connected: true, IsConfigured: true}, guard
}

func randomBytes(t *testing.T, n int) []byte {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

func download(t *testing.T, r *DXObjectStorage, name string) []byte {
	t.Helper()
	o, err := r.DownloadStream(context.Background(), name)
	if err != nil {
		t.Fatalf("DownloadStream(%q): %v", name, err)
	}
	defer o.Close()
	b, err := io.ReadAll(o)
	if err != nil {
		t.Fatalf("reading %q: %v", name, err)
	}
	return b
}

func TestS3Integration(t *testing.T) {
	server := os.Getenv("DXLIB_S3_NAME")
	r, guard := integrationStorage(t, "")
	ctx := context.Background()

	t.Run("bucket created on first upload, then exists", func(t *testing.T) {
		if ok, err := r.Client.BucketExists(ctx, r.BucketName); ok || err != nil {
			t.Fatalf("BucketExists before = %v, %v; want false, nil", ok, err)
		}
		// SeaweedFS may need a moment after start before it takes writes.
		var err error
		for i := 0; i < 20; i++ {
			if _, err = r.UploadStream(ctx, bytes.NewReader([]byte("first")), "first.txt", "first.txt", "text/plain", false, 5); err == nil {
				break
			}
			time.Sleep(time.Second)
		}
		if err != nil {
			t.Fatalf("%s: first upload: %v", server, err)
		}
		if ok, err := r.Client.BucketExists(ctx, r.BucketName); !ok || err != nil {
			t.Fatalf("BucketExists after = %v, %v", ok, err)
		}
		if got := download(t, r, "first.txt"); string(got) != "first" {
			t.Fatalf("read back %q", got)
		}
	})

	t.Run("key with spaces, unicode and reserved characters", func(t *testing.T) {
		name := "dir/laporan é 2026+(1)&x=y.pdf"
		// The key carries the characters; the original-filename tag keeps to
		// the S3 tag character set (letters, digits, space, + - = . _ : / @),
		// which minio-go also enforced on the client before.
		original := "laporan 2026+1 x=y.pdf"
		data := randomBytes(t, 4096)
		if _, err := r.UploadStream(ctx, bytes.NewReader(data), name, original, "application/pdf", false, int64(len(data))); err != nil {
			t.Fatal(err)
		}
		if got := download(t, r, name); !bytes.Equal(got, data) {
			t.Fatalf("read back %d bytes, want the %d sent", len(got), len(data))
		}
	})

	t.Run("multipart, unknown size", func(t *testing.T) {
		data := randomBytes(t, 11<<20) // three parts of 5 MiB, 5 MiB, 1 MiB
		info, err := r.Client.PutObject(ctx, r.BucketName, "/multi.bin", onlyReader{bytes.NewReader(data)}, -1, PutObjectOptions{PartSize: 5 << 20, ContentType: "application/octet-stream", UserTags: map[string]string{"original-filename": "multi.bin"}})
		if err != nil {
			t.Fatal(err)
		}
		if info.Parts != 3 || info.Size != int64(len(data)) {
			t.Fatalf("info %+v, want 3 parts and %d bytes", info, len(data))
		}
		if got := download(t, r, "multi.bin"); sha256.Sum256(got) != sha256.Sum256(data) {
			t.Fatalf("read back %d bytes that differ from the %d sent", len(got), len(data))
		}
	})

	t.Run("single PUT spooled, unknown size", func(t *testing.T) {
		data := randomBytes(t, 6<<20)
		saved := UnknownSizePartSizeBytes
		UnknownSizePartSizeBytes = 1 << 20
		defer func() { UnknownSizePartSizeBytes = saved }()
		info, err := r.UploadStream(ctx, onlyReader{bytes.NewReader(data)}, "spooled.bin", "spooled.bin", "application/octet-stream", true, -1)
		if err != nil {
			t.Fatal(err)
		}
		if info.Parts != 0 || info.Size != int64(len(data)) {
			t.Fatalf("info %+v", info)
		}
		if got := download(t, r, "spooled.bin"); !bytes.Equal(got, data) {
			t.Fatal("spooled object read back differs")
		}
	})

	t.Run("empty object", func(t *testing.T) {
		if _, err := r.UploadStream(ctx, bytes.NewReader(nil), "empty", "empty", "", false, 0); err != nil {
			t.Fatal(err)
		}
		if got := download(t, r, "empty"); len(got) != 0 {
			t.Fatalf("read back %d bytes", len(got))
		}
	})

	t.Run("missing key is NoSuchKey and a 404 to the API caller", func(t *testing.T) {
		_, err := r.DownloadStream(ctx, "no-such-object")
		var er *ErrorResponse
		if !errors.As(err, &er) || er.Code != "NoSuchKey" || er.StatusCode != http.StatusNotFound {
			t.Fatalf("got %v", err)
		}
		aepr, rec := newUploadRequest(t, nil, 0)
		aepr.Request = httptest.NewRequest(http.MethodGet, "/download", nil)
		_ = r.SendStreamObject(aepr, "no-such-object")
		if rec.Code != http.StatusNotFound {
			t.Fatalf("SendStreamObject status %d, want 404", rec.Code)
		}
	})

	t.Run("SendStreamObject streams the object", func(t *testing.T) {
		aepr, rec := newUploadRequest(t, nil, 0)
		aepr.Request = httptest.NewRequest(http.MethodGet, "/download", nil)
		if err := r.SendStreamObject(aepr, "first.txt"); err != nil {
			t.Fatal(err)
		}
		if rec.Body.String() != "first" || rec.Header().Get("Content-Length") != "5" {
			t.Fatalf("body %q, Content-Length %q", rec.Body.String(), rec.Header().Get("Content-Length"))
		}
	})

	t.Run("a wrong secret is refused", func(t *testing.T) {
		bad, _ := integrationStorage(t, "not-the-secret-key")
		bad.BucketName = r.BucketName
		_, err := bad.Client.GetObject(ctx, r.BucketName, "/first.txt")
		var er *ErrorResponse
		if !errors.As(err, &er) || er.StatusCode != http.StatusForbidden || er.Code != "SignatureDoesNotMatch" {
			t.Fatalf("%s: a request signed with a wrong secret gave %v, want 403 SignatureDoesNotMatch", server, err)
		}
	})

	if guard.sent == 0 {
		t.Fatal("no request went through the guard")
	}
	t.Logf("%s: %d requests sent, none with Content-MD5", server, guard.sent)
}
