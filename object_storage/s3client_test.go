package object_storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/core"
	"github.com/donnyhardyanto/dxlib/errors"
	dxlibOtel "github.com/donnyhardyanto/dxlib/otel"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// The signature examples of the AWS S3 documentation ("Signature Calculations
// for the Authorization Header", examples GET Object, GET Bucket Lifecycle
// and Get Bucket (List Objects)), virtual-hosted style.
func TestSignMatchesAWSExamples(t *testing.T) {
	c := &S3Client{Region: "us-east-1", AccessKey: "AKIAIOSFODNN7EXAMPLE", SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"}
	at := time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, url, rangeHeader, signedHeaders, signature string
	}{
		{"GET Object", "https://examplebucket.s3.amazonaws.com/test.txt", "bytes=0-9", "host;range;x-amz-content-sha256;x-amz-date", "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"},
		{"GET Bucket Lifecycle", "https://examplebucket.s3.amazonaws.com/?lifecycle=", "", "host;x-amz-content-sha256;x-amz-date", "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"},
		{"List Objects", "https://examplebucket.s3.amazonaws.com/?max-keys=2&prefix=J", "", "host;x-amz-content-sha256;x-amz-date", "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, tc.url, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Host = req.URL.Host
			if tc.rangeHeader != "" {
				req.Header.Set("Range", tc.rangeHeader)
			}
			c.sign(req, emptySHA256, at)
			want := "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=" +
				tc.signedHeaders + ", Signature=" + tc.signature
			if got := req.Header.Get("Authorization"); got != want {
				t.Fatalf("Authorization\n got %s\nwant %s", got, want)
			}
		})
	}
}

func TestS3EncodePathKeepsSlashesAndEncodesOnce(t *testing.T) {
	for in, want := range map[string]string{
		"/bucket//a.bin":       "/bucket//a.bin",
		"/b/dir/laporan é.pdf": "/b/dir/laporan%20%C3%A9.pdf",
		"/b/a+b=c&d%e":         "/b/a%2Bb%3Dc%26d%25e",
		"/b/x~y_z-1.2":         "/b/x~y_z-1.2",
	} {
		if got := s3EncodePath(in); got != want {
			t.Errorf("s3EncodePath(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNewS3ClientRefusesSchemeAndPath(t *testing.T) {
	for _, ep := range []string{"", "http://host:9000", "host:9000/path", "host?x"} {
		if _, err := NewS3Client(ep, S3ClientOptions{}); err == nil {
			t.Errorf("NewS3Client(%q) accepted", ep)
		}
	}
	c, err := NewS3Client("host:9000", S3ClientOptions{})
	if err != nil || c.Region != DefaultRegion {
		t.Fatalf("NewS3Client(host:9000) = %+v, %v", c, err)
	}
}

// memS3 is an in-memory S3 server for the calls the client makes. Every
// request is checked: no Content-MD5, and x-amz-content-sha256 equal to the
// SHA-256 of the body received.
type memS3 struct {
	t                 *testing.T
	mu                sync.Mutex
	buckets           map[string]bool
	objects           map[string][]byte
	headers           map[string]http.Header
	uploads           map[string]map[int][]byte
	nextUpload        int
	aborted           int
	failPart          int    // answer 500 to this part number
	completeErrorBody string // answer CompleteMultipartUpload 200 with this body
	requests          []string
}

func newMemS3(t *testing.T) *memS3 {
	return &memS3{t: t, buckets: map[string]bool{}, objects: map[string][]byte{}, headers: map[string]http.Header{}, uploads: map[string]map[int][]byte{}}
}

func (m *memS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests = append(m.requests, r.Method+" "+r.URL.RawPath+"?"+r.URL.RawQuery)
	if v := r.Header.Get("Content-Md5"); v != "" {
		m.t.Errorf("%s %s sent Content-MD5 %q", r.Method, r.URL, v)
	}
	sum := sha256.Sum256(body)
	if got := r.Header.Get("X-Amz-Content-Sha256"); got != hex.EncodeToString(sum[:]) {
		m.t.Errorf("%s %s: x-amz-content-sha256 %q is not the SHA-256 of the %d bytes received", r.Method, r.URL, got, len(body))
	}
	if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=") {
		m.t.Errorf("%s %s: not signed with SigV4: %q", r.Method, r.URL, r.Header.Get("Authorization"))
	}
	p := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key, _ := strings.Cut(p, "/")
	q := r.URL.Query()
	xmlError := func(status int, code string) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>`+code+`</Code><Message>`+code+` from memS3</Message><Key>`+key+`</Key></Error>`)
	}
	switch {
	case key == "" && r.Method == http.MethodHead:
		if !m.buckets[bucket] {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	case key == "" && r.Method == http.MethodPut:
		m.buckets[bucket] = true
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodPost && q.Has("uploads"):
		m.nextUpload++
		id := "up" + strconv.Itoa(m.nextUpload)
		m.uploads[id] = map[int][]byte{}
		m.headers[p] = r.Header.Clone()
		_, _ = io.WriteString(w, `<InitiateMultipartUploadResult><UploadId>`+id+`</UploadId></InitiateMultipartUploadResult>`)
	case r.Method == http.MethodPut && q.Has("uploadId"):
		n, _ := strconv.Atoi(q.Get("partNumber"))
		if n == m.failPart {
			xmlError(http.StatusInternalServerError, "InternalError")
			return
		}
		m.uploads[q.Get("uploadId")][n] = body
		w.Header().Set("ETag", `"part`+strconv.Itoa(n)+`"`)
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodPost && q.Has("uploadId"):
		if m.completeErrorBody != "" {
			_, _ = io.WriteString(w, m.completeErrorBody)
			return
		}
		var c completeMultipartUpload
		if err := xml.Unmarshal(body, &c); err != nil {
			xmlError(http.StatusBadRequest, "MalformedXML")
			return
		}
		parts := m.uploads[q.Get("uploadId")]
		var all []byte
		for i, cp := range c.Parts {
			if cp.PartNumber != i+1 || cp.ETag != `"part`+strconv.Itoa(i+1)+`"` {
				xmlError(http.StatusBadRequest, "InvalidPart")
				return
			}
			all = append(all, parts[cp.PartNumber]...)
		}
		m.objects[p] = all
		_, _ = io.WriteString(w, `<CompleteMultipartUploadResult><ETag>"whole"</ETag></CompleteMultipartUploadResult>`)
	case r.Method == http.MethodDelete && q.Has("uploadId"):
		m.aborted++
		delete(m.uploads, q.Get("uploadId"))
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPut:
		m.objects[p] = body
		m.headers[p] = r.Header.Clone()
		w.Header().Set("ETag", `"single"`)
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodGet:
		data, ok := m.objects[p]
		if !ok {
			xmlError(http.StatusNotFound, "NoSuchKey")
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.Header().Set("X-Amz-Meta-Filename", "stored.bin")
		_, _ = w.Write(data)
	default:
		xmlError(http.StatusNotImplemented, "NotImplemented")
	}
}

func newMemStorage(t *testing.T) (*DXObjectStorage, *memS3) {
	t.Helper()
	m := newMemS3(t)
	srv := httptest.NewServer(m)
	t.Cleanup(srv.Close)
	c, err := NewS3Client(strings.TrimPrefix(srv.URL, "http://"), S3ClientOptions{AccessKey: "a", SecretKey: "s"})
	if err != nil {
		t.Fatal(err)
	}
	return &DXObjectStorage{NameId: "files", BucketName: "bucket", BasePath: "/", Client: c, Connected: true, IsConfigured: true}, m
}

// onlyReader hides any Seek or WriterTo of the reader under it.
type onlyReader struct{ io.Reader }

func TestPutObjectSingleMultipartAndSpooled(t *testing.T) {
	r, m := newMemStorage(t)
	saved := UnknownSizePartSizeBytes
	UnknownSizePartSizeBytes = 1024
	t.Cleanup(func() { UnknownSizePartSizeBytes = saved })

	payload := bytes.Repeat([]byte("0123456789"), 260) // 2600 bytes: 3 parts of 1024
	for _, tc := range []struct {
		name             string
		size             int64
		disableMultipart bool
		parts            int
	}{
		{"known size, multipart", int64(len(payload)), false, 3},
		{"unknown size, multipart", -1, false, 3},
		{"unknown size, single PUT spooled", -1, true, 0},
		{"known size, single PUT spooled", int64(len(payload)), true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := strings.ReplaceAll(tc.name, " ", "_") + ".bin"
			info, err := r.UploadStream(context.Background(), onlyReader{bytes.NewReader(payload)}, name, "orig name.bin", "application/x-test", tc.disableMultipart, tc.size)
			if err != nil {
				t.Fatalf("UploadStream: %v", err)
			}
			if info.Size != int64(len(payload)) || info.Parts != tc.parts {
				t.Fatalf("info %+v, want size %d and %d parts", info, len(payload), tc.parts)
			}
			key := "bucket//" + name
			if !bytes.Equal(m.objects[key], payload) {
				t.Fatalf("stored %d bytes under %q, want the %d sent", len(m.objects[key]), key, len(payload))
			}
			h := m.headers[key]
			if h.Get("Content-Type") != "application/x-test" || h.Get("X-Amz-Tagging") != "original-filename=orig+name.bin" {
				t.Fatalf("content type %q, tagging %q", h.Get("Content-Type"), h.Get("X-Amz-Tagging"))
			}
		})
	}
	if !m.buckets["bucket"] {
		t.Fatal("the bucket was not created on the first upload")
	}

	small := []byte("small")
	info, err := r.UploadStream(context.Background(), bytes.NewReader(small), "s.bin", "s.bin", "", false, int64(len(small)))
	if err != nil || info.Parts != 0 || string(m.objects["bucket//s.bin"]) != "small" {
		t.Fatalf("small upload: %+v, %v", info, err)
	}
	if _, err := r.UploadStream(context.Background(), bytes.NewReader(nil), "empty.bin", "empty.bin", "", false, 0); err != nil {
		t.Fatalf("empty upload: %v", err)
	}
	if _, err := r.UploadStream(context.Background(), bytes.NewReader(small), "short.bin", "short.bin", "", false, 10); err == nil || !strings.Contains(err.Error(), "S3_SHORT_BODY") {
		t.Fatalf("a body shorter than its size: %v", err)
	}
}

func TestPutObjectAbortsAFailedMultipartUpload(t *testing.T) {
	r, m := newMemStorage(t)
	m.buckets["bucket"] = true
	m.failPart = 2
	_, err := r.Client.PutObject(context.Background(), "bucket", "k", onlyReader{bytes.NewReader(make([]byte, 3000))}, -1, PutObjectOptions{PartSize: 1024})
	var er *ErrorResponse
	if err == nil || !errors.As(err, &er) || er.Code != "InternalError" || er.StatusCode != 500 {
		t.Fatalf("want the part's InternalError, got %v", err)
	}
	if m.aborted != 1 || len(m.uploads) != 0 {
		t.Fatalf("aborted %d, %d uploads left", m.aborted, len(m.uploads))
	}

	m.failPart = 0
	m.completeErrorBody = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>InternalError</Code><Message>complete failed</Message></Error>`
	_, err = r.Client.PutObject(context.Background(), "bucket", "k", onlyReader{bytes.NewReader(make([]byte, 3000))}, -1, PutObjectOptions{PartSize: 1024})
	if err == nil || !errors.As(err, &er) || er.Operation != "CompleteMultipartUpload" || er.Message != "complete failed" {
		t.Fatalf("a 200 answer with an <Error> body was taken as success: %v", err)
	}
	if m.aborted != 2 {
		t.Fatalf("aborted %d, want 2", m.aborted)
	}
}

func TestPutObjectPartSizeGrowsPastTenThousandParts(t *testing.T) {
	r, m := newMemStorage(t)
	m.buckets["bucket"] = true
	// 10001 parts of 1 KiB would be needed; the part size grows to 1 MiB.
	size := int64(10001 * 1024)
	info, err := r.Client.PutObject(context.Background(), "bucket", "big", onlyReader{bytes.NewReader(make([]byte, size))}, size, PutObjectOptions{PartSize: 1024})
	if err != nil || info.Parts != 10 || info.Size != size {
		t.Fatalf("info %+v, %v; want 10 parts of 1 MiB", info, err)
	}
}

func TestSendStreamObjectMissingKeyIs404(t *testing.T) {
	r, _ := newMemStorage(t)
	aepr, rec := newUploadRequest(t, nil, 0)
	aepr.Request = httptest.NewRequest(http.MethodGet, "/download", nil)
	if err := r.SendStreamObject(aepr, "nothing-here"); err == nil {
		t.Fatal("a missing object was sent")
	}
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "OBJECT_NOT_FOUND") {
		t.Fatalf("status %d body %q, want 404 OBJECT_NOT_FOUND", rec.Code, rec.Body.String())
	}
}

func TestBucketExistsAndErrors(t *testing.T) {
	r, m := newMemStorage(t)
	ok, err := r.Client.BucketExists(context.Background(), "nope")
	if ok || err != nil {
		t.Fatalf("BucketExists(missing) = %v, %v; want false, nil", ok, err)
	}
	m.buckets["yes"] = true
	if ok, err := r.Client.BucketExists(context.Background(), "yes"); !ok || err != nil {
		t.Fatalf("BucketExists(present) = %v, %v", ok, err)
	}
	_, err = r.Client.GetObject(context.Background(), "yes", "missing")
	var er *ErrorResponse
	if !errors.As(err, &er) || er.Code != "NoSuchKey" || er.StatusCode != 404 || !strings.Contains(err.Error(), "NoSuchKey") {
		t.Fatalf("GetObject(missing) = %v", err)
	}
}

func TestStorageTypeNames(t *testing.T) {
	if Minio != S3 || S3 != DXObjectStorageType(1) {
		t.Fatalf("Minio = %d, S3 = %d; both must be 1, Minio's old value", Minio, S3)
	}
	for in, want := range map[string]DXObjectStorageType{"s3": S3, "S3": S3, "minio": S3, "MinIO": S3, "gcs": UnknownObjectStorageType, "": UnknownObjectStorageType} {
		if got := StringToDXObjectStorageType(in); got != want {
			t.Errorf("StringToDXObjectStorageType(%q) = %v, want %v", in, got, want)
		}
	}
	if S3.String() != "s3" {
		t.Fatalf("S3.String() = %q", S3.String())
	}
}

func TestTracingNamesDefaultAndDeprecatedOptIn(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	savedTP := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	savedEnabled := core.IsOtelEnabled
	core.IsOtelEnabled = true
	if dxlibOtel.HTTPClientDuration == nil {
		if err := dxlibOtel.InitMetrics(); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		otel.SetTracerProvider(savedTP)
		core.IsOtelEnabled = savedEnabled
		UseDeprecatedMinioTracingNames = false
	})

	r, m := newMemStorage(t)
	m.objects["bucket//o"] = []byte("x")
	for _, tc := range []struct {
		deprecated                     bool
		tracer, span, attrPrefix, peer string
	}{
		{false, "dxlib.object_storage", "object_storage.GetObject", "object_storage", "s3"},
		{true, "dxlib.minio", "minio.GetObject", "minio", "minio"},
	} {
		UseDeprecatedMinioTracingNames = tc.deprecated
		before := len(rec.Ended())
		o, err := r.DownloadStream(context.Background(), "o")
		if err != nil {
			t.Fatal(err)
		}
		_ = o.Close()
		spans := rec.Ended()[before:]
		if len(spans) != 1 {
			t.Fatalf("deprecated=%v: %d spans, want exactly 1", tc.deprecated, len(spans))
		}
		s := spans[0]
		if s.Name() != tc.span || s.InstrumentationScope().Name != tc.tracer {
			t.Fatalf("deprecated=%v: span %q from %q, want %q from %q", tc.deprecated, s.Name(), s.InstrumentationScope().Name, tc.span, tc.tracer)
		}
		var keys []string
		got := map[string]string{}
		for _, a := range s.Attributes() {
			keys = append(keys, string(a.Key))
			got[string(a.Key)] = a.Value.Emit()
		}
		sort.Strings(keys)
		if got[tc.attrPrefix+".operation"] != "GetObject" || got[tc.attrPrefix+".bucket"] != "bucket" || got["peer.service"] != tc.peer {
			t.Fatalf("deprecated=%v: attributes %v", tc.deprecated, got)
		}
		other := "minio."
		if tc.deprecated {
			other = "object_storage."
		}
		for _, k := range keys {
			if strings.HasPrefix(k, other) {
				t.Fatalf("deprecated=%v: attribute %q of the other naming", tc.deprecated, k)
			}
		}
	}
}

func TestUploadWithATagS3RefusesIsStoredWithoutTags(t *testing.T) {
	r, m := newMemStorage(t)
	for _, tc := range []struct {
		original string
		tagging  string
	}{
		{"report (1).pdf", ""},
		{"laporan é&x.pdf", ""},
		{"report 1+x=y_a.b:c/d@e.pdf", "original-filename=report+1%2Bx%3Dy_a.b%3Ac%2Fd%40e.pdf"},
	} {
		if _, err := r.UploadStream(context.Background(), bytes.NewReader([]byte("x")), "t.bin", tc.original, "", false, 1); err != nil {
			t.Fatalf("%q: UploadStream: %v", tc.original, err)
		}
		if got := m.headers["bucket//t.bin"].Get("X-Amz-Tagging"); got != tc.tagging {
			t.Fatalf("%q: tagging %q, want %q", tc.original, got, tc.tagging)
		}
	}
}

func TestCheckUserTags(t *testing.T) {
	long := strings.Repeat("a", 257)
	many := map[string]string{}
	for i := 0; i < 11; i++ {
		many[fmt.Sprintf("k%d", i)] = "v"
	}
	for _, tc := range []struct {
		tags map[string]string
		ok   bool
	}{
		{map[string]string{"original-filename": "a b+c-d=e.f_g:h/i@j"}, true},
		{map[string]string{"k": ""}, true},
		{map[string]string{"k": "a (1)"}, false},
		{map[string]string{"k": "é"}, false},
		{map[string]string{"k": long}, false},
		{map[string]string{"": "v"}, false},
		{many, false},
	} {
		if err := CheckUserTags(tc.tags); (err == nil) != tc.ok {
			t.Fatalf("CheckUserTags(%v) = %v, want ok=%v", tc.tags, err, tc.ok)
		}
	}
}
