package object_storage

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/log"
)

// S3Client speaks the part of the S3 API that object_storage uses (bucket
// exists, make bucket, put object, get object) to any S3-compatible server.
// Requests are signed with AWS Signature Version 4 and every payload is hashed
// with SHA-256 (x-amz-content-sha256). No request carries Content-MD5 and no
// code path computes an MD5.
//
// Addressing is path-style (scheme://endpoint/bucket/key) and the key is sent
// as given, slashes included, so objects written by earlier dxlib releases keep
// their names.
type S3Client struct {
	Endpoint   string // host or host:port, no scheme and no path
	Secure     bool   // https when true
	Region     string // signing region; "us-east-1" when empty
	AccessKey  string
	SecretKey  string
	HTTPClient *http.Client // http.DefaultClient's transport when nil

	now func() time.Time // the clock; replaced in tests
}

// S3ClientOptions are the settings NewS3Client takes.
type S3ClientOptions struct {
	AccessKey  string
	SecretKey  string
	Secure     bool
	Region     string
	HTTPClient *http.Client
}

// DefaultRegion is the signing region used when none is configured. Most
// S3-compatible servers accept any region and default to this one.
const DefaultRegion = "us-east-1"

// s3MaxParts is the largest number of parts S3 accepts in one multipart upload.
const s3MaxParts = 10000

// emptySHA256 is the SHA-256 of an empty payload, in hex.
const emptySHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// NewS3Client returns a client for the S3-compatible server at endpoint
// (host or host:port, without a scheme).
func NewS3Client(endpoint string, opts S3ClientOptions) (*S3Client, error) {
	if endpoint == "" {
		return nil, errors.New("S3_ENDPOINT_EMPTY: the address of the object storage server is empty")
	}
	if strings.Contains(endpoint, "://") || strings.ContainsAny(endpoint, "/?#") {
		return nil, errors.Errorf("S3_ENDPOINT_INVALID:%s: give host or host:port only, without a scheme or a path (use_ssl selects https)", endpoint)
	}
	region := opts.Region
	if region == "" {
		region = DefaultRegion
	}
	return &S3Client{
		Endpoint:   endpoint,
		Secure:     opts.Secure,
		Region:     region,
		AccessKey:  opts.AccessKey,
		SecretKey:  opts.SecretKey,
		HTTPClient: opts.HTTPClient,
	}, nil
}

// ErrorResponse is an error answer of the S3 server: its HTTP status and, when
// the server sent an XML body, its code and message (NoSuchKey, NoSuchBucket,
// SignatureDoesNotMatch, AccessDenied...).
type ErrorResponse struct {
	StatusCode int    `xml:"-"`
	Code       string `xml:"Code"`
	Message    string `xml:"Message"`
	BucketName string `xml:"BucketName"`
	Key        string `xml:"Key"`
	Resource   string `xml:"Resource"`
	RequestID  string `xml:"RequestId"`
	Operation  string `xml:"-"`
}

func (e *ErrorResponse) Error() string {
	msg := fmt.Sprintf("S3 %s: HTTP %d %s", e.Operation, e.StatusCode, e.Code)
	if e.Message != "" {
		msg += ": " + e.Message
	}
	if e.BucketName != "" || e.Key != "" {
		msg += fmt.Sprintf(" (bucket %q, key %q)", e.BucketName, e.Key)
	}
	if e.RequestID != "" {
		msg += " request " + e.RequestID
	}
	return msg
}

// UploadInfo describes an object PutObject stored.
type UploadInfo struct {
	Bucket   string
	Key      string
	ETag     string
	Size     int64
	UploadID string // set when the object went up in parts
	Parts    int    // number of parts; 0 for a single PUT
}

// ObjectInfo describes an object GetObject returned.
type ObjectInfo struct {
	Key          string
	Size         int64 // -1 when the server sent no length
	ContentType  string
	ETag         string
	LastModified time.Time
	// UserMetadata holds the x-amz-meta-* headers, keyed by the name after the
	// prefix in lower case, values decoded from RFC 2047 when so encoded.
	UserMetadata map[string]string
}

// Object is the body of a GetObject answer: read it, then close it.
type Object struct {
	body io.ReadCloser
	info ObjectInfo
}

func (o *Object) Read(p []byte) (int, error) { return o.body.Read(p) }

// Close releases the connection the object is read from.
func (o *Object) Close() error { return o.body.Close() }

// Stat returns what the server said about the object in the GET answer.
func (o *Object) Stat() (ObjectInfo, error) { return o.info, nil }

// PutObjectOptions are the settings of one PutObject.
type PutObjectOptions struct {
	ContentType string
	// UserTags go in x-amz-tagging.
	UserTags map[string]string
	// DisableMultipart sends the object in one PUT. A body longer than one part
	// is spooled to a temporary file first so its SHA-256 can be signed.
	DisableMultipart bool
	// PartSize is the size of each part of a multipart upload, and the most
	// memory one upload holds. 0 takes UnknownSizePartSizeBytes; it grows when
	// a known size would need more than 10000 parts.
	PartSize uint64
}

func (c *S3Client) httpClient() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}
	return http.DefaultClient
}

func (c *S3Client) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

// canonicalHost is the Host header and the signed host: the endpoint without
// the scheme's default port.
func (c *S3Client) canonicalHost() string {
	h := c.Endpoint
	if c.Secure {
		h = strings.TrimSuffix(h, ":443")
	} else {
		h = strings.TrimSuffix(h, ":80")
	}
	return h
}

// s3EncodePath encodes a path the way S3 signs it: every byte but the
// unreserved ones (A-Z a-z 0-9 - _ . ~) and "/" is percent-encoded, once.
func s3EncodePath(p string) string {
	var b strings.Builder
	for i := 0; i < len(p); i++ {
		ch := p[i]
		if ch == '/' || isUnreserved(ch) {
			b.WriteByte(ch)
		} else {
			fmt.Fprintf(&b, "%%%02X", ch)
		}
	}
	return b.String()
}

func s3EncodeQueryComponent(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if isUnreserved(ch) {
			b.WriteByte(ch)
		} else {
			fmt.Fprintf(&b, "%%%02X", ch)
		}
	}
	return b.String()
}

func isUnreserved(ch byte) bool {
	return (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') ||
		ch == '-' || ch == '_' || ch == '.' || ch == '~'
}

// canonicalQuery sorts the query by name and encodes it as SigV4 wants; it is
// also the query string sent, so what is signed is what goes on the wire.
func canonicalQuery(q url.Values) string {
	if len(q) == 0 {
		return ""
	}
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		vs := append([]string(nil), q[k]...)
		sort.Strings(vs)
		for _, v := range vs {
			parts = append(parts, s3EncodeQueryComponent(k)+"="+s3EncodeQueryComponent(v))
		}
	}
	return strings.Join(parts, "&")
}

// newRequest builds a request for bucket/key (key may be empty) with the
// query given. The path is the bucket, a slash, and the key as it is.
func (c *S3Client) newRequest(ctx context.Context, method, bucket, key string, query url.Values, body io.Reader) (*http.Request, error) {
	scheme := "http"
	if c.Secure {
		scheme = "https"
	}
	p := "/" + bucket
	if key != "" {
		p += "/" + key
	}
	u := &url.URL{Scheme: scheme, Host: c.Endpoint, Path: p, RawPath: s3EncodePath(p), RawQuery: canonicalQuery(query)}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return nil, errors.Wrapf(err, "S3_REQUEST_BUILD_ERROR:%s %s", method, p)
	}
	req.Host = c.canonicalHost()
	return req, nil
}

func hmacSHA256(key []byte, data string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(data))
	return m.Sum(nil)
}

// sign adds the SigV4 Authorization header to req. payloadHash is the hex
// SHA-256 of the body. The signed headers are host, content-type, range and
// every x-amz-* header present.
func (c *S3Client) sign(req *http.Request, payloadHash string, t time.Time) {
	t = t.UTC()
	amzDate := t.Format("20060102T150405Z")
	date := t.Format("20060102")
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	headers := map[string]string{"host": req.Host}
	for k, vs := range req.Header {
		lk := strings.ToLower(k)
		if strings.HasPrefix(lk, "x-amz-") || lk == "content-type" || lk == "range" {
			trimmed := make([]string, len(vs))
			for i, v := range vs {
				trimmed[i] = strings.Join(strings.Fields(v), " ")
			}
			headers[lk] = strings.Join(trimmed, ",")
		}
	}
	names := make([]string, 0, len(headers))
	for k := range headers {
		names = append(names, k)
	}
	sort.Strings(names)
	var canonHeaders strings.Builder
	for _, k := range names {
		canonHeaders.WriteString(k + ":" + headers[k] + "\n")
	}
	signedHeaders := strings.Join(names, ";")

	canonicalRequest := strings.Join([]string{
		req.Method,
		req.URL.EscapedPath(),
		req.URL.RawQuery,
		canonHeaders.String(),
		signedHeaders,
		payloadHash,
	}, "\n")
	crHash := sha256.Sum256([]byte(canonicalRequest))
	scope := date + "/" + c.Region + "/s3/aws4_request"
	stringToSign := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + hex.EncodeToString(crHash[:])

	k := hmacSHA256([]byte("AWS4"+c.SecretKey), date)
	k = hmacSHA256(k, c.Region)
	k = hmacSHA256(k, "s3")
	k = hmacSHA256(k, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(k, stringToSign))

	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+c.AccessKey+"/"+scope+
		", SignedHeaders="+signedHeaders+", Signature="+signature)
}

// do signs and sends req and turns any answer of 300 or over into an
// *ErrorResponse. The caller closes the body of a successful answer.
func (c *S3Client) do(req *http.Request, payloadHash, operation, bucket, key string) (*http.Response, error) {
	c.sign(req, payloadHash, c.clock())
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return nil, errors.Wrapf(err, "S3_REQUEST_ERROR:%s %s/%s", operation, bucket, key)
	}
	if resp.StatusCode >= 300 {
		defer resp.Body.Close()
		return nil, readErrorResponse(resp, operation, bucket, key)
	}
	return resp, nil
}

func readErrorResponse(resp *http.Response, operation, bucket, key string) *ErrorResponse {
	e := &ErrorResponse{}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if len(bytes.TrimSpace(body)) > 0 {
		_ = xml.Unmarshal(body, e)
	}
	e.StatusCode = resp.StatusCode
	e.Operation = operation
	if e.Code == "" {
		// A HEAD answer has no body: name the status.
		switch resp.StatusCode {
		case http.StatusNotFound:
			if key == "" {
				e.Code = "NoSuchBucket"
			} else {
				e.Code = "NoSuchKey"
			}
		case http.StatusForbidden:
			e.Code = "AccessDenied"
		default:
			e.Code = http.StatusText(resp.StatusCode)
		}
		if e.Message == "" && len(body) > 0 {
			e.Message = strings.TrimSpace(string(body))
		}
	}
	if e.BucketName == "" {
		e.BucketName = bucket
	}
	if e.Key == "" {
		e.Key = key
	}
	if e.RequestID == "" {
		e.RequestID = resp.Header.Get("X-Amz-Request-Id")
	}
	return e
}

// BucketExists asks the server whether bucket exists (HEAD bucket). A 404 is
// false with no error; any other failure is an error.
func (c *S3Client) BucketExists(ctx context.Context, bucket string) (bool, error) {
	req, err := c.newRequest(ctx, http.MethodHead, bucket, "", nil, nil)
	if err != nil {
		return false, err
	}
	resp, err := c.do(req, emptySHA256, "BucketExists", bucket, "")
	if err != nil {
		var er *ErrorResponse
		if errors.As(err, &er) && er.StatusCode == http.StatusNotFound {
			return false, nil
		}
		return false, err
	}
	_ = resp.Body.Close()
	return true, nil
}

// MakeBucket creates bucket in the client's region.
func (c *S3Client) MakeBucket(ctx context.Context, bucket string) error {
	var body []byte
	if c.Region != DefaultRegion {
		body = []byte(`<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LocationConstraint>` +
			xmlEscape(c.Region) + `</LocationConstraint></CreateBucketConfiguration>`)
	}
	req, err := c.newRequest(ctx, http.MethodPut, bucket, "", nil, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.ContentLength = int64(len(body))
	resp, err := c.do(req, sha256Hex(body), "MakeBucket", bucket, "")
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

func xmlEscape(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

func sha256Hex(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// GetObject fetches bucket/key. A missing key is an *ErrorResponse with Code
// "NoSuchKey".
func (c *S3Client) GetObject(ctx context.Context, bucket, key string) (*Object, error) {
	req, err := c.newRequest(ctx, http.MethodGet, bucket, key, nil, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.do(req, emptySHA256, "GetObject", bucket, key)
	if err != nil {
		return nil, err
	}
	info := ObjectInfo{
		Key:          key,
		Size:         resp.ContentLength,
		ContentType:  resp.Header.Get("Content-Type"),
		ETag:         strings.Trim(resp.Header.Get("ETag"), `"`),
		UserMetadata: map[string]string{},
	}
	if lm := resp.Header.Get("Last-Modified"); lm != "" {
		if t, err := http.ParseTime(lm); err == nil {
			info.LastModified = t
		}
	}
	var dec mime.WordDecoder
	for k, vs := range resp.Header {
		lk := strings.ToLower(k)
		if !strings.HasPrefix(lk, "x-amz-meta-") || len(vs) == 0 {
			continue
		}
		v := vs[0]
		if d, err := dec.DecodeHeader(v); err == nil {
			v = d
		}
		info.UserMetadata[strings.TrimPrefix(lk, "x-amz-meta-")] = v
	}
	return &Object{body: resp.Body, info: info}, nil
}

// PutObject stores what reader yields as bucket/key. size is the length when
// known, or -1. An object that fits one part goes up in one PUT; a longer one
// goes up in parts of opts.PartSize, each hashed with SHA-256 before it is
// sent, so one upload holds at most one part in memory. With
// DisableMultipart a longer object is spooled to a temporary file instead.
func (c *S3Client) PutObject(ctx context.Context, bucket, key string, reader io.Reader, size int64, opts PutObjectOptions) (UploadInfo, error) {
	partSize := int64(opts.PartSize)
	if partSize <= 0 {
		partSize = int64(UnknownSizePartSizeBytes)
	}
	if size > 0 && (size+partSize-1)/partSize > s3MaxParts {
		const mib = 1 << 20
		partSize = ((size+s3MaxParts-1)/s3MaxParts + mib - 1) / mib * mib
	}
	if size >= 0 {
		reader = io.LimitReader(reader, size)
	}
	first := partSize
	if size >= 0 && size < first {
		first = size
	}
	buf := make([]byte, first)
	n, err := io.ReadFull(reader, buf)
	complete := false
	switch {
	case err == io.EOF || err == io.ErrUnexpectedEOF:
		complete = true
	case err != nil:
		return UploadInfo{}, errors.Wrapf(err, "S3_READ_ERROR:%s/%s", bucket, key)
	case size >= 0 && int64(n) == size:
		complete = true
	}
	buf = buf[:n]
	if complete {
		if size >= 0 && int64(n) != size {
			return UploadInfo{}, errors.Errorf("S3_SHORT_BODY:%s/%s: the body ended after %d of %d bytes", bucket, key, n, size)
		}
		return c.putSingle(ctx, bucket, key, bytes.NewReader(buf), int64(n), sha256Hex(buf), opts)
	}
	if opts.DisableMultipart {
		return c.putSpooled(ctx, bucket, key, buf, reader, size, opts)
	}
	return c.putMultipart(ctx, bucket, key, buf, partSize, reader, size, opts)
}

func (c *S3Client) setPutHeaders(req *http.Request, opts PutObjectOptions) {
	if opts.ContentType != "" {
		req.Header.Set("Content-Type", opts.ContentType)
	}
	if len(opts.UserTags) > 0 {
		// A tag set S3 would refuse is left off and the object is stored
		// without it, as minio-go did, so a file name such as "report (1).pdf"
		// does not fail the upload; the warning names why.
		if err := CheckUserTags(opts.UserTags); err != nil {
			log.Log.Warnf("OBJECT_STORAGE_TAGS_SKIPPED: %s %s: stored without tags: %v", req.Method, req.URL.Path, err)
			return
		}
		q := url.Values{}
		for k, v := range opts.UserTags {
			q.Set(k, v)
		}
		req.Header.Set("X-Amz-Tagging", q.Encode())
	}
}

// S3 object tag limits: at most 10 tags, a key of 1 to 128 characters, a value
// of up to 256, both from letters, digits, space and + - = . _ : / @.
const (
	maxObjectTags     = 10
	maxTagKeyLength   = 128
	maxTagValueLength = 256
)

var validTagText = regexp.MustCompile(`^[a-zA-Z0-9+\-._:/@ =]+$`)

// CheckUserTags reports the first tag of tags that S3 would refuse, or nil.
func CheckUserTags(tags map[string]string) error {
	if len(tags) > maxObjectTags {
		return errors.Errorf("INVALID_TAGS: %d tags, at most %d allowed", len(tags), maxObjectTags)
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if n := utf8.RuneCountInString(k); n == 0 || n > maxTagKeyLength || !validTagText.MatchString(k) {
			return errors.Errorf("INVALID_TAG_KEY: %q: 1 to %d of letters, digits, space and + - = . _ : / @", k, maxTagKeyLength)
		}
		v := tags[k]
		if v == "" {
			continue
		}
		if utf8.RuneCountInString(v) > maxTagValueLength || !validTagText.MatchString(v) {
			return errors.Errorf("INVALID_TAG_VALUE: tag %q value %q: up to %d of letters, digits, space and + - = . _ : / @", k, v, maxTagValueLength)
		}
	}
	return nil
}

func (c *S3Client) putSingle(ctx context.Context, bucket, key string, body io.Reader, length int64, payloadHash string, opts PutObjectOptions) (UploadInfo, error) {
	req, err := c.newRequest(ctx, http.MethodPut, bucket, key, nil, body)
	if err != nil {
		return UploadInfo{}, err
	}
	req.ContentLength = length
	if length == 0 {
		req.Body = http.NoBody
	}
	c.setPutHeaders(req, opts)
	resp, err := c.do(req, payloadHash, "PutObject", bucket, key)
	if err != nil {
		return UploadInfo{}, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return UploadInfo{Bucket: bucket, Key: key, ETag: strings.Trim(resp.Header.Get("ETag"), `"`), Size: length}, nil
}

// putSpooled writes first and the rest of reader to a temporary file while
// hashing it, then sends the file in one PUT.
func (c *S3Client) putSpooled(ctx context.Context, bucket, key string, first []byte, rest io.Reader, size int64, opts PutObjectOptions) (UploadInfo, error) {
	f, err := os.CreateTemp("", "dxlib-object-storage-*")
	if err != nil {
		return UploadInfo{}, errors.Wrapf(err, "S3_SPOOL_ERROR:%s/%s: cannot create the temporary file", bucket, key)
	}
	defer func() {
		_ = f.Close()
		_ = os.Remove(f.Name())
	}()
	h := sha256.New()
	w := io.MultiWriter(f, h)
	if _, err := w.Write(first); err != nil {
		return UploadInfo{}, errors.Wrapf(err, "S3_SPOOL_ERROR:%s/%s: writing %s", bucket, key, f.Name())
	}
	n, err := io.Copy(w, rest)
	if err != nil {
		return UploadInfo{}, errors.Wrapf(err, "S3_READ_ERROR:%s/%s", bucket, key)
	}
	total := int64(len(first)) + n
	if size >= 0 && total != size {
		return UploadInfo{}, errors.Errorf("S3_SHORT_BODY:%s/%s: the body ended after %d of %d bytes", bucket, key, total, size)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return UploadInfo{}, errors.Wrapf(err, "S3_SPOOL_ERROR:%s/%s: rewinding %s", bucket, key, f.Name())
	}
	return c.putSingle(ctx, bucket, key, f, total, hex.EncodeToString(h.Sum(nil)), opts)
}

type initiateMultipartUploadResult struct {
	UploadID string `xml:"UploadId"`
}

type completedPart struct {
	PartNumber int    `xml:"PartNumber"`
	ETag       string `xml:"ETag"`
}

type completeMultipartUpload struct {
	XMLName xml.Name        `xml:"CompleteMultipartUpload"`
	Parts   []completedPart `xml:"Part"`
}

type completeMultipartUploadResult struct {
	XMLName xml.Name
	ETag    string `xml:"ETag"`
	ErrorResponse
}

func (c *S3Client) putMultipart(ctx context.Context, bucket, key string, first []byte, partSize int64, rest io.Reader, size int64, opts PutObjectOptions) (info UploadInfo, err error) {
	// Create the upload; content type and tags go here, as on a single PUT.
	req, err := c.newRequest(ctx, http.MethodPost, bucket, key, url.Values{"uploads": {""}}, nil)
	if err != nil {
		return UploadInfo{}, err
	}
	c.setPutHeaders(req, opts)
	resp, err := c.do(req, emptySHA256, "CreateMultipartUpload", bucket, key)
	if err != nil {
		return UploadInfo{}, err
	}
	var initiated initiateMultipartUploadResult
	decErr := xml.NewDecoder(resp.Body).Decode(&initiated)
	_ = resp.Body.Close()
	if decErr != nil || initiated.UploadID == "" {
		return UploadInfo{}, errors.Errorf("S3_MULTIPART_INITIATE_ERROR:%s/%s: no UploadId in the answer (%v)", bucket, key, decErr)
	}
	uploadID := initiated.UploadID
	defer func() {
		if err != nil {
			if abortErr := c.abortMultipart(bucket, key, uploadID); abortErr != nil {
				log.Log.Warnf("S3_MULTIPART_ABORT_ERROR:%s/%s upload %s: the parts stay on the server until its lifecycle rule removes them: %s (the upload failed with: %s)", bucket, key, uploadID, abortErr.Error(), err.Error())
			}
		}
	}()

	var parts []completedPart
	total := int64(0)
	buf := first
	scratch := make([]byte, partSize)
	for {
		if len(parts) >= s3MaxParts {
			return UploadInfo{}, errors.Errorf("S3_TOO_MANY_PARTS:%s/%s: more than %d parts of %d bytes", bucket, key, s3MaxParts, partSize)
		}
		number := len(parts) + 1
		preq, err := c.newRequest(ctx, http.MethodPut, bucket, key,
			url.Values{"partNumber": {strconv.Itoa(number)}, "uploadId": {uploadID}}, bytes.NewReader(buf))
		if err != nil {
			return UploadInfo{}, err
		}
		preq.ContentLength = int64(len(buf))
		presp, err := c.do(preq, sha256Hex(buf), "UploadPart", bucket, key)
		if err != nil {
			return UploadInfo{}, err
		}
		_, _ = io.Copy(io.Discard, presp.Body)
		_ = presp.Body.Close()
		etag := presp.Header.Get("ETag")
		if etag == "" {
			return UploadInfo{}, errors.Errorf("S3_MULTIPART_PART_ERROR:%s/%s: part %d answered with no ETag", bucket, key, number)
		}
		parts = append(parts, completedPart{PartNumber: number, ETag: etag})
		total += int64(len(buf))

		n, rerr := io.ReadFull(rest, scratch)
		if rerr != nil && rerr != io.EOF && rerr != io.ErrUnexpectedEOF {
			return UploadInfo{}, errors.Wrapf(rerr, "S3_READ_ERROR:%s/%s", bucket, key)
		}
		if n == 0 {
			break
		}
		buf = scratch[:n]
	}
	if size >= 0 && total != size {
		return UploadInfo{}, errors.Errorf("S3_SHORT_BODY:%s/%s: the body ended after %d of %d bytes", bucket, key, total, size)
	}

	body, merr := xml.Marshal(completeMultipartUpload{Parts: parts})
	if merr != nil {
		return UploadInfo{}, errors.Wrapf(merr, "S3_MULTIPART_COMPLETE_ERROR:%s/%s", bucket, key)
	}
	creq, err := c.newRequest(ctx, http.MethodPost, bucket, key, url.Values{"uploadId": {uploadID}}, bytes.NewReader(body))
	if err != nil {
		return UploadInfo{}, err
	}
	creq.ContentLength = int64(len(body))
	creq.Header.Set("Content-Type", "application/xml")
	cresp, err := c.do(creq, sha256Hex(body), "CompleteMultipartUpload", bucket, key)
	if err != nil {
		return UploadInfo{}, err
	}
	cbody, rerr := io.ReadAll(io.LimitReader(cresp.Body, 1<<20))
	_ = cresp.Body.Close()
	if rerr != nil {
		return UploadInfo{}, errors.Wrapf(rerr, "S3_MULTIPART_COMPLETE_ERROR:%s/%s: reading the answer", bucket, key)
	}
	// The server may answer 200 and still fail the upload, in an <Error> body.
	var result completeMultipartUploadResult
	if err := xml.Unmarshal(cbody, &result); err != nil {
		return UploadInfo{}, errors.Wrapf(err, "S3_MULTIPART_COMPLETE_ERROR:%s/%s: the answer is not XML: %q", bucket, key, truncate(string(cbody), 256))
	}
	if result.XMLName.Local == "Error" {
		e := result.ErrorResponse
		e.StatusCode = cresp.StatusCode
		e.Operation = "CompleteMultipartUpload"
		if e.BucketName == "" {
			e.BucketName = bucket
		}
		if e.Key == "" {
			e.Key = key
		}
		return UploadInfo{}, &e
	}
	return UploadInfo{Bucket: bucket, Key: key, ETag: strings.Trim(result.ETag, `"`), Size: total, UploadID: uploadID, Parts: len(parts)}, nil
}

// abortMultipart drops an unfinished upload so its parts do not stay on the
// server. It runs on its own short deadline: the upload's context may be the
// reason it failed.
func (c *S3Client) abortMultipart(bucket, key, uploadID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := c.newRequest(ctx, http.MethodDelete, bucket, key, url.Values{"uploadId": {uploadID}}, nil)
	if err != nil {
		return err
	}
	resp, err := c.do(req, emptySHA256, "AbortMultipartUpload", bucket, key)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
