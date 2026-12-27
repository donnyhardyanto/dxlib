package object_storage

import (
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/internal/spanreason"
)

// A span goes to a trace collector, which more people can read than the
// objects. The path of an object can say whose it is and what is in it, so the
// status of a span is built only from the texts below.

// spanS3Codes are the error codes of S3 servers that go into a span. A code
// that is not here is left out: a server can write any text there.
var spanS3Codes = []string{
	"AccessDenied", "AuthorizationHeaderMalformed", "BadDigest", "BucketAlreadyExists", "BucketAlreadyOwnedByYou",
	"EntityTooLarge", "EntityTooSmall", "ExpiredToken", "IncompleteBody", "InternalError", "InvalidAccessKeyId",
	"InvalidArgument", "InvalidBucketName", "InvalidDigest", "InvalidPart", "InvalidPartOrder", "InvalidRequest",
	"InvalidTag", "InvalidToken", "KeyTooLongError", "MalformedXML", "MethodNotAllowed", "MissingContentLength",
	"NoSuchBucket", "NoSuchKey", "NoSuchUpload", "NotImplemented", "OperationAborted", "PermanentRedirect",
	"PreconditionFailed", "QuotaExceeded", "RequestTimeout", "RequestTimeTooSkewed", "ServiceUnavailable",
	"SignatureDoesNotMatch", "SlowDown", "TemporaryRedirect", "TooManyBuckets", "XAmzContentSHA256Mismatch",
}

// spanS3ClientErrors are the names S3Client starts its own errors with; the
// bucket and the path, or a tag of the object, follow them.
var spanS3ClientErrors = []string{
	"INVALID_TAGS", "INVALID_TAG_KEY", "INVALID_TAG_VALUE",
	"S3_MULTIPART_COMPLETE_ERROR", "S3_MULTIPART_INITIATE_ERROR", "S3_MULTIPART_PART_ERROR", "S3_READ_ERROR",
	"S3_REQUEST_BUILD_ERROR", "S3_REQUEST_ERROR", "S3_SHORT_BODY", "S3_SPOOL_ERROR", "S3_TOO_MANY_PARTS",
}

// spanErrorText is the status text of the span of a failed operation: the
// operation and the reason, never the path of the object. The caller of the
// operation still gets the whole error.
func spanErrorText(prefix, opName string, err error) string {
	return prefix + " " + opName + ": " + spanErrorReason(err)
}

func spanErrorReason(err error) string {
	var s3Err *ErrorResponse
	if errors.As(err, &s3Err) {
		text := fmt.Sprintf("S3 %s: HTTP %d", s3Err.Operation, s3Err.StatusCode)
		if s3Err.Code == "" {
			return text
		}
		if slices.Contains(spanS3Codes, s3Err.Code) || s3Err.Code == http.StatusText(s3Err.StatusCode) {
			return text + " " + s3Err.Code
		}
		return text + " (the code of the server is not a known one and is left out)"
	}

	reason, ok := spanreason.Of(err)
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		reason, ok = tooLarge.Error(), true
	}
	if !ok {
		reason = fmt.Sprintf("error of type %T; its text is left out, it can hold the path of the object", errors.Cause(err))
	}
	if name, _, _ := strings.Cut(err.Error(), ":"); slices.Contains(spanS3ClientErrors, name) {
		return name + ": " + reason
	}
	return reason
}
