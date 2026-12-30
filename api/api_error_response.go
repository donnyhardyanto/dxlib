package api

import (
	stderrors "errors"
	"fmt"
	"net/http"
	"net/netip"
	"regexp"
	"strings"

	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
)

// DXAPIError is an error that says how the request should be answered: the
// HTTP status, a reason code a client can branch on, the operation that
// failed, the underlying cause and what the caller can do next. A handler or
// middleware returns it (wrapped or not) and the route handler answers with
// its status and ErrorResponseBody, instead of the fixed 400 or 500 an
// untyped error gets.
type DXAPIError struct {
	StatusCode int
	Code       string
	Operation  string
	Cause      error
	Next       string
}

// NewAPIError returns a DXAPIError. code may be empty; the status text in
// upper snake case is used then (CONFLICT, SERVICE_UNAVAILABLE).
func NewAPIError(statusCode int, code string, operation string, cause error, next string) *DXAPIError {
	return &DXAPIError{StatusCode: statusCode, Code: code, Operation: operation, Cause: cause, Next: next}
}

func (e *DXAPIError) Error() string {
	return errorLine(e.Operation, causeText(e.Cause))
}

func (e *DXAPIError) Unwrap() error { return e.Cause }

// ResponseBody is the answer body for the error, see ErrorResponseBody. A DB
// error in the cause is named without its row values (responseCause).
func (e *DXAPIError) ResponseBody() utils.JSON {
	return ErrorResponseBody(e.StatusCode, e.Code, e.Operation, responseCause(e.Cause), e.Next)
}

func causeText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func errorLine(operation, cause string) string {
	switch {
	case operation == "":
		return cause
	case cause == "":
		return operation
	}
	return operation + ": " + cause
}

// statusCode returns the code for a status: its text in upper snake case.
func statusCode(statusCode int) string {
	text := http.StatusText(statusCode)
	if text == "" {
		return fmt.Sprintf("HTTP_%d", statusCode)
	}
	return strings.ToUpper(strings.NewReplacer(" ", "_", "-", "_", "'", "").Replace(text))
}

// ErrorResponseBody builds the body of an error answer:
//
//	error        the one line a caller shows, "<operation>: <cause>"
//	operation    what was being done when it failed
//	cause        the underlying error, with credentials masked (RedactErrorText)
//	next         what the caller can do next (left out when empty)
//	status_code  the HTTP status, as a number
//
// It also carries dxlib's older members, so existing clients keep working:
// status (the status text), reason (the code; the status text in upper snake
// case when code is empty) and reason_message (the same line as error).
func ErrorResponseBody(httpStatus int, code string, operation string, cause string, next string) utils.JSON {
	if code == "" {
		code = statusCode(httpStatus)
	}
	cause = RedactErrorText(cause)
	line := errorLine(operation, cause)
	if line == "" {
		line = code
	}
	body := utils.JSON{
		"error":          line,
		"operation":      operation,
		"cause":          cause,
		"status":         http.StatusText(httpStatus),
		"status_code":    httpStatus,
		"reason":         code,
		"reason_message": line,
	}
	if next != "" {
		body["next"] = next
	}
	return body
}

// credentialInText finds a credential written into error text as key=value or
// key: value, the way a DSN, a URL query or a wrapped config error carries
// one. The value is masked, the key is kept so the text still says what was
// wrong with it. maskCredentialPair decides which matches are credentials.
var credentialInText = regexp.MustCompile(`(?i)\b([a-z0-9_.-]*(password|passwd|pwd|secret|token|api[_-]?key|apikey|access[_-]?key|private[_-]?key|credential|session[_-]?key|authorization)[a-z0-9_.-]*)(\s*[=:]\s*)("[^"]*"|'[^']*'|[^\s&,;)"']+)`)

// bearerInText finds an HTTP authorization scheme and the word after it, with
// the Authorization header name when it is there.
var bearerInText = regexp.MustCompile(`(?i)(\bauthorization\s*[:=]\s*)?\b(bearer|basic)\s+([A-Za-z0-9._~+/=-]+)`)

// errorCodeKey is an error code in upper snake case (TOKEN_EXPIRED,
// SET_ENCRYPTION_SESSION_KEY_ERROR), which heads error text as "CODE: message".
var errorCodeKey = regexp.MustCompile(`^[A-Z0-9_]+$`)

// passwordKey is a key whose value is a password, often a plain word.
var passwordKey = regexp.MustCompile(`(?i)(password|passwd|pwd)`)

// userInfoInURL finds the password of a URL's user info (scheme://user:pass@host)
// up to the last '@' before the next white space, since a password that nobody
// escaped can have a '/' or an '@' in it. The user can be empty or have an '@'.
// It reads over a double quote, so maskURLPasswords gives it the text in pieces
// that end where a quoted URL ends.
var userInfoInURL = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://[^\s:/]*):\S+@`)

// quotedURL finds the start of a URL right after a double quote, with the
// backslashes that the quote has when the text was quoted again (\", \\\") and
// the "parse " of an error of net/url.
var quotedURL = regexp.MustCompile(`(\bparse )?(\\*)"[a-zA-Z][a-zA-Z0-9+.-]*://`)

// urlPartInReason finds the reasons of net/url for a URL that does not parse that
// quote a part of the URL, which can be a part of the password. addressPart finds
// the second part that the reason for an IPv6 address can quote.
var (
	urlPartInReason = regexp.MustCompile(`\b(invalid port|invalid character|invalid URL escape|invalid host: ParseAddr)[ (](\\*)"`)
	addressPart     = regexp.MustCompile(`^(: [^"\\(]*[^"\\( ]) \(at (\\*)"`)
)

// cutURLPartsInReasons takes the quoted part of the URL out of these reasons:
// invalid port ":x" after host becomes invalid port after host.
func cutURLPartsInReasons(s string) string {
	var b strings.Builder
	for {
		m := urlPartInReason.FindStringSubmatchIndex(s)
		if m == nil {
			b.WriteString(s)
			return b.String()
		}
		reason, start := s[m[2]:m[3]], s[m[3]:m[1]]
		b.WriteString(s[:m[3]])
		s = s[m[1]:]
		after, ok := afterQuoted(s, m[5]-m[4])
		switch reason {
		case "invalid port":
			ok = ok && strings.HasPrefix(after, " after host")
		case "invalid character": // encoding/json has this one too
			ok = ok && strings.HasPrefix(after, " in host name")
		case "invalid host: ParseAddr":
			after, ok = strings.CutPrefix(after, ")")
			if at := addressPart.FindStringSubmatchIndex(after); ok && at != nil {
				if rest, closed := afterQuoted(after[at[1]:], at[5]-at[4]); closed {
					b.WriteString(after[:at[3]])
					after = strings.TrimPrefix(rest, ")")
				}
			}
		}
		if ok {
			s = after
		} else {
			b.WriteString(start)
		}
	}
}

// afterQuoted is the text after the closing quote of a quoted string that s is in.
func afterQuoted(s string, backslashes int) (after string, ok bool) {
	end := closingQuote(s, backslashes)
	if end < 0 {
		return "", false
	}
	return s[end+backslashes+1:], true
}

// maskURLPasswords masks the password of each URL. A URL with a double quote right
// before it ends at its closing quote (closingQuoteOfURL), so its password can have
// a white space, and an '@' after that quote does not make the mask longer. Each
// other URL, also one with no closing quote, is masked by userInfoInURL.
func maskURLPasswords(s string) string {
	var masked, piece strings.Builder
	cut := false // a URL before this one has no closing quote, so this one is a part of it
	// noEnd has each number of backslashes with no closing quote in the rest of the
	// text. There is none after a later URL either, and a new search for each URL
	// would make the time grow with the square of the length.
	noEnd := map[int]bool{}
	for {
		m := quotedURL.FindStringSubmatchIndex(s)
		if m == nil {
			piece.WriteString(s)
			masked.WriteString(userInfoInURL.ReplaceAllString(piece.String(), "$1:***REDACTED***@"))
			return masked.String()
		}
		piece.WriteString(s[:m[1]])
		backslashes := m[5] - m[4]
		s = s[m[1]:]
		end := -1
		if !noEnd[backslashes] {
			end = closingQuoteOfURL(s, backslashes)
		}
		if end < 0 {
			noEnd[backslashes] = true
			cut = true
			continue
		}
		unparsed := m[2] >= 0 && strings.HasPrefix(s[end+backslashes+1:], ": ")
		url := s[:end]
		if from, to := passwordInURL(url, unparsed); to > from {
			url = url[:from] + "***REDACTED***" + url[to:]
		}
		piece.WriteString(url)
		s = s[end:]
		if !cut {
			masked.WriteString(userInfoInURL.ReplaceAllString(piece.String(), "$1:***REDACTED***@"))
			piece.Reset()
		}
	}
}

// closingQuoteOfURL is closingQuote for a URL. A text that was put in quotes with
// nothing escaped ("%s" and not %q) can have a quote of the password in it, so a
// quote ends the URL only at the end of the text or before a white space or one of
// , ; : . ) ] } " and \, which is what follows a quoted string in JSON and in prose.
func closingQuoteOfURL(s string, backslashes int) int {
	for from := 0; ; {
		end := closingQuote(s[from:], backslashes)
		if end < 0 {
			return -1
		}
		end += from
		from = end + backslashes + 1
		if from == len(s) || strings.IndexByte(" \t\r\n,;:.)]}\"\\", s[from]) >= 0 {
			return end
		}
	}
}

// closingQuote is where the text of a quoted string ends in s, or -1. backslashes
// is the number before its opening quote: 0, 1 when it was quoted again, then 3,
// 7 and so on. The closing quote has the same number. A quote inside the text has
// one more than two times as many, and a backslash at the end of the text adds
// two times the number plus two.
func closingQuote(s string, backslashes int) int {
	run := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			run++
			continue
		case '"':
			if run%(2*backslashes+2) == backslashes {
				return i - backslashes
			}
		}
		run = 0
	}
	return -1
}

// passwordInURL finds what to mask in a URL without its scheme: from after the
// first ':' to the last '@', and nothing (0, 0) without both or with a '/' before
// the ':'.
//
// For a URL that did not parse it is all the text after the ':', with or without
// an '@'. Go cuts such a URL at the first '#', so the '@' after the password can
// be gone, and the last '@' that is left can be one inside the password.
func passwordInURL(url string, unparsed bool) (from int, to int) {
	colon := strings.IndexAny(url, ":/")
	if unparsed && strings.HasPrefix(url, "[") {
		if i := strings.Index(url, "]"); i > 0 {
			if _, err := netip.ParseAddr(url[1:i]); err == nil { // an IPv6 host, not a user
				colon = i + 1
			}
		}
	}
	if colon < 0 || colon >= len(url) || url[colon] != ':' {
		return 0, 0
	}
	if unparsed {
		return colon + 1, len(url)
	}
	return colon + 1, strings.LastIndex(url, "@")
}

// looksLikeCredential answers whether a word is shaped like a generated
// credential rather than prose: it carries a digit or one of . _ ~ + / = - or
// is 20 characters or longer.
func looksLikeCredential(word string) bool {
	if len(word) >= 20 {
		return true
	}
	return strings.ContainsAny(word, "0123456789._~+/=-")
}

// maskCredentialPair masks the value of one credentialInText match. key=value
// is always a credential. key: value is also how error text names a code and
// its message ("TOKEN_EXPIRED: session expired") or explains itself in prose
// ("invalid token: signature mismatch"), so it is masked only when the key is
// not an upper snake case error code and the value is quoted, shaped like a
// credential (looksLikeCredential) or follows a password key.
func maskCredentialPair(match string) string {
	m := credentialInText.FindStringSubmatch(match)
	key, sep, value := m[1], m[3], m[4]
	if strings.Contains(sep, ":") {
		if errorCodeKey.MatchString(key) {
			return match
		}
		quoted := strings.HasPrefix(value, `"`) || strings.HasPrefix(value, "'")
		if !quoted && !passwordKey.MatchString(key) && !looksLikeCredential(value) {
			return match
		}
	}
	return key + sep + "***REDACTED***"
}

// maskAuthorization masks the credential of one bearerInText match: always
// after an Authorization header name, otherwise only a word shaped like a
// credential, so "Basic authentication failed" keeps its words.
func maskAuthorization(match string) string {
	m := bearerInText.FindStringSubmatch(match)
	header, scheme, value := m[1], m[2], m[3]
	if header == "" && !looksLikeCredential(value) {
		return match
	}
	return header + scheme + " ***REDACTED***"
}

// RedactErrorText masks credentials that error text can carry, so the text can
// go into a response or a log: values of key=value and key: value pairs whose
// key names a credential (see maskCredentialPair), Bearer and Basic
// credentials, and the password in a URL's user info. Everything else is left
// as it is.
//
// In a URL, the text from the ':' after the user to the last '@' before a white
// space is the password, also with a '/', '?', '#' or '@' in it. Nothing tells
// http://ana:12/34@host from a host with a port and a path, so
// http://host:8080/users/bob@example.com loses its port and path too, and
// http://host:8080/x,mail=bob@example.com all up to the '@'. A URL with a double
// quote right before it ends at its closing quote, so in JSON
// ("url":"http://host:8080/x","mail":"bob@example.com") the text after it stays.
// In the error of net/url for a URL that does not parse, all the text after that ':' is
// masked, also with no '@' in it: http://host:8080/%zz loses its port and path.
// The part of the URL that Go quotes in the reason goes too.
//
// Not masked:
//   - the rest of a password after a white space, when no double quotes are around
//     the URL;
//   - the rest of a password after a double quote that nobody escaped, when the URL
//     is in double quotes too and a white space or one of , ; : . ) ] } " \ follows
//     that quote ("http://ana:h",un@host"), since the URL seems to end there. With
//     such a quote in the user name ("http://an",a:hunter2@host") the whole password
//     stays. %q and JSON escape the quote, and then the password is masked;
//   - a password after a user name with a '/' that is not escaped
//     (http://an/a:hunter2@host), which reads as a host with a path, or, with no
//     double quotes around the URL, after a user name with a white space;
//   - a part of a password that the network code took for a port or a host and names
//     without the URL ("dial tcp 10.0.0.5:12").
//
// A caller that changes a URL before it writes it, so that the '@' after the
// password is gone, must mask it itself.
//
// It works on prose and is not a full masker: a key: value pair whose
// value is a plain word (no digit or punctuation) stays unless the key names a
// password, the first word after a password key is masked even when it is
// prose ("password: must be at least 8 characters"), and JSON in the text is
// not covered ("{\"token\":\"abc\"}" passes through, since the quote breaks the
// key match). A dependent that wraps an upstream body or JSON into an error
// should mask it before it does.
func RedactErrorText(s string) string {
	if s == "" {
		return s
	}
	s = maskURLPasswords(s)
	s = cutURLPartsInReasons(s)
	s = bearerInText.ReplaceAllStringFunc(s, maskAuthorization)
	s = credentialInText.ReplaceAllStringFunc(s, maskCredentialPair)
	return s
}

// writeErrorAnswer writes the answer for an error that reached the route
// handler: a DXAPIError in err's chain answers with its own status and body;
// any other error with defaultStatus, defaultCode, operation and next, its
// text as the cause. With withLogRef, the error_log_ref of the Error log line
// just written is added so a report can be matched to the log. Nothing is
// written when a response has already been sent.
func (aepr *DXAPIEndPointRequest) writeErrorAnswer(defaultStatus int, defaultCode string, operation string, err error, next string, withLogRef bool) {
	if aepr.ResponseHeaderSent {
		return
	}
	var body utils.JSON
	status := defaultStatus
	var apiErr *DXAPIError
	if errors.As(err, &apiErr) {
		status = apiErr.StatusCode
		body = apiErr.ResponseBody()
	} else {
		body = ErrorResponseBody(status, defaultCode, operation, responseCause(err), next)
	}
	errorLogRef := fmt.Sprintf("%d:%s", aepr.Log.LastErrorLogId, aepr.Log.LastErrorLogUid)
	if withLogRef {
		body["error_log_ref"] = errorLogRef
	}
	if status >= http.StatusInternalServerError && aepr.omitServerErrorCause() {
		cause := withheldCause
		if withLogRef {
			cause += " entry " + errorLogRef
		}
		operation, _ := body["operation"].(string)
		body["cause"] = cause
		body["error"] = errorLine(operation, cause)
		body["reason_message"] = body["error"]
	}
	aepr.ResponseStatusCode = status
	aepr.WriteResponseAsJSON(status, nil, body)
}

// WriteResponseAsAPIError answers the request with status and an error body
// (ErrorResponseBody) naming operation, the cause err and next, and logs the
// same line with the masked request dump (see logAndAnswerAPIError). A
// handler can use it to answer an error itself and return nil. Nothing is
// written when a response has already been sent; the log line is written
// either way.
func (aepr *DXAPIEndPointRequest) WriteResponseAsAPIError(statusCode int, operation string, err error, next string) {
	apiErr := NewAPIError(statusCode, "", operation, err, next)
	aepr.logAndAnswerAPIError("API_ERROR", apiErr, apiErr)
}

// logAndAnswerAPIError logs err, whose chain holds apiErr, with the masked
// request dump and answers with apiErr's status and body: at Error, with
// error_log_ref in the body, for a status of 500 or more; at Warn below it,
// since a refusal of the caller's request is not a fault of the server. The
// log line carries the whole chain with its stack trace (%+v of err) and the
// DB operation context when the chain holds one, since with
// omit-server-error-cause the log is the only place the full error lives.
// label heads the log line.
func (aepr *DXAPIEndPointRequest) logAndAnswerAPIError(label string, err error, apiErr *DXAPIError) {
	requestDump, err2 := aepr.RequestDumpAsString()
	if err2 != nil {
		requestDump = fmt.Sprintf("REQUEST_DUMP_ERROR: %v", err2)
	}
	decryptedDump := "\n\n" + aepr.DecryptedRequestDumpAsString()
	dbContextStr := dbContextLine(err)
	isServerFault := apiErr.StatusCode >= http.StatusInternalServerError
	if isServerFault {
		aepr.Log.Errorf(err, "%s:HTTP %d:%+v%s\nRaw Request:\n%s%s", label, apiErr.StatusCode, err, dbContextStr, requestDump, decryptedDump)
	} else {
		aepr.Log.Warnf("%s:HTTP %d:%+v%s\nRaw Request:\n%s%s", label, apiErr.StatusCode, err, dbContextStr, requestDump, decryptedDump)
	}
	aepr.writeErrorAnswer(apiErr.StatusCode, apiErr.Code, apiErr.Operation, apiErr, apiErr.Next, isServerFault)
}

// dbContextLine is the DB_CONTEXT log line (operation, table, masked data) of
// the DB error in err's chain, or "" when it holds none.
func dbContextLine(err error) string {
	var dbCtx dbContextCarrier
	if errors.As(err, &dbCtx) {
		return fmt.Sprintf("\nDB_CONTEXT: %s table=%s data=%s", dbCtx.DBOperation(), dbCtx.DBTableName(), dbCtx.DBMaskedDataString())
	}
	return ""
}

// omitServerErrorCause answers whether the request's API keeps the cause out
// of a 5xx answer (DXAPI.OmitServerErrorCause).
func (aepr *DXAPIEndPointRequest) omitServerErrorCause() bool {
	return aepr.EndPoint != nil && aepr.EndPoint.Owner != nil && aepr.EndPoint.Owner.OmitServerErrorCause
}

// rowDataInText finds the row values a DB error writes into its text
// (data={...}, set={...}, where={...}).
var rowDataInText = regexp.MustCompile(`\b(data|set|where)=\{[^{}]*(?:\{[^{}]*\}[^{}]*)*\}`)

// responseCause is err's text for an answer. The row values a DB error
// carries stay in the log: a DB error is named by its operation, table and the
// driver's error, and any data=, set= or where= block left in the text is
// replaced by a note that it is in the log.
func responseCause(err error) string {
	text := causeText(err)
	var dbCtx dbContextCarrier
	if errors.As(err, &dbCtx) {
		if dbErr, ok := dbCtx.(error); ok {
			short := fmt.Sprintf("DB_%s_ERROR table=%s", dbCtx.DBOperation(), dbCtx.DBTableName())
			if inner := stderrors.Unwrap(dbErr); inner != nil {
				short += ": " + inner.Error()
			}
			text = strings.Replace(text, dbErr.Error(), short, 1)
		}
	}
	return rowDataInText.ReplaceAllString(text, "$1=(values in the server log)")
}

// withheldCause is the cause a 5xx answer carries when its API keeps the error
// text out of it (DXAPI.OmitServerErrorCause).
const withheldCause = "withheld by this API's settings; the full error is in the server log"

// isBareCode answers whether s is a code with no error text in it: upper snake
// case (CANNOT_GET_ID_FROM_ROW) or the status text in upper case that the
// helpers default the code to ("BAD GATEWAY").
func isBareCode(s string, httpStatus int) bool {
	return errorCodeKey.MatchString(s) || (s != "" && s == strings.ToUpper(http.StatusText(httpStatus)))
}

// writeRefusal writes the answer of the older helpers (WriteResponseAndNewErrorf,
// WriteResponseAndLogAsError, WriteResponseAsError): status, status_code, reason
// (code, or the cause when code is empty, as WriteResponseAsError always
// answered) and reason_message (the cause), plus error, operation, cause and
// next as the route handler's error answers carry them. The cause loses any row
// values a DB error wrote into it and has its credentials masked. With
// DXAPI.OmitServerErrorCause a 5xx answer carries none of the error text: a
// code or cause that is a bare code (isBareCode) stays as it is, a cause with
// text is withheld and a code with text becomes the status code. With
// withLogRef (the helper has just logged at Error) the answer carries the
// error_log_ref of that log line, and a withheld cause names it. A 2xx status
// is answered as 500. Nothing is written when a response has already been sent.
func (aepr *DXAPIEndPointRequest) writeRefusal(httpStatus int, code string, cause string, withLogRef bool) {
	if aepr.ResponseHeaderSent {
		return
	}
	if (200 <= httpStatus) && (httpStatus < 300) {
		httpStatus = http.StatusInternalServerError
	}
	cause = RedactErrorText(rowDataInText.ReplaceAllString(cause, "$1=(values in the server log)"))
	code = RedactErrorText(rowDataInText.ReplaceAllString(code, "$1=(values in the server log)"))
	errorLogRef := fmt.Sprintf("%d:%s", aepr.Log.LastErrorLogId, aepr.Log.LastErrorLogUid)
	isServerFault := httpStatus >= http.StatusInternalServerError
	if isServerFault && aepr.omitServerErrorCause() {
		if !isBareCode(cause, httpStatus) {
			cause = withheldCause
			if withLogRef {
				cause += " entry " + errorLogRef
			}
		}
		// A caller may pass the error text as the code; only a bare code stays.
		if !isBareCode(code, httpStatus) {
			code = statusCode(httpStatus)
		}
	}
	if code == "" {
		code = cause
	}
	operation := aepr.operationName("handling")
	next := "correct the request as the cause says and send it again"
	if isServerFault {
		next = "the server failed while handling the request; the service's operator can find the full error and request in the log"
		if withLogRef {
			next = "the server failed while handling the request; send the error_log_ref to the service's operator, who can find the full error and request in the log"
		}
	}
	body := ErrorResponseBody(httpStatus, code, operation, cause, next)
	body["reason_message"] = cause
	if withLogRef {
		body["error_log_ref"] = errorLogRef
	}
	aepr.WriteResponseAsJSON(httpStatus, nil, body)
}
