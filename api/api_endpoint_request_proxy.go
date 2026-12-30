package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	neturl "net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
	utilsHttp "github.com/donnyhardyanto/dxlib/utils/http"
	utilsHttpClient "github.com/donnyhardyanto/dxlib/utils/http/client"
	utilsJson "github.com/donnyhardyanto/dxlib/utils/json"
)

func (aepr *DXAPIEndPointRequest) ProxyHTTPAPIClient(method string, url string, bodyParameterAsJSON utils.JSON, headers map[string]string) (statusCode int, r utils.JSON, err error) {
	statusCode, r, err = aepr.HTTPClient(method, url, bodyParameterAsJSON, headers)
	if err != nil {
		err = aepr.WriteResponseAndNewErrorf(http.StatusBadGateway, "", "PROXY_HTTP_API_CLIENT_ERROR:%v", err.Error())
		return statusCode, r, err
	}
	// HTTPClient already refuses anything but 200, so this only guards a future
	// change there: a status outside 2xx is not passed on as a success.
	if (statusCode < 200) || (statusCode >= 300) {
		s := ""
		if r != nil {
			s, _ = r["code"].(string)
		}
		err = aepr.WriteResponseAndNewErrorf(statusCode, "", "INVALID_PROXY_RESPONSE:%d %s", statusCode, s)
	}
	return statusCode, r, err
}

// The two http.Clients below take their Transport from utils/http/client, which
// is nil until an "http-client" configuration with a tls block is loaded. A nil
// Transport is what these had always had, so a consumer without that block
// sees the same bare client as before; with it, every proxy call presents the
// process's client certificate and verifies the upstream against the named
// trust source, from the one place that is configured.

// HTTPClientDoTimeout bounds one outbound exchange made by HTTPClientDo and
// HTTPClientDoBodyAsJSONString: the dial, the request, the response, and the
// body read that DumpResponse performs before returning.
//
// The zero value means no timeout, which is what every release up to and
// including v1.118.2 did -- so this changes nothing for a consumer that does not
// set it. A consumer that wants its proxy calls bounded assigns this once at
// start-up, before any request is served; it is not safe to change while
// requests are in flight.
//
// Without a bound, a downstream service that accepts the connection and never
// answers holds the calling handler's goroutine and its socket open for ever.
// The server's own WriteTimeout drops the *caller's* connection but does not
// unwind the handler, so every retry against a wedged downstream stacks another
// leaked goroutine.
//
// Keep any value below the server's WriteTimeoutSec (default 300), or the
// deadline passes before the 502 above can be written and the caller gets a torn
// connection instead of an answer.
var HTTPClientDoTimeout time.Duration

// appendQuery adds an encoded query to rawUrl. A query the url already carries
// is kept as it was written, and the new one follows it after '&'; a fragment
// stays at the end; with nothing to add, the url is returned unchanged, with no
// trailing '?'.
//
// The url and the query were joined with a bare '?', so a url that already held
// "?a=1" went out as "?a=1?b=2": the downstream read a as "1?b=2" and never saw b.
func appendQuery(rawUrl string, encodedQuery string) (string, error) {
	if encodedQuery == "" {
		return rawUrl, nil
	}
	u, err := neturl.Parse(rawUrl)
	if err != nil {
		return "", err
	}
	if u.RawQuery == "" {
		u.RawQuery = encodedQuery
	} else {
		u.RawQuery = u.RawQuery + "&" + encodedQuery
	}
	u.ForceQuery = false
	return u.String(), nil
}

func (aepr *DXAPIEndPointRequest) HTTPClientDo(method, url string, parameters utils.JSON, headers map[string]string) (response *http.Response, err error) {
	var client = utilsHttpClient.NewHTTPClient(HTTPClientDoTimeout)
	var request *http.Request
	effectiveUrl := url
	if method == "GET" {
		// Each key and value is escaped: joined raw, a value holding '&', '='
		// or '#' added parameters of its own or cut the rest off.
		query := neturl.Values{}
		for k, v := range parameters {
			query.Set(k, fmt.Sprintf("%v", v))
		}
		effectiveUrl, err = appendQuery(url, query.Encode())
		if err == nil {
			request, err = http.NewRequest(method, effectiveUrl, nil)
		}
	} else {
		var parametersAsJSONString []byte
		parametersAsJSONString, err = json.Marshal(parameters)
		if err != nil {
			err = aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "SHOULD_NOT_HAPPEN:ERROR_MARSHALLING_PARAMETER_TO_STRING:%v", err.Error())
			return nil, err
		}
		request, err = http.NewRequest(method, effectiveUrl, bytes.NewBuffer(parametersAsJSONString))
	}
	if err != nil {
		err = aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "ERROR_AT_CREATING_NEW_REQUEST:%v", outboundErrorText(err, url))
		return nil, err
	}
	if parameters != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	request.Header.Set("Cache-Control", "no-cache")
	for k, v := range headers {
		request.Header[k] = []string{v}
	}

	requestDump, err := outboundRequestDump(request)
	if err != nil {
		err = aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "ERROR_IN_DUMP_REQUEST:%v", err.Error())
		return nil, err
	}
	aepr.Log.Debugf("Send Request to %s:\n%s\n", outboundURLForLog(effectiveUrl), requestDump)

	response, err = client.Do(request)
	if err != nil {
		utilsHttpClient.LogHandshakeFailure(&aepr.Log, effectiveUrl, err)
		// 502, not 422. This is the exchange with the downstream service failing
		// -- refused, reset, or timed out -- not a caller sending something
		// unprocessable, and 422 sent an operator looking at the request body.
		//
		// The label was copied from the DumpRequest branch above; the one the
		// author intended is in the sibling function below, which handles this
		// same line correctly.
		//
		// This also unblocks three callers that already meant 502 and could not
		// say so: WriteResponse* is first-writer-wins, so the 422 written here
		// suppressed HTTPClient2's DIAL_ERROR, ProxyHTTPAPIClient's
		// PROXY_HTTP_API_CLIENT_ERROR, and any guarded fallback a consumer wrote
		// around this call.
		err = aepr.WriteResponseAndNewErrorf(http.StatusBadGateway, "", "ERROR_IN_MAKE_HTTP_REQUEST:%v", outboundErrorText(err, url))
		return nil, err
	}

	responseDump, err := outboundResponseDump(response)
	if err != nil {
		err = aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "ERROR_IN_DUMP_RESPONSE:%v", err.Error())
		return response, err
	}
	aepr.Log.Debugf("Response :\n%s\n", responseDump)
	return response, nil
}

func (aepr *DXAPIEndPointRequest) HTTPClientDoBodyAsJSONString(method, url string, parametersAsJSONString string, headers map[string]string) (response *http.Response, err error) {
	var client = utilsHttpClient.NewHTTPClient(HTTPClientDoTimeout)
	var request *http.Request
	effectiveUrl := url

	request, err = http.NewRequest(method, effectiveUrl, bytes.NewBuffer([]byte(parametersAsJSONString)))

	if err != nil {
		err = aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "ERROR_AT_CREATING_NEW_REQUEST:%v", outboundErrorText(err, url))
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Cache-Control", "no-cache")
	for k, v := range headers {
		request.Header[k] = []string{v}
	}

	requestDump, err := outboundRequestDump(request)
	if err != nil {
		err = aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "ERROR_IN_DUMP_REQUEST:%v", err.Error())
		return nil, err
	}
	aepr.Log.Debugf("Request :\n%s\n", requestDump)

	response, err = client.Do(request)
	if err != nil {
		utilsHttpClient.LogHandshakeFailure(&aepr.Log, effectiveUrl, err)
		err = aepr.WriteResponseAndNewErrorf(http.StatusBadGateway, "", "ERROR_IN_MAKE_HTTP_REQUEST:%v", outboundErrorText(err, url))
		return nil, err
	}

	responseDump, err := outboundResponseDump(response)
	if err != nil {
		err = aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "ERROR_IN_DUMP_RESPONSE:%v", err.Error())
		return response, err
	}
	aepr.Log.Debugf("Response :\n%s\n", responseDump)
	return response, nil
}

func (aepr *DXAPIEndPointRequest) HTTPClient(method, url string, parameters utils.JSON, headers map[string]string) (responseStatusCode int, responseAsJSON utils.JSON, err error) {
	responseStatusCode = 0
	r, err := aepr.HTTPClientDo(method, url, parameters, headers)
	if err != nil {
		return responseStatusCode, nil, err
	}
	if r == nil {
		err = aepr.Log.PanicAndCreateErrorf("HTTPClient: r is nil", "")
		return responseStatusCode, nil, err
	}

	responseStatusCode = r.StatusCode

	if r.StatusCode != http.StatusOK {
		err = aepr.Log.ErrorAndCreateErrorf("response status code is not 200 (%v)", r.StatusCode)
		return responseStatusCode, nil, err
	}
	responseAsJSON, err = utilsHttp.ResponseBodyToJSON(r)
	if err != nil {
		aepr.Log.Errorf(err, "Error in make HTTP request %+v", err)
		return responseStatusCode, nil, err
	}

	vAsString, err := utilsJson.PrettyPrint(utils.MaskForLog(responseAsJSON))
	if err != nil {
		aepr.Log.Errorf(err, "Error in make HTTP request %+v", err)
		return responseStatusCode, nil, err
	}
	aepr.Log.Debugf("Response data=%s", vAsString)

	return responseStatusCode, responseAsJSON, nil
}

func (aepr *DXAPIEndPointRequest) HTTPClient2(method, url string, parameters utils.JSON, headers map[string]string) (_responseStatusCode int, responseAsJSON utils.JSON, err error) {
	r, err := aepr.HTTPClientDo(method, url, parameters, headers)
	if err != nil {
		err = aepr.WriteResponseAndNewErrorf(http.StatusBadGateway,
			"DIAL_ERROR",
			"HTTPCLIENT2-0:DIAL_ERROR:ERROR=%v", err.Error())
		if r != nil {
			return r.StatusCode, nil, err
		} else {
			return 0, nil, err
		}
	}
	if r == nil {
		err = aepr.WriteResponseAndNewErrorf(http.StatusBadGateway, "", "HTTPCLIENT2-1:R_IS_NIL")
		return 0, nil, err
	}
	responseBodyAsBytes, err := io.ReadAll(r.Body)
	if err != nil {
		return r.StatusCode, nil, err
	}
	responseBodyAsString := string(responseBodyAsBytes)
	if r.StatusCode != http.StatusOK {
		err = aepr.WriteResponseAndNewErrorf(http.StatusBadGateway, "", "HTTPCLIENT2-0:PROXY_STATUS_%d", r.StatusCode)
		return r.StatusCode, nil, err
	}

	responseAsJSON, err = utils.StringToJSON(responseBodyAsString)
	if err != nil {
		err = aepr.WriteResponseAndNewErrorf(http.StatusBadGateway, "", "HTTPCLIENT2-0:RESPONSE_BODY_CANNOT_CONVERT_TO_JSON:%v", err.Error())
		return r.StatusCode, nil, err
	}

	vAsString, err := utilsJson.PrettyPrint(utils.MaskForLog(responseAsJSON))
	if err != nil {
		err = aepr.WriteResponseAndNewErrorf(http.StatusBadGateway, "", "SHOULD_NOT_HAPPEN:HTTPCLIENT2-0:ERROR_IN_JSON_PRETTY_PRINT:%v", err.Error())
		return r.StatusCode, nil, err
	}
	aepr.Log.Debugf("Response data=%s", vAsString)

	return r.StatusCode, responseAsJSON, nil
}

// outboundURLForLog is a URL as a log line or an answer may carry it: each query
// value masked by its name, the password of a user part masked, and a user part
// without a password masked whole, since it can be a token.
//
// It believes a URL that has a host. A password with a '/', '?' or '#' that
// nobody escaped can still give one, with a part of the password as its port or
// host (http://ana:12/34@host is the path /34@host of the host ana, port 12).
// That is what the call is sent to, nothing tells it from a real path with an
// '@', and it is written as it is.
func outboundURLForLog(rawUrl string) string {
	u, err := neturl.Parse(rawUrl)
	if err != nil || u.Host == "" {
		return unreadURLForLog(rawUrl)
	}
	var b strings.Builder
	if u.Scheme != "" {
		b.WriteString(u.Scheme + ":")
	}
	b.WriteString("//")
	if u.User != nil {
		if _, hasPassword := u.User.Password(); hasPassword {
			b.WriteString(neturl.User(u.User.Username()).String() + ":")
		}
		b.WriteString("***REDACTED***@")
	}
	b.WriteString(u.Host)
	path := u.EscapedPath()
	if u.RawQuery != "" {
		path += "?" + u.RawQuery
	}
	b.WriteString(maskedQueryForLog(path)) // a fragment is never sent
	return b.String()
}

// urlScheme is the start of a URL up to its "//", and plainAuthority a host with
// or without a port, as opposed to a user and a password.
var (
	urlScheme      = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9+.-]*://`)
	plainAuthority = regexp.MustCompile(`^(\[[^\]@]*\]|[^:@\[\]]*)(:[0-9]*)?$`)
)

// unreadURLForLog is outboundURLForLog for a URL that has no host or does not
// parse, so nothing says where a password in it ends. It keeps the scheme, and
// the address and the path only when it is sure of them. The query is left out.
func unreadURLForLog(rawUrl string) string {
	scheme := urlScheme.FindString(rawUrl)
	address, rest := rawUrl[len(scheme):], ""
	if i := strings.IndexAny(address, "?#"); i >= 0 {
		address, rest = address[:i], address[i:]
	}
	at := strings.LastIndex(address, "@")
	authority, _, _ := strings.Cut(address, "/")
	switch {
	case strings.Contains(rest, "@"): // the '?' or '#' can be a part of a password
		return scheme + "***REDACTED***"
	case at >= 0:
		return scheme + "***REDACTED***@" + address[at+1:]
	case plainAuthority.MatchString(authority):
		return scheme + address
	}
	return scheme + "***REDACTED***"
}

// outboundErrorText is the text of the error of an outbound call to rawUrl. Go
// repeats the whole URL in it, quoted and with the query; here it is
// outboundURLForLog's form. The reason of a URL that does not parse quotes a
// part of it, so that one is unreadURLReason's.
func outboundErrorText(err error, rawUrl string) string {
	text := err.Error()
	var urlErr *neturl.Error
	if !errors.As(err, &urlErr) {
		return text
	}
	if urlErr.Op == "parse" {
		// Not urlErr.URL: Go cuts it at the first '#'.
		return fmt.Sprintf("parse %q: %s: write a special character of the user name, the password or the path as its percent code, for example / as %%2F", outboundURLForLog(rawUrl), unreadURLReason(urlErr.Err))
	}
	if strings.HasPrefix(urlErr.Err.Error(), "failed to parse Location header") {
		return fmt.Sprintf("%s %q: the called service redirects to a URL in its Location header that does not parse; the URL is left out, it can hold a secret", urlErr.Op, outboundURLForLog(urlErr.URL))
	}
	if urlErr.URL != "" {
		text = strings.ReplaceAll(text, strconv.Quote(urlErr.URL), strconv.Quote(outboundURLForLog(urlErr.URL)))
	}
	return text
}

// unreadURLReason is why a URL, a query or a form does not parse, without the
// part of it that Go quotes in some of the reasons.
func unreadURLReason(err error) string {
	var escapeErr neturl.EscapeError
	var hostErr neturl.InvalidHostError
	text := err.Error()
	switch {
	case errors.As(err, &escapeErr):
		return "invalid URL escape"
	case errors.As(err, &hostErr):
		return "invalid character in host name"
	case strings.HasPrefix(text, "invalid port "):
		return "invalid port after host"
	case !strings.ContainsAny(text, "\"`") && !strings.HasPrefix(text, "invalid host: "):
		return text // a fixed text of net/url
	}
	return "the URL is not valid"
}

// outboundRequestDump renders an outbound request for a log the way httputil.DumpRequest does,
// request line, headers and body, except that a credential header's value is masked (the
// declared lists and the credential keywords, see utils.WriteHeadersForLog), and so are the
// query and the body (maskedQueryForLog, maskedBodyForLog). The body is read and put back, so
// the request can still be sent.
func outboundRequestDump(request *http.Request) (string, error) {
	var b strings.Builder
	reqURI := request.URL.RequestURI()
	switch {
	case reqURI == "":
		reqURI = "/"
	case request.URL.Host == "":
		// "http:user:password@host/x" or "http:/user:password@host/x": the user
		// part is in the path. The whole URL, since reqURI has no fragment and a
		// '#' in the password then hides the '@' that tells it is one.
		reqURI = unreadURLForLog(request.URL.String())
	}
	fmt.Fprintf(&b, "%s %s HTTP/%d.%d\r\n", request.Method, maskedQueryForLog(reqURI), request.ProtoMajor, request.ProtoMinor)
	if host := request.Host; host != "" || request.URL != nil {
		if host == "" {
			host = request.URL.Host
		}
		fmt.Fprintf(&b, "Host: %s\r\n", host)
	}
	b.WriteString(utils.WriteHeadersForLog(request.Header, map[string]bool{"Host": true}))
	b.WriteString("\r\n")
	if request.Body != nil && request.Body != http.NoBody {
		body, err := io.ReadAll(request.Body)
		if err != nil {
			return "", err
		}
		_ = request.Body.Close()
		request.Body = io.NopCloser(bytes.NewReader(body))
		b.WriteString(maskedBodyForLog(request.Header.Get("Content-Type"), body, math.MaxInt))
	}
	return b.String(), nil
}

// outboundResponseDump renders an upstream response for a log the way httputil.DumpResponse
// does, status line, headers and body, with a credential header's value masked (Set-Cookie
// among them) and the body masked (maskedBodyForLog). The body is read and put back, so the
// caller can still read it.
func outboundResponseDump(response *http.Response) (string, error) {
	var b strings.Builder
	status := response.Status
	if status == "" {
		status = fmt.Sprintf("%d %s", response.StatusCode, http.StatusText(response.StatusCode))
	}
	fmt.Fprintf(&b, "HTTP/%d.%d %s\r\n", response.ProtoMajor, response.ProtoMinor, status)
	b.WriteString(utils.WriteHeadersForLog(response.Header, nil))
	b.WriteString("\r\n")
	if response.Body != nil && response.Body != http.NoBody {
		body, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if err != nil {
			return "", err
		}
		response.Body = io.NopCloser(bytes.NewReader(body))
		b.WriteString(maskedBodyForLog(response.Header.Get("Content-Type"), body, math.MaxInt))
	}
	return b.String(), nil
}
