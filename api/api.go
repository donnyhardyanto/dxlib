package api

import (
	"context"
	"fmt"
	stdlog "log"
	"log/slog"
	"runtime/debug"

	"github.com/donnyhardyanto/dxlib"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/newrelic/go-agent/v3/newrelic"

	"net"
	"net/http"
	"strings"
	"sync"
	"time"
	_ "time/tzdata"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	dxlibConfiguration "github.com/donnyhardyanto/dxlib/configuration"
	"github.com/donnyhardyanto/dxlib/core"
	"github.com/donnyhardyanto/dxlib/log"
	dxlibOtel "github.com/donnyhardyanto/dxlib/otel"
	"github.com/donnyhardyanto/dxlib/utils"

	utilsHttp "github.com/donnyhardyanto/dxlib/utils/http"
	utilsJSON "github.com/donnyhardyanto/dxlib/utils/json"
	utilsTLS "github.com/donnyhardyanto/dxlib/utils/tls"
)

const (
	DXAPIDefaultWriteTimeoutSec = 300
	DXAPIDefaultReadTimeoutSec  = 300
)

var UseResponseDataObject = true

// LogExecutionTrace logs execution trace information for Grafana monitoring
// phase: route_start, preprocess_start, preprocess_end, middleware_start, middleware_end, execute_start, execute_end, response_write, route_end
func LogExecutionTrace(ctx context.Context, phase string, requestId string, endpoint string, method string, startTime time.Time, statusCode int, errMsg string) {
	LogExecutionTraceWithStack(ctx, phase, requestId, endpoint, method, startTime, statusCode, errMsg, "")
}

// LogExecutionTraceWithStack logs execution trace information with optional stack trace for Grafana monitoring
func LogExecutionTraceWithStack(ctx context.Context, phase string, requestId string, endpoint string, method string, startTime time.Time, statusCode int, errMsg string, stackTrace string) {
	spanCtx := trace.SpanFromContext(ctx).SpanContext()
	traceId := spanCtx.TraceID().String()
	spanId := spanCtx.SpanID().String()

	durationMs := float64(time.Since(startTime).Microseconds()) / 1000.0

	attrs := []any{
		slog.String("trace_id", traceId),
		slog.String("span_id", spanId),
		slog.String("request_id", requestId),
		slog.String("phase", phase),
		slog.String("endpoint", endpoint),
		slog.String("method", method),
		slog.Float64("duration_ms", durationMs),
		slog.Int("status_code", statusCode),
	}

	if errMsg != "" {
		attrs = append(attrs, slog.String("error", errMsg))
	}

	if stackTrace != "" {
		attrs = append(attrs, slog.String("stack_trace", stackTrace))
	}

	slog.Info("EXECUTION_TRACE", attrs...)
}

type DXAPIAuditLogEntry struct {
	StartTime    time.Time `json:"start_time,omitempty"`
	EndTime      time.Time `json:"end_time,omitempty"`
	IPAddress    string    `json:"ip_address,omitempty"`
	UserId       string    `json:"user_id,omitempty"`
	UserUid      string    `json:"user_uid,omitempty"`
	UserLoginId  string    `json:"user_loginid,omitempty"`
	UserFullName string    `json:"user_fullname,omitempty"`
	APIURL       string    `json:"api_url,omitempty"`
	APITitle     string    `json:"api_title,omitempty"`
	Method       string    `json:"method,omitempty"`
	StatusCode   int       `json:"status_code,omitempty"`
	ErrorMessage string    `json:"error_message,omitempty"`
	// PeerIdentity is the caller as named by the verified client certificate,
	// when the request arrived over mTLS; empty otherwise. Under direct mTLS
	// there is no proxy in front to set X-Proxy-Client-IP, so IPAddress above
	// is whatever the caller put in X-Forwarded-For and this field is the one
	// that was actually authenticated. See GetIPAddress.
	PeerIdentity string `json:"peer_identity,omitempty"`
}

type DXAuditLogHandler func(ctx context.Context, oldAuditLogId int64, parameters *DXAPIAuditLogEntry) (newAuditLogId int64, err error)

type DXAPI struct {
	Version                      string
	NameId                       string
	Address                      string
	WriteTimeoutSec              int
	ReadTimeoutSec               int
	ShutdownTimeoutSec           int    // seconds a stop waits for the requests that still run ("shutdown-timeout-sec"); below 1 = a stop signal does not wait
	CORSAllowedOrigins           string // comma-separated allowed websites, for the CORS headers and for who may open a WebSocket endpoint (LIBRARY.md); empty or "*" = allow all
	EnableBrowserSecurityHeaders bool   // when true, adds X-Content-Type-Options, HSTS, X-Frame-Options
	EndPoints                    []DXAPIEndPoint
	RawHandlers                  []struct {
		Pattern string
		Handler http.Handler
	}
	// TLS is the server's TLS state, built from the "tls" block beside
	// "address" in the api configuration. nil means the block is absent and the
	// listener is plaintext, exactly as before the block existed. A block with
	// enabled=false leaves this non-nil with a nil Config, so the settings can
	// still be reported.
	TLS *utilsTLS.DXServerTLS
	// RuntimeIsActive is true from StartAndWait until its server has stopped.
	// dxlib reads and writes it under runtimeMu; read it from elsewhere only
	// when no start or shutdown can be running.
	RuntimeIsActive          bool
	runtimeMu                sync.Mutex
	HTTPServer               *http.Server
	Log                      log.DXLog
	Context                  context.Context
	Cancel                   context.CancelFunc
	OnAuditLogStart          DXAuditLogHandler
	OnAuditLogUserIdentified DXAuditLogHandler
	OnAuditLogEnd            DXAuditLogHandler

	// ProblemDetailsEnabled answers every refusal (status 400 and above) with an
	// RFC 9457 problem document (application/problem+json) instead of
	// {status, status_code, reason, reason_message}. Off by default.
	ProblemDetailsEnabled bool
	// ProblemTypeBaseURI is put in front of the reason code to name a problem
	// type, as in "https://example.com/problems/" + "UNIQUE_FIELD_VIOLATION".
	ProblemTypeBaseURI string
	// OmitServerErrorCause keeps the underlying error text out of a 5xx answer,
	// for an API that faces callers who must not see table names, SQL or hosts.
	// The answer still names the operation, what to do next and the
	// error_log_ref; its cause says where the full error is logged. A 4xx answer
	// always carries its cause. Off by default ("omit-server-error-cause"): an
	// API answers the cause unless its configuration sets the key to true, so
	// the real reason reaches the caller; an internet-facing service turns it on.
	OmitServerErrorCause bool
	// EchoRawRequest lets oam.EchoHandler answer the request as received: every
	// header value, the query, the request URI and the body, unmasked. With it
	// off the echo is the masked form, oam.MaskedRequest, whatever the debug
	// override for logs says: this is the only switch to a raw echo. Off by default
	// ("echo-raw-request"), and unsafe behind a proxy or gateway that adds
	// headers on the way in (a signed internal token, gateway auth headers,
	// X-Forwarded-*, routing headers): the caller gets them back, and a script
	// that can read the answer reads the Cookie header, HttpOnly or not.
	// oam.Ping never echoes the request, whatever this says.
	EchoRawRequest bool
	// OuterMiddleware, when set, wraps the whole request multiplexer: the
	// server's handler becomes OuterMiddleware(mux), so it sees every request
	// before dxlib or Go's ServeMux answers anything. That includes the 200
	// dxlib gives every OPTIONS request, the redirect the ServeMux gives a path
	// it cleans ("//x", "/a/../b") or a subtree path without its slash ("/ui"
	// when "/ui/" is registered), the ServeMux's 404, and "OPTIONS *", which
	// the server then hands to this handler instead of answering it itself. A
	// guard that refuses by client address or Host name goes here, so neither
	// dxlib nor the ServeMux answers a request before it refuses. What net/http
	// refuses before calling any handler (a failed TLS handshake, an
	// unparsable request, HTTP/1.1 without Host, headers too large) never
	// reaches it. It is read once, by
	// StartAndWait: set it before the API starts (before StartAll); a change
	// after that has no effect. The guard runs before routing, so r.Pattern
	// is still empty. Returning a nil handler makes StartAndWait fail with
	// OUTER_MIDDLEWARE_RETURNED_NIL. nil keeps the server as before.
	OuterMiddleware func(next http.Handler) http.Handler

	// allowedOrigins is CORSAllowedOrigins as StartAndWait read it; nil allows
	// every website.
	allowedOrigins map[string]bool
}

// parseAllowedOrigins reads a CORSAllowedOrigins list. nil, for an empty list
// or "*", allows every website.
func parseAllowedOrigins(list string) map[string]bool {
	if list == "" || list == "*" {
		return nil
	}
	origins := strings.Split(list, ",")
	allowed := make(map[string]bool, len(origins))
	for _, o := range origins {
		allowed[strings.TrimSpace(o)] = true
	}
	return allowed
}

var SpecFormat = "MarkDown"

func (a *DXAPI) APIHandlerPrintSpec(aepr *DXAPIEndPointRequest) (err error) {
	s, err := a.PrintSpec()
	if err != nil {
		return err
	}
	aepr.WriteResponseAsString(http.StatusOK, nil, s)
	return err
}

func (a *DXAPI) PrintSpec() (s string, err error) {
	s = "# API: " + a.NameId + "\n\n\n"
	s += "## Version " + a.Version + "\n\n"
	for _, v := range a.EndPoints {
		spec, err := v.PrintSpec()
		if err != nil {
			return "", err
		}
		s += spec + "\n"
	}
	return s, nil
}

type DXAPIManager struct {
	Context           context.Context
	Cancel            context.CancelFunc
	APIs              map[string]*DXAPI
	ErrorGroup        *errgroup.Group
	ErrorGroupContext context.Context

	// stopRequested is closed by StopAll: the shutdown goroutine StartAll
	// adds to the group waits on it as well as on ErrorGroupContext, whose
	// cancel belongs to the caller.
	stopRequested chan struct{}
	stopOnce      sync.Once
}

func (am *DXAPIManager) NewAPI(nameId string) (*DXAPI, error) {
	ctx, cancel := context.WithCancel(am.Context)
	a := DXAPI{
		Version:   "1.0.0",
		NameId:    nameId,
		EndPoints: []DXAPIEndPoint{},
		Context:   ctx,
		Cancel:    cancel,
		Log:       log.NewLog(&log.Log, ctx, nameId),
	}
	am.APIs[nameId] = &a
	return &a, nil
}

func (am *DXAPIManager) LoadFromConfiguration(configurationNameId string) (err error) {
	configuration, ok := dxlibConfiguration.Manager.Configurations[configurationNameId]
	if !ok {
		return log.Log.FatalAndCreateErrorf("configuration '%s' not found", configurationNameId)
	}
	for k, v := range *configuration.Data {
		_, ok := v.(utils.JSON)
		if !ok {
			return log.Log.FatalAndCreateErrorf("Cannot read %s as JSON", k)
		}
		apiObject, err := am.NewAPI(k)
		if err != nil {
			return err
		}
		err = apiObject.ApplyConfigurations(configurationNameId)
		if err != nil {
			return err
		}
	}
	return nil

}
func (am *DXAPIManager) StartAll(errorGroup *errgroup.Group, errorGroupContext context.Context) error {
	am.ErrorGroup = errorGroup
	am.ErrorGroupContext = errorGroupContext
	am.stopRequested = make(chan struct{})
	am.stopOnce = sync.Once{}
	stopRequested := am.stopRequested

	am.ErrorGroup.Go(func() error {
		select {
		case <-am.ErrorGroupContext.Done():
		case <-stopRequested:
		}
		log.Log.Info("API Manager shutting down... start")
		// At the same time: one API that waits must not keep another one open
		// for new requests, nor add its wait to the other's.
		var shutdowns sync.WaitGroup
		for _, v := range am.APIs {
			shutdowns.Go(func() {
				// Logged and not returned: the group's result is about serving.
				if err := v.StartShutdown(); err != nil {
					log.Log.Warnf("API_SHUTDOWN_NOT_COMPLETE:API=%s:ADDRESS=%s:SHUTDOWN_TIMEOUT_SEC=%d:%v: the stop goes on while requests still run", v.NameId, v.Address, v.ShutdownTimeoutSec, err)
				}
			})
		}
		shutdowns.Wait()
		log.Log.Info("API Manager shutting down... done")
		return nil
	})

	for _, v := range am.APIs {
		err := v.StartAndWait(am.ErrorGroup)
		if err != nil {
			return errors.Wrap(err, "error occurred in StartAndWait()")
		}
	}
	return nil
}

// StopAll shuts down every API StartAll started and waits for the group.
func (am *DXAPIManager) StopAll() (err error) {
	if am.ErrorGroup == nil {
		return nil
	}
	am.stopOnce.Do(func() {
		if am.stopRequested != nil {
			close(am.stopRequested)
		}
	})
	err = am.ErrorGroup.Wait()
	if err != nil {
		return errors.Wrap(err, "error occurred in Wait()")
	}
	return nil
}

// What a setting of an API takes, as the message of readSetting says it.
const (
	expectedTrueOrFalse = "EXPECTED_TRUE_OR_FALSE: write true or false"
	expectedWholeNumber = "EXPECTED_WHOLE_NUMBER: write a number without quotation marks and without a fraction"
	expectedText        = "EXPECTED_TEXT: write one text"
)

// readSetting reads key from block, the configuration of the API apiNameId,
// with get. An absent key gives defaultValue. A value get refuses is fatal:
// dropped, it would leave the default in place without a message, and for a
// security setting the default is off. The message names the key and the type
// and never the value, so the error of get, which can hold it, is left out.
func readSetting[T any](block utils.JSON, configurationNameId, apiNameId, key string, defaultValue T, get func(utils.JSON, string) (T, error), expected string) (T, error) {
	raw, present := block[key]
	if !present {
		return defaultValue, nil
	}
	value, err := get(block, key)
	if err != nil {
		return defaultValue, log.Log.FatalAndCreateErrorf("API_CONFIG_ERROR:%s.%s/%s:WRONG_TYPE:%T:%s", configurationNameId, apiNameId, key, raw, expected)
	}
	return value, nil
}

func (a *DXAPI) ApplyConfigurations(configurationNameId string) (err error) {
	configuration, ok := dxlibConfiguration.Manager.Configurations[configurationNameId]
	if !ok {
		err := log.Log.FatalAndCreateErrorf("CONFIGURATION_NOT_FOUND:%s", configurationNameId)
		return err
	}
	c := *configuration.Data
	c1, ok := c[a.NameId].(utils.JSON)
	if !ok {
		err := log.Log.FatalAndCreateErrorf("CONFIGURATION_NOT_FOUND:%s.%s", configurationNameId, a.NameId)
		return err
	}

	a.Address, ok = c1["address"].(string)
	if !ok {
		err := log.Log.FatalAndCreateErrorf("CONFIGURATION_NOT_FOUND:%s.%s/address", configurationNameId, a.NameId)
		return err
	}
	a.WriteTimeoutSec, err = readSetting(c1, configurationNameId, a.NameId, "writetimeout-sec", DXAPIDefaultWriteTimeoutSec, utilsJSON.GetInt, expectedWholeNumber)
	if err != nil {
		return err
	}
	a.ReadTimeoutSec, err = readSetting(c1, configurationNameId, a.NameId, "readtimeout-sec", DXAPIDefaultReadTimeoutSec, utilsJSON.GetInt, expectedWholeNumber)
	if err != nil {
		return err
	}
	a.ShutdownTimeoutSec, err = readSetting(c1, configurationNameId, a.NameId, "shutdown-timeout-sec", 0, utilsJSON.GetInt, expectedWholeNumber)
	if err != nil {
		return err
	}
	if a.ShutdownTimeoutSec < 0 {
		// As 0 it would cut the running requests, although the setting is there.
		return log.Log.FatalAndCreateErrorf("API_CONFIG_ERROR:%s.%s/shutdown-timeout-sec:OUT_OF_RANGE:EXPECTED_ZERO_OR_MORE: write the seconds that a stop waits for the running requests, or 0 for no wait", configurationNameId, a.NameId)
	}

	// An absent key keeps the list the program set. A value that is not a text
	// is fatal: dropped, it would leave the list empty, and an empty list
	// allows every website.
	if corsValue, present := c1["cors-allowed-origins"]; present {
		a.CORSAllowedOrigins, err = utilsJSON.GetString(c1, "cors-allowed-origins")
		if err != nil {
			return log.Log.FatalAndCreateErrorf("CORS_CONFIG_ERROR:%s.%s/cors-allowed-origins:WRONG_TYPE:%T:EXPECTED_TEXT: write the websites as one text with a comma between them", configurationNameId, a.NameId, corsValue)
		}
	}

	for _, setting := range []struct {
		key   string
		field *bool
	}{
		{"enable-browser-security-headers", &a.EnableBrowserSecurityHeaders},
		{"problem-details", &a.ProblemDetailsEnabled},
		{"omit-server-error-cause", &a.OmitServerErrorCause},
		{"echo-raw-request", &a.EchoRawRequest},
	} {
		*setting.field, err = readSetting(c1, configurationNameId, a.NameId, setting.key, false, utilsJSON.GetBool, expectedTrueOrFalse)
		if err != nil {
			return err
		}
	}
	a.ProblemTypeBaseURI, err = readSetting(c1, configurationNameId, a.NameId, "problem-type-base-uri", "", utilsJSON.GetString, expectedText)
	if err != nil {
		return err
	}

	// The tls block. Absent means plaintext, said out loud so that "no TLS" is
	// a line in the log and not the absence of one. Present means every key in
	// it is validated now, whether or not enabled is true, and any mistake is
	// fatal here, the same way a missing address is: a process that starts
	// with an unresolved trust source and then makes accept/reject decisions
	// is worse than one that never starts.
	//
	// The error from utilsTLS names the key path and what is wrong with it. It
	// can show the rejected value: a text quoted and cut at 64 bytes, a file
	// path or a number in full. It never shows the enclosing map; see
	// utilsTLS.DXConfigError.
	tlsBlock, tlsPresent := c1["tls"]
	if !tlsPresent {
		log.Log.Infof("API %s: TLS disabled (no tls block); listening in plaintext at %s", a.NameId, a.Address)
		return nil
	}
	tlsKV, ok := tlsBlock.(utils.JSON)
	if !ok {
		return log.Log.FatalAndCreateErrorf("TLS_CONFIG_ERROR:%s.%s.tls:WRONG_TYPE:%T:EXPECTED_OBJECT", configurationNameId, a.NameId, tlsBlock)
	}
	a.TLS, err = utilsTLS.NewServerTLS(tlsKV)
	if err != nil {
		return log.Log.FatalAndCreateErrorf("TLS_CONFIG_ERROR:%s.%s.tls/%v", configurationNameId, a.NameId, err)
	}
	switch {
	case a.TLS.Settings.Mode == utilsTLS.ModeHTTP:
		// Plaintext by an explicit word, not by an absent block: info, not a
		// warning, because it is what the operator wrote.
		log.Log.Infof("API %s: TLS mode=http; listening in plaintext at %s", a.NameId, a.Address)
	case a.TLS.Config == nil:
		log.Log.Warnf("API %s: TLS configured but enabled=false; listening in plaintext at %s (%s)", a.NameId, a.Address, a.TLS.Summary())
	}
	return nil
}

// FindEndPointByURI returns a copy of the first endpoint registered on uri,
// whatever its method, or nil. A URI may carry one endpoint per method; use
// FindEndPoint to pick one by method.
func (a *DXAPI) FindEndPointByURI(uri string) *DXAPIEndPoint {
	for _, endPoint := range a.EndPoints {
		if endPoint.Uri == uri {
			return &endPoint
		}
	}
	return nil
}

// FindEndPoint returns a copy of the endpoint registered for method on uri, or
// nil. Endpoints are keyed by method and URI together, so GET /members and
// POST /members are two endpoints.
func (a *DXAPI) FindEndPoint(method, uri string) *DXAPIEndPoint {
	for _, endPoint := range a.EndPoints {
		if endPoint.Uri == uri && endPoint.Method == method {
			return &endPoint
		}
	}
	return nil
}

// GetIPAddress resolves the client IP for audit logging.
//
// X-Proxy-Client-IP is checked FIRST. The upstream API proxy resolves the real
// client IP against its configured trusted_proxies and sets that header on the
// upstream request; before this, nothing downstream read it, so the proxy did the
// work and the backend logged the proxy container's own address instead.
//
// Why preferring it is SAFER, not just more accurate: the proxy builds the upstream
// request under a strict DEFAULT-DENY header allowlist. Nothing from the client's outer
// headers or decrypted envelope propagates automatically, so a client-supplied
// X-Proxy-Client-IP is DROPPED and cannot survive into the upstream request. The
// header is therefore proxy-owned on any request that came through the proxy, while
// X-Forwarded-For - what this used to trust first - is attacker-settable.
//
// LIMITATION, stated rather than implied: this makes the value trustworthy for
// traffic that arrives THROUGH that proxy. A service reachable by some other
// ingress could still be sent a forged X-Proxy-Client-IP directly, exactly as it
// could be sent a forged X-Forwarded-For today - so this is an improvement in the
// proxied path and no regression elsewhere, not a blanket guarantee. Closing that
// properly means ensuring the proxy is the only ingress (see OnBeforePreProcessRequest).
func GetIPAddress(r *http.Request) string {
	ip := r.Header.Get("X-Proxy-Client-IP")
	if ip == "" {
		ip = r.Header.Get("X-Forwarded-For")
	}
	if ip == "" {
		ip = r.Header.Get("X-Real-IP")
	}
	if ip == "" {
		ip = r.RemoteAddr
	}
	// XFF is a comma-separated chain; take the first (original client) entry. The
	// proxy-owned header is always a single address, so this is a no-op for it.
	if i := strings.IndexByte(ip, ','); i >= 0 {
		ip = strings.TrimSpace(ip[:i])
	}
	// Remove the port if present. A bare IPv6 address has colons and no port:
	// SplitHostPort refuses it, and the address is kept as it is.
	if host, _, err := net.SplitHostPort(ip); err == nil {
		ip = host
	} else if strings.HasPrefix(ip, "[") && strings.HasSuffix(ip, "]") {
		ip = ip[1 : len(ip)-1]
	}
	return ip
}

func (a *DXAPI) NewEndPoint(title, description, uri, method string, endPointType DXAPIEndPointType,
	contentType utilsHttp.RequestContentType, parameters []DXAPIEndPointParameter, onExecute DXAPIEndPointExecuteFunc,
	onWSLoop DXAPIEndPointExecuteFunc, responsePossibilities *DXAPIEndPointResponsePossibilities, middlewares []DXAPIEndPointExecuteFunc,
	privileges []string, requestMaxContentLength int64, rateLimitGroupNameId string) *DXAPIEndPoint {

	// An endpoint is keyed by method and URI: another method on the same URI
	// is a second endpoint, the same method twice is a definition error. The
	// method is compared without case, so "get" and "GET" stay a duplicate as
	// they were when only the URI was compared.
	if a.findEndPointFold(method, uri) != nil {
		log.Log.Fatalf("Duplicate endpoint %s %s: an endpoint with this method and uri is already registered", method, uri)
	}
	ae := DXAPIEndPoint{
		Owner:                   a,
		Title:                   title,
		Description:             description,
		Uri:                     uri,
		Method:                  method,
		EndPointType:            endPointType,
		RequestContentType:      contentType,
		Parameters:              parameters,
		OnExecute:               onExecute,
		OnWSLoop:                onWSLoop,
		ResponsePossibilities:   responsePossibilities,
		Middlewares:             middlewares,
		Privileges:              privileges,
		RequestMaxContentLength: requestMaxContentLength,
		RateLimitGroupNameId:    rateLimitGroupNameId,
	}
	if endPointType == EndPointTypeWS {
		ae.wsClientSetEnsure()
	}
	// A built-in security field declared as a parameter is a definition
	// error, refused like a duplicate: the service stops before it serves.
	if err := checkBuiltInSecurityParameters(&ae); err != nil {
		log.Log.Fatalf("%s", err.Error())
	}
	a.EndPoints = append(a.EndPoints, ae)
	return &ae
}

// NewWSEndPoint registers a WebSocket endpoint served by the library's own
// lifecycle: it opens, reads, writes and closes, and calls back for the parts
// that differ between applications.
//
// onMessage is where an application's protocol lives -- the bytes are never
// inspected here. onPeriodic runs every periodicInterval for anything that has
// to be pushed unasked; with no periodic hook the same tick sends a ping, which
// is what stops an idle connection being reaped in between. A zero interval
// means thirty seconds.
//
// Use NewEndPoint with an onWSLoop instead when an endpoint wants the whole
// lifecycle to itself.
func (a *DXAPI) NewWSEndPoint(title, description, uri, method string,
	onOpen DXAPIEndPointWSOpenFunc, onMessage DXAPIEndPointWSMessageFunc,
	onClose DXAPIEndPointWSCloseFunc, onPeriodic DXAPIEndPointWSPeriodicFunc,
	periodicInterval time.Duration, middlewares []DXAPIEndPointExecuteFunc,
	privileges []string, rateLimitGroupNameId string) *DXAPIEndPoint {

	// An endpoint is keyed by method and URI: another method on the same URI
	// is a second endpoint, the same method twice is a definition error. The
	// method is compared without case, so "get" and "GET" stay a duplicate as
	// they were when only the URI was compared.
	if a.findEndPointFold(method, uri) != nil {
		log.Log.Fatalf("Duplicate endpoint %s %s: an endpoint with this method and uri is already registered", method, uri)
	}
	ae := DXAPIEndPoint{
		Owner:                a,
		Title:                title,
		Description:          description,
		Uri:                  uri,
		Method:               method,
		EndPointType:         EndPointTypeWS,
		RequestContentType:   utilsHttp.RequestContentTypeNone,
		OnWSOpen:             onOpen,
		OnWSMessage:          onMessage,
		OnWSClose:            onClose,
		OnWSPeriodic:         onPeriodic,
		WSPeriodicInterval:   periodicInterval,
		Middlewares:          middlewares,
		Privileges:           privileges,
		RateLimitGroupNameId: rateLimitGroupNameId,
	}
	ae.wsClientSetEnsure()
	a.EndPoints = append(a.EndPoints, ae)
	return &ae
}

// endPointsByURI groups copies of the endpoints by URI, in the order each URI
// was first registered and, within a URI, in registration order.
func endPointsByURI(endPoints []DXAPIEndPoint) [][]*DXAPIEndPoint {
	index := map[string]int{}
	var groups [][]*DXAPIEndPoint
	for _, endPoint := range endPoints {
		p := endPoint
		i, ok := index[p.Uri]
		if !ok {
			i = len(groups)
			index[p.Uri] = i
			groups = append(groups, nil)
		}
		groups[i] = append(groups[i], &p)
	}
	return groups
}

// endPointForMethod picks the endpoint of a URI's group that serves method.
// When none does, the first registered HTTP endpoint takes the request, and
// its PreProcessRequest refuses it with 405 METHOD_NOT_ALLOWED, as a URI with
// one endpoint always has. A WebSocket endpoint takes it only when the URI
// has nothing else, as before: it would run its middlewares and attempt an
// upgrade for a request that cannot be one. (OPTIONS never gets here under
// StartAndWait; the CORS middleware answers it first.)
func endPointForMethod(group []*DXAPIEndPoint, method string) *DXAPIEndPoint {
	for _, p := range group {
		if p.Method == method {
			return p
		}
	}
	for _, p := range group {
		if p.EndPointType != EndPointTypeWS {
			return p
		}
	}
	return group[0]
}

// findEndPointFold is FindEndPoint with the method compared without case.
func (a *DXAPI) findEndPointFold(method, uri string) *DXAPIEndPoint {
	for _, endPoint := range a.EndPoints {
		if endPoint.Uri == uri && strings.EqualFold(endPoint.Method, method) {
			return &endPoint
		}
	}
	return nil
}

// dbContextCarrier is a local interface for extracting DB operation context
// from errors without importing databases/db (avoids circular imports).
// Go structural typing means any error implementing these methods matches.
type dbContextCarrier interface {
	DBOperation() string
	DBTableName() string
	DBMaskedDataString() string
}

// spanPathLeftOut is url.path in the span of the server.
const spanPathLeftOut = "[the path is left out]"

// withoutConnectPattern takes the pattern off a CONNECT request after next.
// otelhttp puts the pattern into the name of its span and into http.route of
// its metrics. When the mux redirects a CONNECT request to the final slash, it
// gives the path of the request as the pattern, and the request does not say
// that the pattern is not a registered one. So no CONNECT request keeps it.
func withoutConnectPattern(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r)
		if r.Method == http.MethodConnect {
			r.Pattern = ""
		}
	})
}

func (a *DXAPI) routeHandler(w http.ResponseWriter, r *http.Request, p *DXAPIEndPoint) {
	requestContext, span := otel.Tracer(a.Log.Prefix).Start(r.Context(), "routeHandler|"+p.Uri)
	defer span.End()

	if core.IsOtelEnabled {
		span.SetAttributes(
			attribute.String("http.method", r.Method),
			// The route, not r.URL.Path: a part of a path can be private.
			attribute.String("http.url", p.Uri),
			attribute.String("http.route", p.Uri),
		)
	}

	var aepr *DXAPIEndPointRequest
	var err error
	routeStartTime := time.Now()

	defer func() {
		if err != nil {
			//		_ = aepr.WriteResponseAndNewErrorf(http.StatusInternalServerError, "ERROR_AT_AEPR:%s (%s)", aepr.Id, err)
		}
	}()

	auditLogId := int64(0)
	auditLogStartTime := time.Now()

	// An error of an audit hook goes to the log and refuses nothing.
	var auditLogStartErr error
	if a.OnAuditLogStart != nil {
		auditLogId, auditLogStartErr = a.OnAuditLogStart(requestContext, auditLogId, &DXAPIAuditLogEntry{
			StartTime:    auditLogStartTime,
			IPAddress:    GetIPAddress(r),
			PeerIdentity: PeerIdentityFromRequest(r),
			APIURL:       r.URL.Path,
			APITitle:     p.Title,
			Method:       r.Method,
		})
	}

	defer func() {
		if a.OnAuditLogEnd != nil {
			auditCtx, auditCancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer auditCancel()
			_, auditErr := a.OnAuditLogEnd(auditCtx, auditLogId, &DXAPIAuditLogEntry{
				StartTime:  auditLogStartTime,
				EndTime:    time.Now(),
				StatusCode: aepr.ResponseStatusCode,
			})
			if auditErr != nil {
				aepr.Log.Errorf(auditErr, "AUDIT_LOG_END_ERROR:%s %s:audit_log_id=%d:%v", r.Method, p.Uri, auditLogId, auditErr)
			}
		}
	}()

	aepr = p.NewEndPointRequest(requestContext, w, r)

	if auditLogStartErr != nil {
		aepr.Log.Errorf(auditLogStartErr, "AUDIT_LOG_START_ERROR:%s %s:%v", r.Method, p.Uri, auditLogStartErr)
	}

	// net/http deletes the temporary files of an upload on the request it made.
	// Tracing, New Relic and an OuterMiddleware can hand on a copy of it.
	defer func() {
		if aepr.Request == nil || aepr.Request.MultipartForm == nil {
			return
		}
		if removeErr := aepr.Request.MultipartForm.RemoveAll(); removeErr != nil {
			aepr.Log.Warnf("MULTIPART_TEMPORARY_FILES_NOT_DELETED:%s %s:%v", r.Method, p.Uri, removeErr)
		}
	}()

	// Panic recovery - prevents HTTP connection reset on panic
	recoverPanic := func() {
		if rec := recover(); rec != nil {
			// Get stack trace
			stackTrace := string(debug.Stack())

			// Format panic message
			panicMsg := fmt.Sprintf("%v", rec)

			// Log to EXECUTION_TRACE with stack trace
			LogExecutionTraceWithStack(requestContext, "panic_recovered", aepr.Id, p.Uri, r.Method, routeStartTime, http.StatusInternalServerError, panicMsg, stackTrace)

			// Log using existing dxlib error mechanism
			panicErr := errors.Errorf("PANIC_RECOVERED: %v", rec)
			requestDump, err2 := aepr.RequestDumpAsString()
			if err2 != nil {
				requestDump = fmt.Sprintf("REQUEST_DUMP_ERROR: %v", err2)
			}
			aepr.Log.Errorf(panicErr, "PANIC_RECOVERED: %v\nStack Trace:\n%s\nRaw Request:\n%s", rec, stackTrace, requestDump)

			// Send HTTP 500 response naming the panic, with error_log reference
			aepr.writeErrorAnswer(http.StatusInternalServerError, "INTERNAL_SERVER_ERROR", aepr.operationName("handling"), panicErr,
				"the handler panicked and the server recovered; send the error_log_ref to the service's operator, who can find the stack trace in the log", true)

			// Set error for other defer functions
			err = panicErr
		}
	}
	// Runs after route_end, for a panic in route_end itself.
	defer recoverPanic()

	// TRACE: route_start
	LogExecutionTrace(requestContext, "route_start", aepr.Id, p.Uri, r.Method, routeStartTime, 0, "")

	defer func() {
		// TRACE: route_end
		errMsg := ""
		if err != nil {
			errMsg = err.Error()
		}
		LogExecutionTrace(requestContext, "route_end", aepr.Id, p.Uri, r.Method, routeStartTime, aepr.ResponseStatusCode, errMsg)

		if (err != nil) && (dxlib.IsDebug) && (p.RequestContentType == utilsHttp.RequestContentTypeApplicationJSON) {
			if aepr.RequestBodyAsBytes != nil {
				const maxLogLength = 2000
				requestBody := maskedBodyForLog(r.Header.Get("Content-Type"), aepr.RequestBodyAsBytes, maxLogLength)
				aepr.Log.Infof("%d %s Request: %s", aepr.ResponseStatusCode, r.URL.Path, requestBody)
			}
		} else {
			aepr.Log.Infof("%d %s", aepr.ResponseStatusCode, r.URL.Path)
		}

		if core.IsOtelEnabled {
			elapsed := time.Since(routeStartTime).Seconds()
			span.SetAttributes(tlsAttributes(r.TLS, aepr.PeerIdentity)...)
			attrs := metric.WithAttributes(append([]attribute.KeyValue{
				attribute.String("http.method", r.Method),
				attribute.String("http.route", p.Uri),
				attribute.Int("http.status_code", aepr.ResponseStatusCode),
			}, tlsAttributes(r.TLS, aepr.PeerIdentity)...)...)
			dxlibOtel.HTTPRequestDuration.Record(requestContext, elapsed, attrs)
			dxlibOtel.HTTPRequestCount.Add(requestContext, 1, attrs)
			if aepr.ResponseStatusCode >= 500 {
				span.SetStatus(codes.Error, "HTTP 5xx")
			}
		}
	}()
	// Runs before route_end, so a panicked request is traced and counted with
	// the 500 the caller got.
	defer recoverPanic()

	// WebSocket endpoints bypass PreProcessRequest entirely
	if p.EndPointType == EndPointTypeWS {
		err = a.handleWebSocket(w, r, aepr)
		return
	}

	// TRACE: preprocess_start
	preprocessStartTime := time.Now()
	LogExecutionTrace(requestContext, "preprocess_start", aepr.Id, p.Uri, r.Method, preprocessStartTime, 0, "")

	// Transport authentication BEFORE any preprocessing. If a host wired
	// OnBeforePreProcessRequest (e.g. proxy-JWT validation), it runs here — BEFORE
	// PreProcessRequest triggers the E2EE inner-decrypt / session-bootstrap / replay-check. A returned
	// error rejects the request with 401 and PreProcessRequest is never called, so an unauthenticated
	// caller can never reach the decrypt path. nil hook = no-op (backward compatible).
	if OnBeforePreProcessRequest != nil {
		if authErr := OnBeforePreProcessRequest(aepr); authErr != nil {
			LogExecutionTrace(requestContext, "preprocess_end", aepr.Id, p.Uri, r.Method, preprocessStartTime, http.StatusUnauthorized, authErr.Error())
			if !aepr.ResponseHeaderSent {
				aepr.WriteResponseAsJSON(http.StatusUnauthorized, nil, utils.JSON{
					"status":         "Unauthorized",
					"status_code":    http.StatusUnauthorized,
					"reason":         "PROXY_AUTH_REQUIRED",
					"reason_message": "PROXY_AUTH_REQUIRED",
				})
			}
			return
		}
	}

	err = aepr.PreProcessRequest()

	// TRACE: preprocess_end
	if err != nil {
		LogExecutionTrace(requestContext, "preprocess_end", aepr.Id, p.Uri, r.Method, preprocessStartTime, http.StatusBadRequest, err.Error())
	} else {
		LogExecutionTrace(requestContext, "preprocess_end", aepr.Id, p.Uri, r.Method, preprocessStartTime, 0, "")
	}

	if err != nil {
		// Always log full error + request dump (including decrypted body), even if response already sent
		requestDump, err2 := aepr.RequestDumpAsString()
		if err2 != nil {
			requestDump = "REQUEST_DUMP_ERROR"
		}
		decryptedDump := "\n\n" + aepr.DecryptedRequestDumpAsString()
		aepr.Log.Errorf(err, "PREPROCESS_ERROR:%+v\nRaw Request:\n%s%s", err, requestDump, decryptedDump)
		if aepr.ResponseHeaderSent {
			return
		}
		// Answer with the cause and the error_log reference for correlation
		aepr.writeErrorAnswer(http.StatusBadRequest, "PREPROCESS_ERROR", aepr.operationName("reading and checking the request (decryption, body, parameters) for"), err,
			"correct the request as the cause says and send it again", true)
		return
	}

	aepr.Log.Debugf("Middleware Start: %s", aepr.EndPoint.Uri)

	// TRACE: middleware_start
	middlewareStartTime := time.Now()
	LogExecutionTrace(requestContext, "middleware_start", aepr.Id, p.Uri, r.Method, middlewareStartTime, 0, "")

	if aepr.EffectiveRequestHeader == nil {
		aepr.EffectiveRequestHeader = utilsHttp.HeaderToMapStringString(aepr.Request.Header)
	}
	for i, middleware := range p.Middlewares {
		middlewareItemStartTime := time.Now()
		LogExecutionTrace(requestContext, fmt.Sprintf("middleware_%d_start", i), aepr.Id, p.Uri, r.Method, middlewareItemStartTime, 0, "")

		err = middleware(aepr)

		if err != nil {
			LogExecutionTrace(requestContext, fmt.Sprintf("middleware_%d_end", i), aepr.Id, p.Uri, r.Method, middlewareItemStartTime, http.StatusBadRequest, err.Error())
			LogExecutionTrace(requestContext, "middleware_end", aepr.Id, p.Uri, r.Method, middlewareStartTime, http.StatusBadRequest, err.Error())

			aepr.answerMiddlewareError(i, len(p.Middlewares), err)
			return
		}

		LogExecutionTrace(requestContext, fmt.Sprintf("middleware_%d_end", i), aepr.Id, p.Uri, r.Method, middlewareItemStartTime, 0, "")
	}

	// TRACE: middleware_end
	LogExecutionTrace(requestContext, "middleware_end", aepr.Id, p.Uri, r.Method, middlewareStartTime, 0, "")

	aepr.Log.Debugf("Middleware Done: %s", aepr.EndPoint.Uri)

	if aepr.CurrentUser.Id != "" {
		if a.OnAuditLogUserIdentified != nil {
			_, auditErr := a.OnAuditLogUserIdentified(requestContext, auditLogId, &DXAPIAuditLogEntry{
				StartTime:    auditLogStartTime,
				IPAddress:    GetIPAddress(r),
				PeerIdentity: aepr.PeerIdentity,
				APIURL:       r.URL.Path,
				APITitle:     p.Title,
				Method:       r.Method,
				UserId:       aepr.CurrentUser.Id,
				UserUid:      aepr.CurrentUser.Uid,
				UserLoginId:  aepr.CurrentUser.LoginId,
				UserFullName: aepr.CurrentUser.FullName,
			})
			if auditErr != nil {
				aepr.Log.Errorf(auditErr, "AUDIT_LOG_USER_IDENTIFIED_ERROR:%s %s:audit_log_id=%d:%v", r.Method, p.Uri, auditLogId, auditErr)
			}
		}

	}

	if p.OnExecute != nil && !aepr.ResponseHeaderSent {
		// TRACE: execute_start
		executeStartTime := time.Now()
		LogExecutionTrace(requestContext, "execute_start", aepr.Id, p.Uri, r.Method, executeStartTime, 0, "")

		err = p.OnExecute(aepr)

		if err != nil {
			// Check for domain validation errors (e.g., unique field violation)
			// These are expected validation failures, not server errors.
			var domainErr DXAPIDomainError
			if errors.As(err, &domainErr) {
				// TRACE: execute_end (domain validation)
				LogExecutionTrace(requestContext, "execute_end", aepr.Id, p.Uri, r.Method, executeStartTime, domainErr.DomainErrorHTTPStatusCode(), domainErr.DomainErrorCode())
				// Logged as a warning with the full request; the response names only the reason code
				aepr.WriteResponseAsDomainError(domainErr)
				err = nil // clear error so deferred functions don't treat as error
				return
			}
			// TRACE: execute_end (error)
			LogExecutionTrace(requestContext, "execute_end", aepr.Id, p.Uri, r.Method, executeStartTime, http.StatusInternalServerError, err.Error())

			// Always log full error + request dump (including decrypted body), even if response already sent,
			// and answer a sanitized 500 with an error_log reference for correlation
			aepr.WriteResponseAsInternalServerError("EXECUTE_ERROR", err)
			return
		} else {
			// TRACE: execute_end (success)
			LogExecutionTrace(requestContext, "execute_end", aepr.Id, p.Uri, r.Method, executeStartTime, aepr.ResponseStatusCode, "")

			if !aepr.ResponseHeaderSent {
				aepr.WriteResponseAsString(http.StatusOK, nil, "")
			}
		}
	}
	return
}

// answerMiddlewareError logs the error of middleware index of count with the
// request dump, also when the middleware has answered itself, and answers 400
// with the cause and the error_log reference when it has not.
func (aepr *DXAPIEndPointRequest) answerMiddlewareError(index, count int, err error) {
	requestDump, err2 := aepr.RequestDumpAsString()
	if err2 != nil {
		requestDump = "REQUEST_DUMP_ERROR"
	}
	decryptedDump := "\n\n" + aepr.DecryptedRequestDumpAsString()
	aepr.Log.Errorf(err, "MIDDLEWARE_ERROR:%+v\nRaw Request:\n%s%s", err, requestDump, decryptedDump)
	aepr.writeErrorAnswer(http.StatusBadRequest, "MIDDLEWARE_ERROR",
		aepr.operationName(fmt.Sprintf("running middleware %d of %d for", index+1, count)), err,
		"the request was refused before it reached the endpoint; correct it as the cause says (a session or permission check names what is missing) and send it again", true)
}

func (a *DXAPI) StartAndWait(errorGroup *errgroup.Group) error {
	// Held until the serving goroutine is handed to the group, with
	// RuntimeIsActive already true: a StartShutdown from then on calls
	// Shutdown, which makes a ListenAndServe that has not begun yet return
	// ErrServerClosed instead of serving.
	a.runtimeMu.Lock()
	defer a.runtimeMu.Unlock()
	if a.RuntimeIsActive {
		return errors.New("SERVER_ALREADY_ACTIVE")
	}
	if err := a.checkBuiltInSecurityParametersOfAll(); err != nil {
		return err
	}

	mux := http.NewServeMux()
	var httpHandler http.Handler = mux
	if a.OuterMiddleware != nil {
		// The guard wraps the mux itself, so nothing the mux, the CORS
		// middleware or a route answers reaches a client the guard refuses.
		httpHandler = a.OuterMiddleware(mux)
		if httpHandler == nil {
			return errors.Errorf("OUTER_MIDDLEWARE_RETURNED_NIL:API=%s: DXAPI.OuterMiddleware returned a nil handler, so the server would fall back to http.DefaultServeMux; return a handler that calls next or refuses, then start the API again", a.NameId)
		}
	}
	if core.IsOtelEnabled {
		// Tracing stays outermost: it answers nothing, and a request the guard
		// refuses is still traced.
		// otelhttp writes the path of the request into url.path, and a part of
		// a path can be private. These options come after its own attributes,
		// and the last value of a key stays. The span name has the route, but
		// not for CONNECT (withoutConnectPattern).
		httpHandler = otelhttp.NewHandler(withoutConnectPattern(httpHandler), a.NameId,
			otelhttp.WithSpanOptions(trace.WithAttributes(attribute.String("url.path", spanPathLeftOut))))
	}
	a.HTTPServer = &http.Server{
		Addr:         a.Address,
		Handler:      httpHandler,
		WriteTimeout: time.Duration(a.WriteTimeoutSec) * time.Second,
		ReadTimeout:  time.Duration(a.ReadTimeoutSec) * time.Second,
		// "OPTIONS *" is answered by net/http itself unless this is set; with a
		// guard it goes to the guard like every other request.
		DisableGeneralOptionsHandler: a.OuterMiddleware != nil,
	}
	tlsEnabled := a.TLS != nil && a.TLS.Config != nil
	if tlsEnabled {
		// ConfigForHTTPServer, not Config: it pins NextProtos to what
		// http.Server negotiates, so the clone handed back after a CA rotation
		// keeps HTTP/2. The WebSocket path is unaffected by HTTP/2 being on --
		// gorilla's dialer and browsers do not offer h2 for an upgrade, and the
		// TLS test in this package proves it against the real listener -- so
		// TLSNextProto is left alone.
		a.HTTPServer.TLSConfig = a.TLS.ConfigForHTTPServer()
		// Every refused handshake is reported through ErrorLog and nowhere
		// else. Left nil, Go writes it to stderr as an unclassified line; this
		// writer sorts it into TRUST, VALIDITY_WINDOW, IDENTITY and so on.
		// Plaintext listeners keep a nil ErrorLog, exactly as before.
		a.HTTPServer.ErrorLog = stdlog.New(utilsTLS.NewHandshakeErrorLogWriter(), "", 0)
	}

	// The list of allowed websites is parsed once, for the CORS middleware and
	// for the origin check of the WebSocket endpoints.
	allowedOriginsMap := parseAllowedOrigins(a.CORSAllowedOrigins)
	a.allowedOrigins = allowedOriginsMap
	a.warnWebSocketOriginNotChecked()

	corsMiddleware := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			origin := r.Header.Get("Origin")
			if allowedOriginsMap != nil {
				if origin != "" && allowedOriginsMap[origin] {
					w.Header().Set("Access-Control-Allow-Origin", origin)
					w.Header().Set("Vary", "Origin")
				}
			} else {
				w.Header().Set("Access-Control-Allow-Origin", "*")
			}
			w.Header().Set("Access-Control-Allow-Methods", "GET,POST,HEAD,PUT,DELETE,PATCH,OPTION")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization,X-Var,*")
			w.Header().Set("Access-Control-Expose-Headers", "X-Var")

			if a.EnableBrowserSecurityHeaders {
				w.Header().Set("X-Content-Type-Options", "nosniff")
				w.Header().Set("X-Frame-Options", "DENY")
				w.Header().Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
			}

			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusOK)
				return
			}
			next.ServeHTTP(w, r)
		})
	}

	// Handler wrapper that adds New Relic if enabled
	wrapHandler := func(handler http.HandlerFunc, name string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if core.NewRelicApplication != nil {
				txn := core.NewRelicApplication.StartTransaction(name)
				defer txn.End()

				r = newrelic.RequestWithTransactionContext(r, txn)
				w = txn.SetWebResponse(w)
				handler(w, r)
				return
			}
			// If New Relic is not enabled, just call the handler directly
			handler(w, r)
		}
	}

	// The served copies share the clients of the registered endpoint.
	for i := range a.EndPoints {
		if a.EndPoints[i].EndPointType == EndPointTypeWS {
			a.EndPoints[i].wsClientSetEnsure()
		}
	}

	// Set up routes: one mux pattern per URI, however many methods it carries.
	// Go's method patterns ("GET /x") are not used, because the mux would then
	// answer an unmatched method itself, before the CORS middleware and without
	// dxlib's refusal body.
	for _, group := range endPointsByURI(a.EndPoints) {
		handlerFunc := func(w http.ResponseWriter, r *http.Request) {
			a.routeHandler(w, r, endPointForMethod(group, r.Method))
		}

		// Always use the wrapper - it will handle both New Relic enabled and disabled cases
		wrappedHandler := wrapHandler(handlerFunc, group[0].Uri)
		mux.Handle(group[0].Uri, corsMiddleware(http.HandlerFunc(wrappedHandler)))
	}

	// Register raw handlers (static files, redirects, etc.)
	for _, rh := range a.RawHandlers {
		mux.Handle(rh.Pattern, corsMiddleware(rh.Handler))
	}

	server := a.HTTPServer
	a.RuntimeIsActive = true
	errorGroup.Go(func() error {
		var err error
		if tlsEnabled {
			trust := ""
			if a.TLS.Settings.Mode == utilsTLS.ModeMTLS {
				trust = ", ca-trust=" + a.TLS.Settings.CATrust
			}
			log.Log.Infof("Listening at %s (TLS mode=%s, client-auth=%s%s)... start", a.Address, a.TLS.Settings.Mode, a.TLS.Settings.ClientAuthName, trust)
			// Empty file arguments: the certificate comes from GetCertificate,
			// which is what makes rotation on disk take effect without a
			// restart.
			err = server.ListenAndServeTLS("", "")
		} else {
			log.Log.Infof("Listening at %s... start", a.Address)
			err = server.ListenAndServe()
		}
		if (err != nil) && (!errors.Is(err, http.ErrServerClosed)) {
			log.Log.Errorf(err, "HTTP server error: %+v", err)
		}
		a.runtimeMu.Lock()
		a.RuntimeIsActive = false
		a.runtimeMu.Unlock()
		log.Log.Infof("Listening at %s... stopped", a.Address)
		return nil
	})

	return nil
}

// StartShutdown stops the server: it takes no new request and waits for those
// that still run, for ShutdownTimeoutSec at most. Below 1 it waits until
// core.RootContext ends, and a stop signal has ended that already.
func (a *DXAPI) StartShutdown() (err error) {
	a.runtimeMu.Lock()
	active, server := a.RuntimeIsActive, a.HTTPServer
	a.runtimeMu.Unlock()
	if active && server != nil {
		log.Log.Infof("Shutdown api %s start...", a.NameId)
		ctx := core.RootContext
		if a.ShutdownTimeoutSec > 0 {
			// Not from RootContext: the stop signal has ended it.
			waitContext, cancel := context.WithTimeout(context.Background(), time.Duration(a.ShutdownTimeoutSec)*time.Second)
			defer cancel()
			ctx = waitContext
		}
		err = server.Shutdown(ctx)
		if err != nil {
			return errors.Wrap(err, "error occurred in HTTPServer.Shutdown()")
		}
		return nil
	}
	return nil
}

// RegisterRawHandler registers a raw http.Handler on the API mux.
// Use this for static file serving, redirects, or other handlers that bypass
// the DXAPIEndPoint middleware pipeline.
func (a *DXAPI) RegisterRawHandler(pattern string, handler http.Handler) {
	a.RawHandlers = append(a.RawHandlers, struct {
		Pattern string
		Handler http.Handler
	}{Pattern: pattern, Handler: handler})
}

var Manager DXAPIManager

func init() {
	ctx, cancel := context.WithCancel(core.RootContext)
	Manager = DXAPIManager{
		Context: ctx,
		Cancel:  cancel,
		APIs:    map[string]*DXAPI{},
	}
}
