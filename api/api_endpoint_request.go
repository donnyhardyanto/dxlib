package api

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/language"
	"github.com/donnyhardyanto/dxlib/log"
	dxlibTypes "github.com/donnyhardyanto/dxlib/types"
	"github.com/donnyhardyanto/dxlib/utils"
	utilsHttp "github.com/donnyhardyanto/dxlib/utils/http"
	"github.com/donnyhardyanto/dxlib/utils/lv"
	"go.opentelemetry.io/otel/trace"
)

type DXAPIUser struct {
	Id               string
	Uid              string
	LoginId          string
	FullName         string
	OrganizationId   string
	OrganizationUid  string
	OrganizationName string
}

type DXAPIEndPointRequest struct {
	Id                     string
	Context                context.Context
	EndPoint               *DXAPIEndPoint
	ParameterValues        map[string]*DXAPIEndPointRequestParameterValue
	Log                    log.DXLog
	Request                *http.Request
	RequestBodyAsBytes     []byte
	ResponseWriter         *http.ResponseWriter
	_responseErrorAsString string
	ResponseStatusCode     int
	ErrorMessage           []string
	CurrentUser            DXAPIUser
	LocalData              utils.JSON
	ResponseHeaderSent     bool
	ResponseBodySent       bool
	SuppressLogDump        bool
	EncryptionParameters   utils.JSON
	EffectiveRequestHeader map[string]string
	DecryptedRequestBody   utils.JSON // E2E decrypted body for debug logging
	WSClient               *DXAPIEndPointWebSocketClient

	// PeerCertificate is the caller's leaf certificate, present only when the
	// request arrived over TLS and the server VERIFIED the certificate against
	// its ca-trust pool -- mode mtls, enforcing or on its verify-if-given rung.
	// It is nil on plaintext, nil when no certificate was sent, and nil under
	// mode https or the request rung even if a certificate was sent, because
	// there Go leaves it in r.TLS.PeerCertificates unverified and an
	// unverified certificate is a claim, not an identity. Middlewares and
	// OnBeforePreProcessRequest can make per-caller decisions on it; a
	// rejection there is after the handshake, so the allow-list in the tls
	// block is the place for anything that should never reach a handler.
	PeerCertificate *x509.Certificate
	// PeerIdentity is PeerCertificate reduced to one string (first URI SAN,
	// else first DNS SAN, else first IP SAN, else CN); "" when PeerCertificate
	// is nil. It is what the audit log carries.
	PeerIdentity string
	// IdempotencyKey is the value of the endpoint's idempotency key header,
	// checked against its declaration; "" when the endpoint takes none or the
	// request did not send an optional one.
	IdempotencyKey string
}

func (aepr *DXAPIEndPointRequest) GetParameterValues() (r utils.JSON) {
	r = utils.JSON{}
	for k, v := range aepr.ParameterValues {
		r[k] = v.Value
	}
	return r
}

// TranslateMessage translates a message key using the user's language from session.
// Falls back to system default language ('id') if user language is not set.
// Returns the original key if translation is not found.
func (aepr *DXAPIEndPointRequest) TranslateMessage(messageKey string) string {
	// Get language from session (populated by SessionKeyToSessionObject)
	userLanguageStr, ok := aepr.LocalData["language"].(string)
	if !ok || userLanguageStr == "" {
		userLanguageStr = "id" // Default to Indonesian
	}

	// Convert string to DXLanguage type
	userLanguage := language.DXLanguage(userLanguageStr)

	// Translate using the language package with original fallback mode
	translated := language.Translate(messageKey, userLanguage, language.DXTranslateFallbackModeOriginal)
	return translated
}

// TranslateMessageWithArgs translates a message key and formats it with arguments.
// Uses fmt.Sprintf for formatting after translation.
// Falls back to system default language ('id') if user language is not set.
// Returns formatted original key if translation is not found.
func (aepr *DXAPIEndPointRequest) TranslateMessageWithArgs(messageKey string, args ...any) string {
	// Get language from session (populated by SessionKeyToSessionObject)
	userLanguageStr, ok := aepr.LocalData["language"].(string)
	if !ok || userLanguageStr == "" {
		userLanguageStr = "id" // Default to Indonesian
	}

	// Convert string to DXLanguage type
	userLanguage := language.DXLanguage(userLanguageStr)

	// Translate the template with original fallback mode
	template := language.Translate(messageKey, userLanguage, language.DXTranslateFallbackModeOriginal)

	// Format with arguments
	if len(args) > 0 {
		return fmt.Sprintf(template, args...)
	}
	return template
}

// logResponseTrace logs response phase trace information for Grafana monitoring
func (aepr *DXAPIEndPointRequest) logResponseTrace(phase string, startTime time.Time, statusCode int, errMsg string) {
	spanCtx := trace.SpanFromContext(aepr.Context).SpanContext()
	traceId := spanCtx.TraceID().String()
	spanId := spanCtx.SpanID().String()

	durationMs := float64(time.Since(startTime).Microseconds()) / 1000.0

	endpoint := ""
	method := ""
	if aepr.EndPoint != nil {
		endpoint = aepr.EndPoint.Uri
	}
	if aepr.Request != nil {
		method = aepr.Request.Method
	}

	attrs := []any{
		slog.String("trace_id", traceId),
		slog.String("span_id", spanId),
		slog.String("request_id", aepr.Id),
		slog.String("phase", phase),
		slog.String("endpoint", endpoint),
		slog.String("method", method),
		slog.Float64("duration_ms", durationMs),
		slog.Int("status_code", statusCode),
		slog.Int("body_size", len(aepr.RequestBodyAsBytes)),
	}

	if errMsg != "" {
		attrs = append(attrs, slog.String("error", errMsg))
	}

	slog.Info("EXECUTION_TRACE", attrs...)
}

func (aepr *DXAPIEndPointRequest) RequestDump() ([]byte, error) {
	var b bytes.Buffer

	// By default, print out the unmodified req.RequestURI, which
	// is always set for incoming server requests. But because we
	// previously used req.URL.RequestURI and the docs weren't
	// always so clear about when to use DumpRequest vs.
	// DumpRequestOut, fall back to the old way if the caller
	// provides a non-server Request.
	req := aepr.Request
	reqURI := req.RequestURI
	if reqURI == "" {
		reqURI = req.URL.RequestURI()
	}

	// The query is masked by key and the body by field (maskedBodyForLog): this dump goes into
	// every error log, and a body can carry passwords, tokens and keys.
	_, _ = fmt.Fprintf(&b, "%s %s HTTP/%d.%d\r\n", req.Method, maskedQueryForLog(reqURI), req.ProtoMajor, req.ProtoMinor)

	absRequestURI := strings.HasPrefix(reqURI, "http://") || strings.HasPrefix(reqURI, "https://")
	if !absRequestURI {
		host := req.Host
		if host == "" && req.URL != nil {
			host = req.URL.Host
		}
		if host != "" {
			_, _ = fmt.Fprintf(&b, "Host: %s\r\n", host)
		}
	}

	if len(req.TransferEncoding) > 0 {
		_, _ = fmt.Fprintf(&b, "Transfer-Encoding: %s\r\n", strings.Join(req.TransferEncoding, ","))
	}

	// Host and the framing headers are written above, as the standard library's dump does.
	// Every other header is written, in name order, with a credential value masked: the
	// built-in list, the host's list (utils.SetCredentialHeaders) and the credential keywords
	// decide which, so a header the list does not name is still caught by its name. A masked
	// header keeps its line, so the dump shows that it was sent.
	b.WriteString(utils.WriteHeadersForLog(req.Header, map[string]bool{
		"Host":              true, // not in Header map anyway
		"Transfer-Encoding": true,
		"Trailer":           true,
	}))

	_, _ = io.WriteString(&b, "\r\n")
	const maxBodyDumpBytes = 1024
	b.WriteString(maskedBodyForLog(req.Header.Get("Content-Type"), aepr.RequestBodyAsBytes, maxBodyDumpBytes))
	_, _ = io.WriteString(&b, "\r\n\r\n")
	return b.Bytes(), nil
}

func (aepr *DXAPIEndPointRequest) RequestDumpAsString() (string, error) {
	b, err := aepr.RequestDump()
	return string(b), err
}

// DecryptedRequestDumpAsString returns a formatted dump of decrypted request headers and body parameters
// with sensitive fields masked. This is useful for debugging E2E encrypted requests.
func (aepr *DXAPIEndPointRequest) DecryptedRequestDumpAsString() string {
	// Off by default — never write decrypted business data (KYC PII etc.) to logs
	// unless a developer explicitly enables it for a debug session (DXLIB_LOG_DECRYPTED_BODY=true).
	if !logDecryptedBody {
		return "(decrypted body logging disabled; set DXLIB_LOG_DECRYPTED_BODY=true to enable)"
	}

	var b strings.Builder

	// Dump effective (decrypted) headers
	b.WriteString("Decrypted Headers:\n")
	if aepr.EffectiveRequestHeader != nil {
		for k, v := range aepr.EffectiveRequestHeader {
			b.WriteString(fmt.Sprintf("%s: %v\n", k, maskedHeaderValue(k, v)))
		}
	} else {
		b.WriteString("(no decrypted headers)\n")
	}

	// Dump decrypted body parameters
	// Prefer full DecryptedRequestBody (E2E) over partially-processed ParameterValues
	b.WriteString("\nDecrypted Body Parameters:\n")
	var params utils.JSON
	if len(aepr.DecryptedRequestBody) > 0 {
		params = aepr.DecryptedRequestBody
	} else {
		params = aepr.GetParameterValues()
	}
	if len(params) > 0 {
		// The host's mask rules apply at every depth, objects and arrays alike, so a body that
		// nests everything under one key is masked the same as a flat one.
		paramsJSON, err := json.Marshal(params)
		if err != nil {
			b.WriteString(fmt.Sprintf("ERROR_MARSHALING_PARAMS: %v\n", err))
		} else {
			b.WriteString(maskedJSONDump(paramsJSON, true))
			b.WriteString("\n")
		}
	} else {
		b.WriteString("(no parameters)\n")
	}

	return b.String()
}

// maskedHeaderValue masks one decrypted header for a log: a credential header (the declared
// lists and the credential keywords) is "***REDACTED***"; any other goes through MaskSensitiveValue,
// so a host's PII rule on a header name and the default-deny posture apply as they do to a body
// field.
func maskedHeaderValue(name, value string) any {
	if utils.IsCredentialHeader(name) {
		return utils.MaskHeaderValue(name, value)
	}
	return utils.MaskSensitiveValue(name, value)
}

func (aepr *DXAPIEndPointRequest) GetResponseWriter() *http.ResponseWriter {
	return aepr.ResponseWriter
}

func (aepr *DXAPIEndPointRequest) WriteResponseAndNewErrorf(statusCode int, responseMessage string, msg string, data ...any) (err error) {
	if msg == "" {
		msg = responseMessage
	} else {
		if data != nil {
			msg = fmt.Sprintf(msg, data...)
		}
	}

	if responseMessage == "" {
		responseMessage = strings.ToUpper(http.StatusText(statusCode))
	}

	requestDump, err2 := aepr.RequestDumpAsString()
	if err2 != nil {
		requestDump = "DUMP REQUEST FAIL"
	}

	// Add decrypted request dump if parameters are available
	decryptedDump := ""
	if aepr.EffectiveRequestHeader != nil || len(aepr.ParameterValues) > 0 {
		decryptedDump = "\n\n" + aepr.DecryptedRequestDumpAsString()
	}

	err = errors.New(msg)
	fullDump := requestDump + decryptedDump
	aepr.Log.LogText(err, log.DXLogLevelError, "", fullDump)
	aepr.writeRefusal(statusCode, responseMessage, msg, true)
	return err
}

func (aepr *DXAPIEndPointRequest) WriteResponseAsString(statusCode int, header map[string]string, s string) {
	aepr.WriteResponseAsBytes(statusCode, header, []byte(s))
}

func (aepr *DXAPIEndPointRequest) WriteResponseAndLogAsError(statusCode int, responseMessage string, err error) {
	if responseMessage == "" {
		responseMessage = strings.ToUpper(http.StatusText(statusCode))
	}
	requestDump, err2 := aepr.RequestDumpAsString()
	if err2 != nil {
		requestDump = "DUMP REQUEST FAIL"
	}

	// Add decrypted request dump if parameters are available
	decryptedDump := ""
	if aepr.EffectiveRequestHeader != nil || len(aepr.ParameterValues) > 0 {
		decryptedDump = "\n\n" + aepr.DecryptedRequestDumpAsString()
	}

	fullDump := requestDump + decryptedDump
	aepr.Log.LogText(err, log.DXLogLevelError, "", fullDump)
	aepr.writeRefusal(statusCode, responseMessage, responseCause(err), true)
	return
}

func (aepr *DXAPIEndPointRequest) WriteResponseAsError(statusCode int, errToSend error) {
	aepr.writeRefusal(statusCode, "", responseCause(errToSend), false)
}

func (aepr *DXAPIEndPointRequest) WriteResponseAsErrorMessageNotLogged(statusCode int, errorMsg string, reasonMsg string) {
	aepr.writeRefusal(statusCode, errorMsg, reasonMsg, false)
}

func (aepr *DXAPIEndPointRequest) WriteResponseAsJSON(statusCode int, header map[string]string, bodyAsJSON utils.JSON) {
	if aepr.ResponseHeaderSent {
		_ = aepr.Log.WarnAndCreateErrorf("SHOULD_NOT_HAPPEN:RESPONSE_HEADER_ALREADY_SENT")
		return
	}
	var jsonBytes []byte
	var err error
	if bodyAsJSON == nil {
		bodyAsJSON = utils.JSON{}
	}
	if bodyAsJSON["status"] == nil {
		bodyAsJSON["status"] = http.StatusText(statusCode)
	}
	if bodyAsJSON["status_code"] == nil {
		bodyAsJSON["status_code"] = statusCode
	}
	if bodyAsJSON["reason"] == nil {
		if statusCode == 200 {
			bodyAsJSON["reason"] = "OK"
		} else {
			bodyAsJSON["reason"] = http.StatusText(statusCode)
		}
	}
	if bodyAsJSON["reason_message"] == nil {
		if statusCode == 200 {
			bodyAsJSON["reason_message"] = "OK"
		} else {
			bodyAsJSON["reason_message"] = http.StatusText(statusCode)
		}
	}

	// Extract ERROR_LOG= from reason_message and move to error_log_ref
	if reasonMessage, ok := bodyAsJSON["reason_message"].(string); ok {
		if strings.Contains(reasonMessage, "ERROR_LOG=") {
			// Extract error log reference
			parts := strings.Split(reasonMessage, "ERROR_LOG=")
			if len(parts) >= 2 {
				// Store error log reference in separate field
				bodyAsJSON["error_log_ref"] = strings.TrimSpace(parts[1])
				// Remove ERROR_LOG= from reason_message, and from the error line and
				// the cause that repeat it
				bodyAsJSON["reason_message"] = strings.TrimSpace(parts[0])
				for _, k := range []string{"error", "cause"} {
					if v, ok := bodyAsJSON[k].(string); ok {
						bodyAsJSON[k] = strings.TrimSpace(strings.Split(v, "ERROR_LOG=")[0])
					}
				}
			}
		}
	}

	contentType := "application/json"
	problemDetailsEnabled, problemTypeBaseURI := aepr.problemDetailsSetting()
	if problemDetailsEnabled && statusCode >= http.StatusBadRequest {
		// A refusal as an RFC 9457 problem document. The type keeps the reason
		// code as it is, so a client can branch on it; only title and detail
		// are translated.
		bodyAsJSON = NewProblemDetails(statusCode, bodyAsJSON, problemTypeBaseURI, aepr.problemInstance())
		if title, ok := bodyAsJSON["title"].(string); ok {
			bodyAsJSON["title"] = aepr.TranslateMessage(title)
		}
		if detail, ok := bodyAsJSON["detail"].(string); ok {
			bodyAsJSON["detail"] = aepr.TranslateMessage(detail)
		}
		contentType = ContentTypeProblemJSON
	} else {
		// Translate status, reason, and reason_message using user's language
		if status, ok := bodyAsJSON["status"].(string); ok {
			bodyAsJSON["status"] = aepr.TranslateMessage(status)
		}
		if reason, ok := bodyAsJSON["reason"].(string); ok {
			bodyAsJSON["reason"] = aepr.TranslateMessage(reason)
		}
		if reasonMessage, ok := bodyAsJSON["reason_message"].(string); ok {
			bodyAsJSON["reason_message"] = aepr.TranslateMessage(reasonMessage)
		}
	}

	jsonBytes, err = json.Marshal(bodyAsJSON)
	if err != nil {
		// Without an answer the caller would get an empty 200, and a refusal
		// would let the handler run. The body of this answer holds texts only.
		aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:ERROR_AT_MARSHAL_JSON:status=%d:%v", statusCode, err)
		aepr.writeErrorAnswer(http.StatusInternalServerError, "INTERNAL_SERVER_ERROR", aepr.operationName("writing the answer of"), errors.Errorf("ERROR_AT_MARSHAL_JSON:%v", err),
			"the endpoint answered with a value JSON cannot hold; send the error_log_ref to the service's operator", true)
		return
	}

	// Log the response before encryption for debugging. Anything but a 200 is dumped, which
	// includes 201/202 successes and relayed upstream error bodies, so the dump goes through the
	// masker with the host's rules at every depth; the status code is kept outside the body
	// so it stays readable under default-deny.
	if statusCode != http.StatusOK {
		aepr.Log.Infof("RESPONSE_DUMP_BEFORE_ENCRYPT: status_code=%d\n%s", statusCode, maskedResponseDump(jsonBytes))
	}

	if header == nil {
		header = map[string]string{}
	}
	header["Content-Type"] = contentType

	aepr.WriteResponseAsBytes(statusCode, header, jsonBytes)
}

// maskedResponseDump renders a marshalled response body for a log line with the host's mask
// rules applied at every depth.
func maskedResponseDump(jsonBytes []byte) string {
	return maskedJSONDump(jsonBytes, false)
}

// maskedJSONDump renders a marshalled JSON object for a log with the host's mask rules applied
// at every depth (utils.MaskForLog), indented when asked. It works from the bytes rather than
// the original map so that typed slices and structs inside are seen as plain JSON and nothing
// slips past the walker. It never returns the raw body: when the bytes cannot be read back or
// re-marshalled, the text says so instead.
func maskedJSONDump(jsonBytes []byte, indent bool) string {
	var body utils.JSON
	dec := json.NewDecoder(bytes.NewReader(jsonBytes))
	dec.UseNumber() // keep every digit: a float64 would round a large id and print it in exponent form
	if err := dec.Decode(&body); err != nil {
		return fmt.Sprintf("(body not dumped: %v)", err)
	}
	var masked []byte
	var err error
	if indent {
		masked, err = json.MarshalIndent(utils.MaskForLog(body), "", "  ")
	} else {
		masked, err = json.Marshal(utils.MaskForLog(body))
	}
	if err != nil {
		return fmt.Sprintf("(body not dumped: %v)", err)
	}
	return string(masked)
}

func (aepr *DXAPIEndPointRequest) WriteResponseAsBytes(statusCode int, header map[string]string, bodyAsBytes []byte) {
	// TRACE: response_write_start
	responseWriteStartTime := time.Now()
	aepr.logResponseTrace("response_write_start", responseWriteStartTime, statusCode, "")

	if aepr.ResponseHeaderSent {
		_ = aepr.Log.WarnAndCreateErrorf("SHOULD_NOT_HAPPEN:RESPONSE_HEADER_ALREADY_SENT")
		aepr.logResponseTrace("response_write_end", responseWriteStartTime, statusCode, "RESPONSE_HEADER_ALREADY_SENT")
		return
	}
	responseWriter := *aepr.GetResponseWriter()

	switch aepr.EndPoint.EndPointType {
	case EndPointTypeHTTPEndToEndEncryptionV2:
		// Check if EncryptionParameters was populated during request preprocessing
		// If nil, it means preprocessing failed (used/expired prekey, replay attack, etc.)
		// Send unencrypted error telling client to refresh prekey
		if aepr.EncryptionParameters == nil {
			// Log error with stack trace and raw request dump (decrypted dump unavailable since decryption failed)
			errMsg := fmt.Sprintf("E2EE_ENCRYPTION_PARAMETERS_NIL:PREKEY_MISSING_OR_USED:status=%d", statusCode)
			err := errors.New(errMsg)

			requestDump, err2 := aepr.RequestDumpAsString()
			if err2 != nil {
				requestDump = "DUMP REQUEST FAIL"
			}

			aepr.Log.LogText(err, log.DXLogLevelError, "", requestDump)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, statusCode, "E2EE_PREKEY_MISSING_FALLBACK_TO_PLAIN")

			// Determine if this is a captcha endpoint
			isCaptchaEndpoint := strings.Contains(aepr.EndPoint.Uri, "captcha")

			// Send plain error response instructing client to refresh prekey/captcha
			// This happens when:
			// 1. Prekey already used (deleted after first use)
			// 2. Prekey expired (TTL elapsed)
			// 3. Replay attack (same prekey reused)
			var errorResponse utils.JSON
			if isCaptchaEndpoint {
				errorResponse = utils.JSON{
					"status":         http.StatusText(statusCode),
					"status_code":    statusCode,
					"reason":         "REFRESH_CAPTCHA",
					"reason_message": "Captcha missing, expired, or already used. Please call /prekey_captcha to get a new captcha.",
				}
			} else {
				errorResponse = utils.JSON{
					"status":         http.StatusText(statusCode),
					"status_code":    statusCode,
					"reason":         "REFRESH_PREKEY",
					"reason_message": "Prekey missing, expired, or already used. Please call /prekey to get a new prekey.",
				}
			}
			errorResponse, errorContentType := aepr.plainRefusal(statusCode, errorResponse)
			errorBytes, _ := json.Marshal(errorResponse)

			responseWriter.Header().Set("Content-Type", errorContentType)
			responseWriter.WriteHeader(statusCode)
			aepr.ResponseHeaderSent = true
			aepr.ResponseStatusCode = statusCode

			_, err = responseWriter.Write(errorBytes)
			if err != nil {
				aepr.Log.Warnf("ERROR_WRITING_PREKEY_REFRESH_RESPONSE:%v", err)
			}
			aepr.ResponseBodySent = true

			traceMsg := "REFRESH_PREKEY_SENT"
			if isCaptchaEndpoint {
				traceMsg = "REFRESH_CAPTCHA_SENT"
			}
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, statusCode, traceMsg)
			return
		}

		preKeyIndex, err := utils.GetStringFromKV(aepr.EncryptionParameters, "PRE_KEY_INDEX")
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:ERROR_GET_PRE_KEY_INDEX:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "ERROR_GET_PRE_KEY_INDEX")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}

		payLoadStatusCodeAsBytes := make([]byte, 8)
		// --- BIG-ENDIAN ---
		binary.BigEndian.PutUint64(payLoadStatusCodeAsBytes, uint64(statusCode))

		payLoadStatusCodeAsBase64 := base64.StdEncoding.EncodeToString(payLoadStatusCodeAsBytes)

		lvPayLoadStatusCode, err := lv.NewLV([]byte(payLoadStatusCodeAsBase64))
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:ERROR_NEW_LV_PAYLOAD_STATUS_CODE:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "ERROR_NEW_LV_PAYLOAD_STATUS_CODE")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}

		payLoadHeaderAsBytes, err := json.Marshal(header)
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:ERROR_MARSHAL_PAYLOAD_HEADER_AS_BYTES:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "ERROR_MARSHAL_PAYLOAD_HEADER_AS_BYTES")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}
		payLoadHeaderAsBase64 := base64.StdEncoding.EncodeToString(payLoadHeaderAsBytes)

		lvPayLoadHeader, err := lv.NewLV([]byte(payLoadHeaderAsBase64))
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:ERROR_NEW_LV_PAYLOAD_HEADER:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "ERROR_NEW_LV_PAYLOAD_HEADER")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}

		payLoadBodyAsBase64 := base64.StdEncoding.EncodeToString(bodyAsBytes)

		lvPayLoadBody, err := lv.NewLV([]byte(payLoadBodyAsBase64))
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:ERROR_NEW_LV_PAYLOAD_BODY:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "ERROR_NEW_LV_PAYLOAD_BODY")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}

		edB0PrivateKeyAsBytes, err := utils.GetBytesFromKV(aepr.EncryptionParameters, "ED_B0_PRIVATE_KEY_AS_BYTES")
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:ERROR_GET_ED_B0_PRIVATE_KEY_AS_BYTES:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "ERROR_GET_ED_B0_PRIVATE_KEY_AS_BYTES")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}
		sharedKey2AsBytes, err := utils.GetBytesFromKV(aepr.EncryptionParameters, "SHARED_KEY_2_AS_BYTES")
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:ERROR_GET_SHARED_KEY_2_AS_BYTES:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "ERROR_GET_SHARED_KEY_2_AS_BYTES")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}

		if OnE2EEPrekeyPack == nil {
			aepr.Log.Errorf(err, "NOT_IMPLEMENTED:OnE2EEPrekeyPack_IS_NIL:%v", aepr.EndPoint.EndPointType)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusUnprocessableEntity, "OnE2EEPrekeyPack_IS_NIL")
			aepr.answerPackFailure(responseWriter, http.StatusUnprocessableEntity)
			return
		}

		dataBlockEnvelopeAsHexString, err := OnE2EEPrekeyPack(aepr, preKeyIndex, edB0PrivateKeyAsBytes, sharedKey2AsBytes, lvPayLoadStatusCode, lvPayLoadHeader, lvPayLoadBody)
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:ERROR_PACKLVPAYLOAD:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "ERROR_PACKLVPAYLOAD")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}

		responseWriter.WriteHeader(statusCode)
		aepr.ResponseStatusCode = statusCode

		aepr.ResponseHeaderSent = true

		rawPayload := utils.JSON{
			"d": dataBlockEnvelopeAsHexString,
		}
		rawBodyAsBytes, err := json.Marshal(rawPayload)
		if aepr.ResponseBodySent {
			_ = aepr.Log.WarnAndCreateErrorf("SHOULD_NOT_HAPPEN:RESPONSE_BODY_ALREADY_SENT")
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "RESPONSE_BODY_ALREADY_SENT")
			responseWriter.WriteHeader(http.StatusBadRequest)
			return
		}
		_, err = responseWriter.Write(rawBodyAsBytes)
		if err != nil {
			_ = aepr.Log.WarnAndCreateErrorf("SHOULD_NOT_HAPPEN:ERROR_AT_WRITE_RESPONSE=%s", err.Error())
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "ERROR_AT_WRITE_RESPONSE")
			responseWriter.WriteHeader(http.StatusBadRequest)
			return
		}

		aepr.ResponseBodySent = true
		if statusCode != http.StatusOK {
			if bodyAsBytes != nil {
				aepr._responseErrorAsString = ""
			} else {
				aepr._responseErrorAsString = string(bodyAsBytes)
			}
		}

		// TRACE: response_write_end (E2EE success)
		aepr.logResponseTrace("response_write_end", responseWriteStartTime, statusCode, "")

	case EndPointTypeHTTPEndToEndEncryptionV3:
		// V3 (persistent-session inner envelope) response.
		//
		// EncryptionParameters carries opaque host state set by OnE2EEV3Unpack
		// (connection_id, mode flag for legacy/bootstrap/bulk, etc.). If it is
		// nil, request preprocessing failed before the unpack hook could
		// populate it; reply with a plain JSON REFRESH_SESSION so the mobile
		// can re-bootstrap, mirroring the V2 REFRESH_PREKEY pattern.
		if aepr.EncryptionParameters == nil {
			errMsg := fmt.Sprintf("V3_ENCRYPTION_PARAMETERS_NIL:SESSION_MISSING_OR_USED:status=%d", statusCode)
			err := errors.New(errMsg)

			requestDump, err2 := aepr.RequestDumpAsString()
			if err2 != nil {
				requestDump = "DUMP REQUEST FAIL"
			}
			aepr.Log.LogText(err, log.DXLogLevelError, "", requestDump)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, statusCode, "V3_SESSION_MISSING_FALLBACK_TO_PLAIN")

			errorResponse := utils.JSON{
				"status":         http.StatusText(statusCode),
				"status_code":    statusCode,
				"reason":         "REFRESH_SESSION",
				"reason_message": "Session not found or expired. Please call /v1/startup_1 to bootstrap a new session.",
			}
			errorResponse, errorContentType := aepr.plainRefusal(statusCode, errorResponse)
			errorBytes, _ := json.Marshal(errorResponse)
			responseWriter.Header().Set("Content-Type", errorContentType)
			responseWriter.WriteHeader(statusCode)
			aepr.ResponseHeaderSent = true
			aepr.ResponseStatusCode = statusCode
			_, _ = responseWriter.Write(errorBytes)
			aepr.ResponseBodySent = true
			return
		}

		if OnE2EEV3Pack == nil {
			aepr.Log.Errorf(nil, "NOT_IMPLEMENTED:OnE2EEV3Pack_IS_NIL:%v", aepr.EndPoint.EndPointType)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusUnprocessableEntity, "OnE2EEV3Pack_IS_NIL")
			aepr.answerPackFailure(responseWriter, http.StatusUnprocessableEntity)
			return
		}

		// Pack the response payload (status, header, body) as LVs in the same
		// order V2 uses, so host implementations can share helpers.
		payLoadStatusCodeAsBytesV3 := make([]byte, 8)
		binary.BigEndian.PutUint64(payLoadStatusCodeAsBytesV3, uint64(statusCode))
		payLoadStatusCodeAsBase64V3 := base64.StdEncoding.EncodeToString(payLoadStatusCodeAsBytesV3)
		lvPayLoadStatusCodeV3, err := lv.NewLV([]byte(payLoadStatusCodeAsBase64V3))
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:V3_ERROR_NEW_LV_PAYLOAD_STATUS_CODE:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "V3_ERROR_NEW_LV_PAYLOAD_STATUS_CODE")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}

		payLoadHeaderAsBytesV3, err := json.Marshal(header)
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:V3_ERROR_MARSHAL_PAYLOAD_HEADER_AS_BYTES:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "V3_ERROR_MARSHAL_PAYLOAD_HEADER_AS_BYTES")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}
		lvPayLoadHeaderV3, err := lv.NewLV([]byte(base64.StdEncoding.EncodeToString(payLoadHeaderAsBytesV3)))
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:V3_ERROR_NEW_LV_PAYLOAD_HEADER:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "V3_ERROR_NEW_LV_PAYLOAD_HEADER")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}
		lvPayLoadBodyV3, err := lv.NewLV([]byte(base64.StdEncoding.EncodeToString(bodyAsBytes)))
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:V3_ERROR_NEW_LV_PAYLOAD_BODY:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "V3_ERROR_NEW_LV_PAYLOAD_BODY")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}

		responseBytesV3, err := OnE2EEV3Pack(aepr, aepr.EncryptionParameters, lvPayLoadStatusCodeV3, lvPayLoadHeaderV3, lvPayLoadBodyV3)
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:V3_ERROR_PACK:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "V3_ERROR_PACK")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}

		responseWriter.Header().Set("Content-Type", "application/json")
		responseWriter.WriteHeader(statusCode)
		aepr.ResponseStatusCode = statusCode
		aepr.ResponseHeaderSent = true

		if aepr.ResponseBodySent {
			_ = aepr.Log.WarnAndCreateErrorf("SHOULD_NOT_HAPPEN:V3_RESPONSE_BODY_ALREADY_SENT")
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "V3_RESPONSE_BODY_ALREADY_SENT")
			responseWriter.WriteHeader(http.StatusBadRequest)
			return
		}
		if _, err = responseWriter.Write(responseBytesV3); err != nil {
			_ = aepr.Log.WarnAndCreateErrorf("SHOULD_NOT_HAPPEN:V3_ERROR_AT_WRITE_RESPONSE=%s", err.Error())
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "V3_ERROR_AT_WRITE_RESPONSE")
			return
		}
		aepr.ResponseBodySent = true

		// TRACE: response_write_end (V3 success)
		aepr.logResponseTrace("response_write_end", responseWriteStartTime, statusCode, "")

	case EndPointTypeHTTPEndToEndEncryptionV4:
		// V4 (persistent-session inner envelope, little-endian LVLE) response.
		// Same semantics as V3; uses LVLE framing so OnE2EEV4Pack receives *lv.LVLE
		// payloads directly, without the LV→LVLE conversion V3 requires.
		if aepr.EncryptionParameters == nil {
			errMsg := fmt.Sprintf("V4_ENCRYPTION_PARAMETERS_NIL:SESSION_MISSING_OR_USED:status=%d", statusCode)
			err := errors.New(errMsg)

			requestDump, err2 := aepr.RequestDumpAsString()
			if err2 != nil {
				requestDump = "DUMP REQUEST FAIL"
			}
			aepr.Log.LogText(err, log.DXLogLevelError, "", requestDump)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, statusCode, "V4_SESSION_MISSING_FALLBACK_TO_PLAIN")

			errorResponse := utils.JSON{
				"status":         http.StatusText(statusCode),
				"status_code":    statusCode,
				"reason":         "REFRESH_SESSION",
				"reason_message": "Session not found or expired. Please call /v1/startup_1 to bootstrap a new session.",
			}
			errorResponse, errorContentType := aepr.plainRefusal(statusCode, errorResponse)
			errorBytes, _ := json.Marshal(errorResponse)
			responseWriter.Header().Set("Content-Type", errorContentType)
			responseWriter.WriteHeader(statusCode)
			aepr.ResponseHeaderSent = true
			aepr.ResponseStatusCode = statusCode
			_, _ = responseWriter.Write(errorBytes)
			aepr.ResponseBodySent = true
			return
		}

		if OnE2EEV4Pack == nil {
			aepr.Log.Errorf(nil, "NOT_IMPLEMENTED:OnE2EEV4Pack_IS_NIL:%v", aepr.EndPoint.EndPointType)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusUnprocessableEntity, "OnE2EEV4Pack_IS_NIL")
			aepr.answerPackFailure(responseWriter, http.StatusUnprocessableEntity)
			return
		}

		payLoadStatusCodeAsBytesV4 := make([]byte, 8)
		binary.BigEndian.PutUint64(payLoadStatusCodeAsBytesV4, uint64(statusCode))
		payLoadStatusCodeAsBase64V4 := base64.StdEncoding.EncodeToString(payLoadStatusCodeAsBytesV4)
		lvPayLoadStatusCodeV4, err := lv.NewLVLE([]byte(payLoadStatusCodeAsBase64V4))
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:V4_ERROR_NEW_LVLE_PAYLOAD_STATUS_CODE:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "V4_ERROR_NEW_LVLE_PAYLOAD_STATUS_CODE")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}

		payLoadHeaderAsBytesV4, err := json.Marshal(header)
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:V4_ERROR_MARSHAL_PAYLOAD_HEADER_AS_BYTES:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "V4_ERROR_MARSHAL_PAYLOAD_HEADER_AS_BYTES")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}
		lvPayLoadHeaderV4, err := lv.NewLVLE([]byte(base64.StdEncoding.EncodeToString(payLoadHeaderAsBytesV4)))
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:V4_ERROR_NEW_LVLE_PAYLOAD_HEADER:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "V4_ERROR_NEW_LVLE_PAYLOAD_HEADER")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}
		lvPayLoadBodyV4, err := lv.NewLVLE([]byte(base64.StdEncoding.EncodeToString(bodyAsBytes)))
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:V4_ERROR_NEW_LVLE_PAYLOAD_BODY:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "V4_ERROR_NEW_LVLE_PAYLOAD_BODY")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}

		responseBytesV4, err := OnE2EEV4Pack(aepr, aepr.EncryptionParameters, lvPayLoadStatusCodeV4, lvPayLoadHeaderV4, lvPayLoadBodyV4)
		if err != nil {
			aepr.Log.Errorf(err, "SHOULD_NOT_HAPPEN:V4_ERROR_PACK:%+v\n", err)
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "V4_ERROR_PACK")
			aepr.answerPackFailure(responseWriter, http.StatusBadRequest)
			return
		}

		responseWriter.Header().Set("Content-Type", "application/json")
		responseWriter.WriteHeader(statusCode)
		aepr.ResponseStatusCode = statusCode
		aepr.ResponseHeaderSent = true

		if aepr.ResponseBodySent {
			_ = aepr.Log.WarnAndCreateErrorf("SHOULD_NOT_HAPPEN:V4_RESPONSE_BODY_ALREADY_SENT")
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "V4_RESPONSE_BODY_ALREADY_SENT")
			responseWriter.WriteHeader(http.StatusBadRequest)
			return
		}
		if _, err = responseWriter.Write(responseBytesV4); err != nil {
			_ = aepr.Log.WarnAndCreateErrorf("SHOULD_NOT_HAPPEN:V4_ERROR_AT_WRITE_RESPONSE=%s", err.Error())
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, http.StatusBadRequest, "V4_ERROR_AT_WRITE_RESPONSE")
			return
		}
		aepr.ResponseBodySent = true

		// TRACE: response_write_end (V4 success)
		aepr.logResponseTrace("response_write_end", responseWriteStartTime, statusCode, "")

	default:
		for k, v := range header {
			responseWriter.Header().Set(k, v)
		}
		responseWriter.WriteHeader(statusCode)
		aepr.ResponseStatusCode = statusCode

		aepr.ResponseHeaderSent = true
		if aepr.ResponseBodySent {
			_ = aepr.Log.WarnAndCreateErrorf("SHOULD_NOT_HAPPEN:RESPONSE_BODY_ALREADY_SENT")
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, statusCode, "RESPONSE_BODY_ALREADY_SENT")
			return
		}
		_, err := responseWriter.Write(bodyAsBytes)
		if err != nil {
			_ = aepr.Log.WarnAndCreateErrorf("SHOULD_NOT_HAPPEN:ERROR_AT_WRITE_RESPONSE=%s", err.Error())
			aepr.logResponseTrace("response_write_end", responseWriteStartTime, statusCode, "ERROR_AT_WRITE_RESPONSE")
			return
		}
		aepr.ResponseBodySent = true
		if statusCode != http.StatusOK {
			if bodyAsBytes != nil {
				aepr._responseErrorAsString = ""
			} else {
				aepr._responseErrorAsString = string(bodyAsBytes)
			}
		}

		// TRACE: response_write_end (default success)
		aepr.logResponseTrace("response_write_end", responseWriteStartTime, statusCode, "")
	}
	return
}

// answerPackFailure answers a response that could not be encrypted: the status
// alone. It counts as the answer of the request, so nothing runs or writes
// after it: a handler does not run for a caller whose refusal was not packed.
func (aepr *DXAPIEndPointRequest) answerPackFailure(w http.ResponseWriter, statusCode int) {
	aepr.ResponseHeaderSent = true
	aepr.ResponseStatusCode = statusCode
	w.WriteHeader(statusCode)
}

func (aepr *DXAPIEndPointRequest) NewAPIEndPointRequestParameter(aepp DXAPIEndPointParameter) *DXAPIEndPointRequestParameterValue {
	aerp := DXAPIEndPointRequestParameterValue{Owner: aepr, Metadata: aepp}
	aepr.ParameterValues[aepp.NameId] = &aerp
	return &aerp
}

func (aepr *DXAPIEndPointRequest) PreProcessRequest() (err error) {
	if aepr.EndPoint.RequestMaxContentLength > 0 {
		if aepr.Request.ContentLength > aepr.EndPoint.RequestMaxContentLength {
			return aepr.WriteResponseAndNewErrorf(http.StatusRequestEntityTooLarge, "", "REQUEST_MAX_CONTENT_LENGTH_EXCEEDED:%d<%d", aepr.EndPoint.RequestMaxContentLength, aepr.Request.ContentLength)
		}
	}
	aepr.ParameterValues = map[string]*DXAPIEndPointRequestParameterValue{}
	aepr.CurrentUser = DXAPIUser{}
	// LocalData is made per request by NewEndPointRequest, and
	// OnBeforePreProcessRequest runs before this: what that hook put here is
	// kept for the middlewares and the handler. Only a request built without
	// it gets a fresh map.
	if aepr.LocalData == nil {
		aepr.LocalData = map[string]any{}
	}
	aepr.ErrorMessage = []string{}
	aepr.ResponseHeaderSent = false
	aepr.ResponseBodySent = false
	aepr.RequestBodyAsBytes = nil
	if aepr.Request.Method != aepr.EndPoint.Method {
		if aepr.Request.Method == "OPTIONS" {
			aepr.WriteResponseAsBytes(http.StatusOK, nil, []byte(""))
			return nil
		}
		return aepr.WriteResponseAndNewErrorf(http.StatusMethodNotAllowed, "", "METHOD_NOT_ALLOWED:%s!=%s", aepr.Request.Method, aepr.EndPoint.Method)
	}
	if err := aepr.readIdempotencyKey(); err != nil {
		return err
	}
	xVar := aepr.Request.Header.Get("X-Var")
	var xVarJSON map[string]interface{}
	if xVar != "" {
		err := json.Unmarshal([]byte(xVar), &xVarJSON)
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "ERROR_PARSING_HEADER_X-VAR_AS_JSON: %v", err.Error())
		}
		for _, v := range aepr.EndPoint.Parameters {
			rpv := aepr.NewAPIEndPointRequestParameter(v)
			aepr.ParameterValues[v.NameId] = rpv
			variablePath := v.NameId
			err := rpv.SetRawValue(xVarJSON[v.NameId], variablePath)
			if err != nil {
				return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", err.Error())
			}
			if (rpv.Metadata.IsMustExist) && (rpv.RawValue == nil) && (!rpv.Metadata.IsNullable) {
				s := fmt.Sprintf("MANDATORY_PARAMETER_NOT_EXIST:%s", variablePath)
				return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, s, s)
			}
			if rpv.RawValue != nil {
				err = rpv.Validate()
				if err != nil {
					aepr.WriteResponseAsError(http.StatusUnprocessableEntity, err)
					return err
				}
			}
		}
	}
	switch aepr.EndPoint.Method {
	case "GET", "DELETE":
		for _, v := range aepr.EndPoint.Parameters {
			rpv := aepr.NewAPIEndPointRequestParameter(v)
			aepr.ParameterValues[v.NameId] = rpv
			variablePath := v.NameId
			err := rpv.SetRawValue(aepr.Request.FormValue(v.NameId), variablePath)
			if err != nil {
				return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", err.Error())
			}
			// FormValue answers "" for a key the query leaves out, as for
			// one sent empty. An optional parameter left out is not held to
			// its bounds; a mandatory one, or one sent empty, is.
			_, sent := aepr.Request.Form[v.NameId]
			rpv.isLeftOutOfQuery = !sent && !v.IsMustExist
			if (rpv.Metadata.IsMustExist) && (rpv.RawValue == nil) && (!rpv.Metadata.IsNullable) {
				s := fmt.Sprintf("MANDATORY_PARAMETER_NOT_EXIST:%s", variablePath)
				return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, s, s)
			}
			if rpv.RawValue != nil {
				err = rpv.Validate()
				if err != nil {
					aepr.WriteResponseAsError(http.StatusUnprocessableEntity, err)
					return err
				}
			}
		}
	case "POST", "PUT":
		switch aepr.EndPoint.RequestContentType {
		case utilsHttp.RequestContentTypeApplicationOctetStream:
			for _, v := range aepr.EndPoint.Parameters {
				rpv, ok := aepr.ParameterValues[v.NameId]
				variablePath := v.NameId
				if v.IsMustExist {
					if !ok {
						s := fmt.Sprintf("MANDATORY_PARAMETER_NOT_EXIST:%s", variablePath)
						return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, s, s)
					}
				}
				// Only X-Var fills ParameterValues on this path, so an optional
				// parameter the caller left out has no entry at all.
				if ok && rpv.RawValue != nil {
					err = rpv.Validate()
					if err != nil {
						aepr.WriteResponseAsError(http.StatusUnprocessableEntity, err)
						return err
					}
				}
			}
			return aepr.preProcessRequestAsApplicationOctetStream()
		case utilsHttp.RequestContentTypeApplicationJSON:
			return aepr.preProcessRequestAsApplicationJSON()
		case utilsHttp.RequestContentTypeMultiPartFormData:
			return aepr.preProcessRequestAsMultiPartFormData()
		case utilsHttp.RequestContentTypeNone:
			return aepr.preProcessRequestWithoutBody()
		default:
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "Request content-type is not supported yet (%v)", aepr.EndPoint.RequestContentType)
		}
	default:
		return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "Request method is not supported yet (%v)", aepr.EndPoint.Method)
	}
	return nil
}

const (
	// defaultMultiPartMaxRequestBytes caps a whole multipart request when the
	// endpoint declares no RequestMaxContentLength of its own. It is generous for
	// a chat attachment -- a photo, a scan, a short clip -- and small enough that
	// one request cannot fill the temp directory.
	defaultMultiPartMaxRequestBytes int64 = 32 << 20
	// multiPartMaxMemoryBytes is how much of the form is held in memory before
	// ParseMultipartForm spills the rest to temp files. The file part is meant to
	// spill: it is streamed to object storage rather than read into the process.
	multiPartMaxMemoryBytes int64 = 10 << 20
)

// A file cannot travel inside a JSON body, so the endpoints that take one are
// registered multipart. Until this existed the POST switch fell through to its
// default and answered 422 before the handler ran, which left every file upload
// endpoint dead.
//
// The value parts are surfaced exactly as JSON body keys are: each declared
// parameter is looked up by name and handed to the same
// processEndPointRequestParameterValues, so both transports agree on what a body
// value becomes -- the same mandatory check, the same validation, and the same
// silent drop of a part matching no declared parameter. The file part is left in
// the parsed form for the handler to take with FormFile; it is never a declared
// parameter, so nothing here binds it.
func (aepr *DXAPIEndPointRequest) preProcessRequestAsMultiPartFormData() (err error) {
	actualContentType := aepr.Request.Header.Get("Content-Type")
	if actualContentType != "" && !strings.Contains(actualContentType, "multipart/form-data") {
		return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "REQUEST_CONTENT_TYPE_IS_NOT_MULTIPART_FORM_DATA: %s", actualContentType)
	}

	// The Content-Length check at the top of PreProcessRequest is advisory: a
	// chunked upload sends none and a wrong one can be sent deliberately, so the
	// ceiling that counts is enforced here as the body is read.
	maxRequestBytes := aepr.EndPoint.RequestMaxContentLength
	if maxRequestBytes <= 0 {
		maxRequestBytes = defaultMultiPartMaxRequestBytes
	}
	aepr.Request.Body = http.MaxBytesReader(*aepr.ResponseWriter, aepr.Request.Body, maxRequestBytes)

	if err = aepr.Request.ParseMultipartForm(multiPartMaxMemoryBytes); err != nil {
		var maxBytesErr *http.MaxBytesError
		if stderrors.As(err, &maxBytesErr) {
			return aepr.WriteResponseAndNewErrorf(http.StatusRequestEntityTooLarge, "", "REQUEST_MAX_CONTENT_LENGTH_EXCEEDED:%d", maxRequestBytes)
		}
		return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "REQUEST_MULTIPART_FORM_CANT_BE_PARSED:%v", err.Error())
	}

	// Read from MultipartForm.Value rather than FormValue: FormValue merges the
	// URL query into the body parameters, which would let a caller supply a body
	// field from the query string of a request whose body says otherwise.
	bodyAsJSON := utils.JSON{}
	if aepr.Request.MultipartForm != nil {
		for _, v := range aepr.EndPoint.Parameters {
			formValues, ok := aepr.Request.MultipartForm.Value[v.NameId]
			if !ok || len(formValues) == 0 {
				continue
			}
			bodyAsJSON[v.NameId] = multiPartValueToNative(v.Type, formValues[0])
		}
	}

	switch aepr.EndPoint.EndPointType {
	case EndPointTypeHTTPJSON, EndPointTypeHTTPDownloadStream:
		return aepr.processEndPointRequestParameterValues(bodyAsJSON)
	default:
		return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "REQUEST_CONTENT_TYPE_MULTIPART_ENDPOINT_TYPE_X_NOT_IMPLEMENTED_YET:%v", aepr.EndPoint.EndPointType)
	}
}

// multiPartValueToNative maps one text form value to the type the parameter
// resolvers expect, chosen from the declared type rather than guessed from the
// text. Multipart carries every value as a string, so something has to decide
// that "12" is a number where a session id is wanted and the literal text where
// a caption is wanted; reading the declaration is what stops an all-digit caption
// becoming a number and then being rejected as one. A value that does not parse
// for its declared type is passed through untouched, so Validate reports the same
// mismatch it would for JSON rather than this hiding it.
func multiPartValueToNative(t dxlibTypes.APIParameterType, s string) any {
	switch t {
	case dxlibTypes.APIParameterTypeInt64, dxlibTypes.APIParameterTypeInt64P,
		dxlibTypes.APIParameterTypeInt64ZP, dxlibTypes.APIParameterTypeNullableInt64,
		dxlibTypes.APIParameterTypeID:
		// Read as an integer, never through a float: an id past 2^53 would
		// come out as its neighbour.
		if i, parseErr := strconv.ParseInt(s, 10, 64); parseErr == nil {
			return i
		}
		return s
	case dxlibTypes.APIParameterTypeFloat64, dxlibTypes.APIParameterTypeFloat64P,
		dxlibTypes.APIParameterTypeFloat64ZP:
		if f, parseErr := strconv.ParseFloat(s, 64); parseErr == nil {
			return f
		}
		return s
	case dxlibTypes.APIParameterTypeBoolean:
		if b, parseErr := strconv.ParseBool(s); parseErr == nil {
			return b
		}
		return s
	default:
		return s
	}
}

func (aepr *DXAPIEndPointRequest) preProcessRequestAsApplicationOctetStream() (err error) {
	switch aepr.EndPoint.EndPointType {
	case EndPointTypeHTTPUploadStream:
		return nil
	case EndPointTypeWS:
		return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "REQUEST_CONTENT_TYPE_OCTETSTREAM_ENDPOINT_TYPE_X_NOT_IMPLEMENTED_YET:%v", aepr.EndPoint.Method)
	default:
		aepr.RequestBodyAsBytes, err = aepr.readCappedBody()
		if err != nil {
			if tooLarge := aepr.writeIfBodyTooLarge(err); tooLarge != nil {
				return tooLarge
			}
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "ERROR_READING_REQUEST_BODY: %v", err.Error())
		}
	}
	return nil
}

// readCappedBody reads the whole request body, holding it to the endpoint's
// RequestMaxContentLength when one is set. The Content-Length check at the top
// of PreProcessRequest cannot do that alone: a chunked request sends none.
func (aepr *DXAPIEndPointRequest) readCappedBody() ([]byte, error) {
	if aepr.EndPoint.RequestMaxContentLength > 0 {
		aepr.Request.Body = http.MaxBytesReader(*aepr.ResponseWriter, aepr.Request.Body, aepr.EndPoint.RequestMaxContentLength)
	}
	return io.ReadAll(aepr.Request.Body)
}

// writeIfBodyTooLarge answers 413 when err is readCappedBody hitting the
// ceiling, as a declared oversize Content-Length is answered, and returns nil
// for any other error.
func (aepr *DXAPIEndPointRequest) writeIfBodyTooLarge(err error) error {
	var maxBytesErr *http.MaxBytesError
	if !stderrors.As(err, &maxBytesErr) {
		return nil
	}
	return aepr.WriteResponseAndNewErrorf(http.StatusRequestEntityTooLarge, "", "REQUEST_MAX_CONTENT_LENGTH_EXCEEDED:%d", aepr.EndPoint.RequestMaxContentLength)
}

// preProcessRequestWithoutBody handles a POST or PUT to an operation that
// declares no request body (RequestContentTypeNone, an OpenAPI operation
// without requestBody). Clients and generated SDKs send such a call with no
// body or with an empty JSON object, and both are accepted. Any other body is
// refused, since the operation reads nothing from it and a value sent there
// would be dropped without a word. Parameters on such an operation come only
// from X-Var (x-dxlib-parameters), read above; the mandatory ones are checked
// here, as on the octet-stream path.
func (aepr *DXAPIEndPointRequest) preProcessRequestWithoutBody() (err error) {
	for _, v := range aepr.EndPoint.Parameters {
		rpv, ok := aepr.ParameterValues[v.NameId]
		if v.IsMustExist && (!ok || (rpv.RawValue == nil && !v.IsNullable)) {
			s := fmt.Sprintf("MANDATORY_PARAMETER_NOT_EXIST:%s", v.NameId)
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, s, s)
		}
	}
	aepr.RequestBodyAsBytes, err = aepr.readCappedBody()
	if err != nil {
		if tooLarge := aepr.writeIfBodyTooLarge(err); tooLarge != nil {
			return tooLarge
		}
		return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "REQUEST_BODY_CANT_BE_READ:%v (%d bytes read)", err.Error(), len(aepr.RequestBodyAsBytes))
	}
	if !isEmptyOrEmptyJSONObject(aepr.RequestBodyAsBytes) {
		return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "REQUEST_BODY_NOT_DECLARED",
			"REQUEST_BODY_NOT_DECLARED:%s %s declares no request body; send none or {} (got %d bytes, not echoed)",
			aepr.EndPoint.Method, aepr.EndPoint.Uri, len(aepr.RequestBodyAsBytes))
	}
	return nil
}

// isEmptyOrEmptyJSONObject is true for a body of nothing but white space, and
// for "{}" with white space around or inside it.
func isEmptyOrEmptyJSONObject(b []byte) bool {
	t := strings.TrimSpace(string(b))
	if t == "" {
		return true
	}
	if t[0] != '{' || t[len(t)-1] != '}' {
		return false
	}
	return strings.TrimSpace(t[1:len(t)-1]) == ""
}

func (aepr *DXAPIEndPointRequest) preProcessRequestAsApplicationJSON() (err error) {
	actualContentType := aepr.Request.Header.Get("Content-Type")
	if actualContentType != "" {
		if !strings.Contains(actualContentType, "application/json") {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "REQUEST_CONTENT_TYPE_IS_NOT_APPLICATION_JSON: %s", actualContentType)
		}
	}
	bodyAsJSON := utils.JSON{}
	aepr.RequestBodyAsBytes, err = aepr.readCappedBody()
	if err != nil {
		if tooLarge := aepr.writeIfBodyTooLarge(err); tooLarge != nil {
			return tooLarge
		}
		return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "REQUEST_BODY_CANT_BE_READ:%v (%d bytes read)", err.Error(), len(aepr.RequestBodyAsBytes))
	}

	if len(aepr.RequestBodyAsBytes) > 0 {
		err = json.Unmarshal(aepr.RequestBodyAsBytes, &bodyAsJSON)
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "REQUEST_BODY_CANT_BE_PARSED_AS_JSON:%v (body of %d bytes, not echoed since it may hold credentials)", err.Error(), len(aepr.RequestBodyAsBytes))
		}
	}

	switch aepr.EndPoint.EndPointType {
	case EndPointTypeHTTPJSON, EndPointTypeHTTPDownloadStream:
		err := aepr.processEndPointRequestParameterValues(bodyAsJSON)
		if err != nil {
			return err
		}
	case EndPointTypeHTTPEndToEndEncryptionV1:
		return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "REQUEST_CONTENT_TYPE_JSON_ENDPOINT_TYPE_X_NOT_IMPLEMENTED_YET:%v", aepr.EndPoint.Method)
	case EndPointTypeHTTPEndToEndEncryptionV3:
		// V3 (persistent-session inner envelope).
		// The host implementation in OnE2EEV3Unpack inspects bodyAsJSON to
		// dispatch among bootstrap (/v1/startup_1), bulk (post-bootstrap), and
		// legacy (already-shipped mobile builds), and returns enough state
		// for OnE2EEV3Pack to produce the matching response on the way out.
		if OnE2EEV3Unpack == nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "NOT_IMPLEMENTED", "NOT_IMPLEMENTED:OnE2EEV3Unpack_IS_NIL:%v", aepr.EndPoint.EndPointType)
		}

		lvPayloadElementsV3, stateV3, err := OnE2EEV3Unpack(aepr, bodyAsJSON)
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "INVALID_INNER_ENVELOPE", "NOT_ERROR:V3_UNPACK_ERROR:%v", err.Error())
		}

		// Stash state so WriteResponseAsBytes can hand it to OnE2EEV3Pack.
		aepr.EncryptionParameters = stateV3

		// Bootstrap requests carry no application-level header/body — the
		// L32V client public keys are the entire payload. The hook signals
		// this by returning an empty payload slice; we skip parameter-value
		// processing in that case.
		if len(lvPayloadElementsV3) == 0 {
			return nil
		}

		// Bulk and legacy requests put the application header at index 0
		// and body at index 1, matching the V2 layout so existing
		// processEndPointRequestParameterValues can be reused.
		lvPayloadHeaderV3 := lvPayloadElementsV3[0]
		var lvPayloadBodyV3 *lv.LV
		if len(lvPayloadElementsV3) > 1 {
			lvPayloadBodyV3 = lvPayloadElementsV3[1]
		}

		payLoadHeaderAsBase64V3 := lvPayloadHeaderV3.Value
		payLoadHeaderAsBytesV3, err := base64.StdEncoding.DecodeString(string(payLoadHeaderAsBase64V3))
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "DATA_CORRUPT", "DATA_CORRUPT:V3_INVALID_DECODED_PAYLOAD_HEADER_FROM_BASE64")
		}
		payloadHeaderV3 := map[string]string{}
		err = json.Unmarshal(payLoadHeaderAsBytesV3, &payloadHeaderV3)
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "DATA_CORRUPT", "DATA_CORRUPT:V3_INVALID_UNMARSHAL_PAYLOAD_HEADER_BYTES")
		}
		aepr.EffectiveRequestHeader = payloadHeaderV3

		if lvPayloadBodyV3 != nil {
			payLoadBodyAsBase64V3 := lvPayloadBodyV3.Value
			payLoadBodyAsBytesV3, err := base64.StdEncoding.DecodeString(string(payLoadBodyAsBase64V3))
			if err != nil {
				return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "DATA_CORRUPT", "DATA_CORRUPT:V3_INVALID_DECODED_PAYLOAD_BODY_FROM_BASE64")
			}
			payloadBodyAsJSONV3 := utils.JSON{}
			err = json.Unmarshal(payLoadBodyAsBytesV3, &payloadBodyAsJSONV3)
			if err != nil {
				return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "DATA_CORRUPT", "DATA_CORRUPT:V3_INVALID_UNMARSHAL_PAYLOAD_BODY_BYTES")
			}
			aepr.DecryptedRequestBody = payloadBodyAsJSONV3
			err = aepr.processEndPointRequestParameterValues(payloadBodyAsJSONV3)
			if err != nil {
				return err
			}
		}

	case EndPointTypeHTTPEndToEndEncryptionV4:
		// V4 (persistent-session inner envelope, little-endian LVLE).
		// Same semantics as V3; OnE2EEV4Unpack returns []*lv.LVLE directly,
		// eliminating the LV→LVLE conversion V3's unpack hook requires.
		if OnE2EEV4Unpack == nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "NOT_IMPLEMENTED", "NOT_IMPLEMENTED:OnE2EEV4Unpack_IS_NIL:%v", aepr.EndPoint.EndPointType)
		}

		lvPayloadElementsV4, stateV4, err := OnE2EEV4Unpack(aepr, bodyAsJSON)
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "INVALID_INNER_ENVELOPE", "NOT_ERROR:V4_UNPACK_ERROR:%v", err.Error())
		}

		aepr.EncryptionParameters = stateV4

		if len(lvPayloadElementsV4) == 0 {
			return nil
		}

		lvPayloadHeaderV4 := lvPayloadElementsV4[0]
		var lvPayloadBodyV4 *lv.LVLE
		if len(lvPayloadElementsV4) > 1 {
			lvPayloadBodyV4 = lvPayloadElementsV4[1]
		}

		payLoadHeaderAsBase64V4 := lvPayloadHeaderV4.Value
		payLoadHeaderAsBytesV4, err := base64.StdEncoding.DecodeString(string(payLoadHeaderAsBase64V4))
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "DATA_CORRUPT", "DATA_CORRUPT:V4_INVALID_DECODED_PAYLOAD_HEADER_FROM_BASE64")
		}
		payloadHeaderV4 := map[string]string{}
		err = json.Unmarshal(payLoadHeaderAsBytesV4, &payloadHeaderV4)
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "DATA_CORRUPT", "DATA_CORRUPT:V4_INVALID_UNMARSHAL_PAYLOAD_HEADER_BYTES")
		}
		aepr.EffectiveRequestHeader = payloadHeaderV4

		if lvPayloadBodyV4 != nil {
			payLoadBodyAsBase64V4 := lvPayloadBodyV4.Value
			payLoadBodyAsBytesV4, err := base64.StdEncoding.DecodeString(string(payLoadBodyAsBase64V4))
			if err != nil {
				return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "DATA_CORRUPT", "DATA_CORRUPT:V4_INVALID_DECODED_PAYLOAD_BODY_FROM_BASE64")
			}
			payloadBodyAsJSONV4 := utils.JSON{}
			err = json.Unmarshal(payLoadBodyAsBytesV4, &payloadBodyAsJSONV4)
			if err != nil {
				return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "DATA_CORRUPT", "DATA_CORRUPT:V4_INVALID_UNMARSHAL_PAYLOAD_BODY_BYTES")
			}
			aepr.DecryptedRequestBody = payloadBodyAsJSONV4
			err = aepr.processEndPointRequestParameterValues(payloadBodyAsJSONV4)
			if err != nil {
				return err
			}
		}

	case EndPointTypeHTTPEndToEndEncryptionV2, EndPointTypeHTTPDownloadStreamV2:
		preKeyIndex, err := utils.GetStringFromKV(bodyAsJSON, "i")
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "INVALID_REQUEST_FORMAT", "INVALID_REQUEST_FORMAT:%v", err)
		}
		dataAsHexString, err := utils.GetStringFromKV(bodyAsJSON, "d")
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "INVALID_REQUEST_FORMAT", "INVALID_REQUEST_FORMAT:%v", err)
		}

		if OnE2EEPrekeyUnPack == nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "NOT_IMPLEMENTED", "NOT_IMPLEMENTED:OnE2EEPrekeyUnPack_IS_NIL:%v", aepr.EndPoint.EndPointType)
		}

		lvPayloadElements, sharedKey2AsBytes, edB0PrivateKeyAsBytes, preKeyData, err := OnE2EEPrekeyUnPack(aepr, preKeyIndex, dataAsHexString)
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "INVALID_PREKEY", "NOT_ERROR:UNPACK_ERROR:%v", err.Error())
		}

		// The elements come from client data; a payload short of a header and a
		// body is corrupt, not something to index past the end of.
		if len(lvPayloadElements) < 2 {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "DATA_CORRUPT", "DATA_CORRUPT:PAYLOAD_ELEMENT_COUNT:%d", len(lvPayloadElements))
		}
		lvPayloadHeader := lvPayloadElements[0]
		lvPayloadBody := lvPayloadElements[1]

		payLoadHeaderAsBase64 := lvPayloadHeader.Value
		payLoadHeaderAsBytes, err := base64.StdEncoding.DecodeString(string(payLoadHeaderAsBase64))
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "DATA_CORRUPT", "DATA_CORRUPT:INVALID_DECODED_PAYLOAD_HEADER_FROM_BASE64")
		}
		payloadHeader := map[string]string{}
		err = json.Unmarshal(payLoadHeaderAsBytes, &payloadHeader)
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "DATA_CORRUPT", "DATA_CORRUPT:INVALID_UNMARSHAL_PAYLOAD_HEADER_BYTES")
		}

		aepr.EncryptionParameters = utils.JSON{
			"PRE_KEY_INDEX":              preKeyIndex,
			"SHARED_KEY_2_AS_BYTES":      sharedKey2AsBytes,
			"ED_B0_PRIVATE_KEY_AS_BYTES": edB0PrivateKeyAsBytes,
			"PRE_KEY_DATA":               preKeyData,
		}
		aepr.EffectiveRequestHeader = payloadHeader

		payLoadBodyAsBase64 := lvPayloadBody.Value
		payLoadBodyAsBytes, err := base64.StdEncoding.DecodeString(string(payLoadBodyAsBase64))
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "DATA_CORRUPT", "DATA_CORRUPT:INVALID_DECODED_PAYLOAD_BODY_FROM_BASE64")
		}
		payloadBodyAsJSON := utils.JSON{}
		err = json.Unmarshal(payLoadBodyAsBytes, &payloadBodyAsJSON)
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "DATA_CORRUPT", "DATA_CORRUPT:INVALID_UNMARSHAL_PAYLOAD_BODY_BYTES")
		}
		aepr.DecryptedRequestBody = payloadBodyAsJSON
		err = aepr.processEndPointRequestParameterValues(payloadBodyAsJSON)
		if err != nil {
			return err
		}
	default:
		return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "", "REQUEST_CONTENT_TYPE_JSON_ENDPOINT_TYPE_X_NOT_SUPPORTED:%v", aepr.EndPoint.EndPointType)
	}
	return nil

}

// receivedBodyKeysForLog returns a sorted list of keys from the request body for debug logging.
// Only includes key names (not values) to avoid leaking sensitive data.
func (aepr *DXAPIEndPointRequest) receivedBodyKeysForLog(bodyAsJSON utils.JSON) string {
	if len(bodyAsJSON) == 0 {
		return "(empty)"
	}
	keys := make([]string, 0, len(bodyAsJSON))
	for k := range bodyAsJSON {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return strings.Join(keys, ", ")
}

func (aepr *DXAPIEndPointRequest) processEndPointRequestParameterValues(bodyAsJSON utils.JSON) (err error) {
	for _, v := range aepr.EndPoint.Parameters {
		rpv := aepr.NewAPIEndPointRequestParameter(v)
		aepr.ParameterValues[v.NameId] = rpv
		variablePath := v.NameId
		err := rpv.SetRawValue(bodyAsJSON[v.NameId], variablePath)
		if err != nil {
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, "",
				"%s (received_keys: [%s])", err.Error(), aepr.receivedBodyKeysForLog(bodyAsJSON))
		}
		if (rpv.Metadata.IsMustExist) && (rpv.RawValue == nil) && (!rpv.Metadata.IsNullable) {
			s := fmt.Sprintf("MANDATORY_PARAMETER_NOT_EXIST:%s", variablePath)
			return aepr.WriteResponseAndNewErrorf(http.StatusUnprocessableEntity, s,
				"%s (received_keys: [%s])", s, aepr.receivedBodyKeysForLog(bodyAsJSON))
		}
		if rpv.RawValue != nil {
			err = rpv.Validate()
			if err != nil {
				aepr.WriteResponseAsError(http.StatusUnprocessableEntity, err)
				return err
			}
		}
	}
	return nil
}
