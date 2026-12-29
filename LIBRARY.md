# dxlib — Library Reference

**Module:** `github.com/donnyhardyanto/dxlib`

This document lists every exported identifier in dxlib — types, constants, variables, and functions — with a brief description of purpose and how each relates to the rest of the library. Intended as a quick reference for AI agents and developers working with dxlib.

---

## Package Map

| Package | Import path | Purpose |
|---|---|---|
| `core` | `github.com/donnyhardyanto/dxlib/core` | Root context, signal handling, global flags |
| `errors` | `github.com/donnyhardyanto/dxlib/errors` | Stack-traced error wrapping (drop-in for pkg/errors) |
| `log` | `github.com/donnyhardyanto/dxlib/log` | Structured logging, file output, Telegram alerts |
| `utils` | `github.com/donnyhardyanto/dxlib/utils` | JSON type, type conversions, collections, network utils |
| `utils/xlsx` | `github.com/donnyhardyanto/dxlib/utils/xlsx` | Streaming .xlsx writer: one sheet of text (`Writer`), or several sheets with numbers, styles, merges, row heights and frozen panes (`Workbook`); a hardened reader of untrusted workbooks (sheet list, rows as text, as excelize's `GetRows`, formatted or raw) |
| `utils/crypto/aes` | `github.com/donnyhardyanto/dxlib/utils/crypto/aes` | Authenticated encryption (`EncryptAESGCM`, `DecryptAESGCM`, AES-256-GCM with a format byte) and the deprecated CBC helper kept for the data written with it |
| `utils/crypto/datablock` | `github.com/donnyhardyanto/dxlib/utils/crypto/datablock` | Signed, encrypted, hex-encoded payload envelopes between peers (`PackLVPayload`, `PackLVPayloadAESGCM`, `UnpackLVPayload`) |
| `secure_memory` | `github.com/donnyhardyanto/dxlib/secure_memory` | Secure in-memory storage for secrets (memguard-backed) |
| `configuration` | `github.com/donnyhardyanto/dxlib/configuration` | JSON/YAML config files, dot-path access, sensitive masking |
| `base` | `github.com/donnyhardyanto/dxlib/base` | Database type enum shared by databases and tables packages |
| `databases` | `github.com/donnyhardyanto/dxlib/databases` | Multi-DB connectivity (PostgreSQL, MySQL/MariaDB, Oracle, MSSQL) |
| `tables` | `github.com/donnyhardyanto/dxlib/tables` | ORM-like table abstraction over databases |
| `redis` | `github.com/donnyhardyanto/dxlib/redis` | Redis client with pool configuration and OTel support |
| `api` | `github.com/donnyhardyanto/dxlib/api` | HTTP API server, endpoint routing, E2E encryption, WebSocket |
| `websocket/client` | `github.com/donnyhardyanto/dxlib/websocket/client` | WebSocket dialer with the process's outbound TLS settings (`NewDialer`, `Dial`) |
| `websocket/gorillaws` | `github.com/donnyhardyanto/dxlib/websocket/gorillaws` | Patched copy of gorilla/websocket v1.5.3 with the GO-2026-6278 fix (mask keys from crypto/rand); package name `websocket`; to be removed once upstream tags the fix |
| `task` | `github.com/donnyhardyanto/dxlib/task` | Background task scheduler (once / always / none) |
| `app` | `github.com/donnyhardyanto/dxlib/app` | Application lifecycle — wires all subsystems, handles start/stop |
| `module` | `github.com/donnyhardyanto/dxlib/module` | Base type for extensible components |
| `object_storage` | `github.com/donnyhardyanto/dxlib/object_storage` | Object storage on any S3-compatible server (own SigV4 client, no MD5) |
| `language` | `github.com/donnyhardyanto/dxlib/language` | Multi-language translation (id/en) |
| `time` | `github.com/donnyhardyanto/dxlib/time` | Timezone-aware day boundary calculations |
| `types` | `github.com/donnyhardyanto/dxlib/types` | API parameter type constants shared across packages |
| `state_diagram` | `github.com/donnyhardyanto/dxlib/state_diagram` | Finite state machine |
| `vault` | `github.com/donnyhardyanto/dxlib/vault` | HashiCorp Vault / OpenBao client: static-token secrets at startup, and an AppRole client with token renewal, a CA file and KV v2 read by path and version, metadata, write and version delete |
| `messaging/fcm` | `github.com/donnyhardyanto/dxlib/messaging/fcm` | Firebase Cloud Messaging clients cached per application, replaced when the credential version changes, with client options (endpoint) |
| `otel` | `github.com/donnyhardyanto/dxlib/otel` | OpenTelemetry setup, metrics (histograms and counters) |
| `endpoint_rate_limiter` | `github.com/donnyhardyanto/dxlib/endpoint_rate_limiter` | Redis-backed per-endpoint rate limiting |
| `login_system` | `github.com/donnyhardyanto/dxlib/login_system` | Session and token management (Redis + DB) |
| `captcha` | `github.com/donnyhardyanto/dxlib/captcha` | CAPTCHA image generation |
| `auth/oidc` | `github.com/donnyhardyanto/dxlib/auth/oidc` | OpenID Connect relying party: authorization code with PKCE (S256) for web and native apps, discovery, JWKS with rotation, ID token checks, userinfo, refresh, a failure hook |
| `sso` | `github.com/donnyhardyanto/dxlib/sso` | Single Sign-On organization and JWT/API key generation |
| `assets` | `github.com/donnyhardyanto/dxlib/assets` | Embedded static assets (CAPTCHA font) |
| `testing` | `github.com/donnyhardyanto/dxlib/testing` | HTTP test helpers |

---

## Integration Patterns

Before per-package details: the most common assembly pattern across all dxlib apps:

```
core (RootContext, signals)
  └── log (structured logging, uses core.RootContext)
       └── errors (stack-traced errors, used by log)
            └── configuration (reads config files, uses log + secure_memory)
                 └── databases / redis (connect from configuration, use log)
                      └── tables (wraps databases, ORM-style ops)
                           └── api (HTTP endpoints, uses tables + log + redis)
                                └── task (background workers, uses log + configuration)
                                     └── app (wires everything, exposes lifecycle hooks)
```

`secure_memory.Secure(value)` stores a secret in locked RAM and returns a `*SecureValue` token. `configuration.GetString(dotPath)` transparently resolves that token — the caller never sees the raw secret. This is the canonical pattern for API keys, DB passwords, and tokens.

---

## `dxlib` (root package)

**Import:** `github.com/donnyhardyanto/dxlib`

| Identifier | Kind | Description |
|---|---|---|
| `IsDebug` | `var bool` | Global debug flag. Set true when `app.DebugKey` env var matches `app.DebugValue`. Read by other packages to enable verbose output. |

---

## `core`

**Import:** `github.com/donnyhardyanto/dxlib/core`

Initializes the application root context and loads environment files. All other packages that need a base context use `core.RootContext`. Signal handling (SIGTERM/SIGINT) cancels `RootContext`, which propagates to every goroutine watching it.

| Identifier | Kind | Description |
|---|---|---|
| `RootContext` | `var context.Context` | Application root context. Cancelled on SIGTERM/SIGINT. Pass to goroutines so they shut down cleanly. |
| `RootContextCancel` | `var context.CancelFunc` | Cancels `RootContext`. Called by `app` on shutdown. |
| `IsNewRelicEnabled` | `var bool` | True when New Relic APM is configured. |
| `NewRelicApplication` | `var *newrelic.Application` | New Relic application instance, nil if disabled. |
| `NewRelicLicense` | `var string` | New Relic license key. |
| `IsOtelEnabled` | `var bool` | True when OpenTelemetry is configured. |

**Init behavior:** On package init, loads `.env`, `key.env`, and `run.env` files from the working directory (if present), then creates `RootContext` with OS signal cancellation.

---

## `errors`

**Import:** `github.com/donnyhardyanto/dxlib/errors`

Drop-in replacement for `github.com/pkg/errors`. Errors carry a lazy stack trace — captured at creation, printed only when formatted with `%+v`. Use instead of `fmt.Errorf` everywhere in dxlib.

| Identifier | Kind | Description |
|---|---|---|
| `Frame` | `type` | Single program counter frame. `Format(s, verb)` prints file:line or function name. |
| `StackTrace` | `type []Frame` | Stack of frames from innermost to outermost. `Format(s, verb)` prints full stack. |
| `New(message string) error` | `func` | Creates error with stack trace. |
| `Errorf(format string, args ...any) error` | `func` | Formatted error with stack trace. |
| `Wrap(err error, message string) error` | `func` | Wraps existing error with context message + stack trace. |
| `Wrapf(err error, format string, args ...any) error` | `func` | Formatted wrap with stack trace. |
| `WithStack(err error) error` | `func` | Adds stack trace to error without adding a message. |
| `WithMessage(err error, message string) error` | `func` | Adds message without new stack trace. |
| `WithMessagef(err error, format string, args ...any) error` | `func` | Formatted message without stack trace. |
| `Cause(err error) error` | `func` | Returns root cause by unwrapping all layers. |
| `Is`, `As`, `Unwrap`, `Join` | `func` | Re-exported from standard `errors` package. |

---

## `log`

**Import:** `github.com/donnyhardyanto/dxlib/log`

Structured logging on top of `log/slog`. Every log call includes a prefix and optional location. Severity-based: Trace → Debug → Info → Warn → Error → Fatal → Panic. Fatal and Panic call `os.Exit(1)`. Has an `OnError` hook for side-effects (file logging, Telegram alerts).

### Types

**`DXLogLevel`** — Severity enum.
| Constant | Description |
|---|---|
| `DXLogLevelTrace` | Finest detail — hot path tracing |
| `DXLogLevelDebug` | Development-time detail |
| `DXLogLevelInfo` | Normal operation events |
| `DXLogLevelWarn` | Recoverable problems |
| `DXLogLevelError` | Non-fatal errors |
| `DXLogLevelFatal` | Config/input errors that prevent startup |
| `DXLogLevelPanic` | Programming bugs — always exits |

**`DXLogFormat`** — Output format enum: `DXLogFormatText`, `DXLogFormatJSON`, `DXLogFormatSimple`.

**`DXLog`** — Logging context. Create one per goroutine/component via `NewLog()`.
| Field | Type | Description |
|---|---|---|
| `Context` | `context.Context` | Associated context |
| `Prefix` | `string` | Prepended to every log message from this logger |
| `RequestURL` | `string` | Current HTTP request URL (for API loggers) |
| `LastErrorLogId` | `int64` | ID of last error written to DB (for correlation) |
| `LastErrorLogUid` | `string` | UID of last error written to DB |

**`DXLog` methods:**
| Method | Description |
|---|---|
| `Trace(text)` / `Tracef(text, v...)` | Trace-level log |
| `Debug(text)` / `Debugf(text, v...)` | Debug-level log |
| `Info(text)` / `Infof(text, v...)` | Info-level log |
| `Warn(text)` / `Warnf(text, v...)` | Warn-level log |
| `WarnAndCreateError(text) error` | Logs at Warn and returns a new error |
| `WarnAndCreateErrorf(text, v...) error` | Formatted version |
| `Error(text, err)` / `Errorf(err, text, v...)` | Error-level log with error attached |
| `ErrorAndCreateErrorf(text, v...) error` | Logs at Error and returns a new error |
| `Fatal(text)` / `Fatalf(text, v...)` | Logs and calls `os.Exit(1)` |
| `FatalAndCreateErrorf(text, v...) error` | Returns error then exits |
| `Panic(location, err)` | Logs with stack, calls `os.Exit(1)` |
| `PanicAndCreateErrorf(location, text, v...) error` | Returns error then panics |
| `LogText(err, severity, location, text, v...)` | Low-level dispatcher — rarely called directly |

### Package-level variables and functions

| Identifier | Kind | Description |
|---|---|---|
| `Log` | `var DXLog` | Global logger. Use directly: `log.Log.Infof(...)`. |
| `Format` | `var DXLogFormat` | Current output format. |
| `OnError` | `var func(l *DXLog, errPrev error, severity DXLogLevel, location string, text string, stack string) error` | Called after every log write. Set to add side effects (file, Telegram). Chainable. |
| `ConsoleLogLevel` | `var slog.Level` | Minimum level shown on stdout. Default: `LevelTrace` (show everything). |
| `DXLogLevelAsString` | `var map[DXLogLevel]string` | Maps level enum to string ("TRACE", "DEBUG", etc.). |
| `LevelTrace` | `const slog.Level` | Custom slog level for Trace (below slog.Debug). |
| `LevelFatal` | `const slog.Level` | Custom slog level for Fatal (above slog.Error). |
| `LevelPanic` | `const slog.Level` | Custom slog level for Panic (above Fatal). |
| `NewLog(parentLog *DXLog, ctx context.Context, prefix string) DXLog` | `func` | Creates child logger. If `parentLog` has a prefix, it is prepended: `parent.Prefix + " | " + prefix`. |
| `SanitizeForPostgreSQL(s string) string` | `func` | Replaces null bytes and control characters with hex escapes, safe for PostgreSQL TEXT fields. |
| `SetFormatJSON()` | `func` | Switches output to structured JSON (default on init). |
| `SetFormatText()` | `func` | Switches output to key=value text format. |
| `SetFormatSimple()` | `func` | Switches output to `"YYYY-MM-DD HH:MM:SS Message"` — human-readable, no field labels. |
| `SetConsoleLogLevel(level slog.Level)` | `func` | Sets minimum console log level. Calls SetFormat* to reapply with new level. |
| `SetConsoleLogLevelFromString(levelStr string)` | `func` | Parses "TRACE"/"DEBUG"/"INFO"/"WARN"/"ERROR" and calls `SetConsoleLogLevel`. Invalid/empty defaults to INFO. |
| `SetFileLogger(directory string) error` | `func` | Enables daily rotating file logging to `directory/YYYY-MM-DD.log`. Hooks into `OnError`. |
| `SetTelegramBot(token string, chatIDs []string)` | `func` | Sends WARN+ log messages to Telegram chat IDs via raw HTTP POST (no extra dependency). Chains with existing `OnError`. |

---

## `utils`

**Import:** `github.com/donnyhardyanto/dxlib/utils`

General utility functions. The most important export is `JSON = map[string]any`, used as the standard untyped data map throughout dxlib.

### Type aliases

| Identifier | Description |
|---|---|
| `JSON = map[string]any` | Standard map type used everywhere in dxlib for untyped JSON data. |

### Variables

| Identifier | Description |
|---|---|
| `OverrideShowPasswordOnLog` | `var bool` — When true, together with `dxlib.IsDebug`, disables sensitive field masking in log output (`MaskSensitiveValue`, `MaskForLog`, `MaskHeaderValue`). It reaches log output only: what an endpoint answers goes through `MaskForAnswer` and `MaskHeaderValueForAnswer`, which never consult it. Default false. |

### Functions — JSON / type conversion

| Function | Description |
|---|---|
| `ArrayToJSON[T any](arr []T) (string, error)` | Marshals any slice to JSON string. |
| `StringsToJSON(arr []string) string` | Marshals string slice to JSON string. |
| `IntsToJSON(arr []int) string` | Marshals int slice to JSON string. |
| `Int64sToJSON(arr []int64) string` | Marshals int64 slice to JSON string. |
| `Float64sToJSON(arr []float64) string` | Marshals float64 slice to JSON string. |
| `Int64sToStrings(arr []int64) []string` | Converts int64 slice to string slice. |
| `StringToJSON(s string) (JSON, error)` | Unmarshals JSON string to `map[string]any`. |
| `JSONToString(v JSON) (string, error)` | Marshals map to JSON string. |
| `ConvertToInt64(value interface{}) (int64, error)` | Converts any numeric type to int64. |
| `ConvertToInt(value interface{}) (int, error)` | Converts any numeric type to int. |
| `ConvertToFloat32(value interface{}) (float32, error)` | Converts any numeric type to float32. |
| `ConvertToFloat64(value interface{}) (float64, error)` | Converts any numeric type to float64. |
| `GetVFromKV[T any](kv map[string]any, key string) (T, error)` | Generic type-safe value retrieval from map. |
| `GetStringFromKV(kv map[string]any, key string) (string, error)` | Gets string from map, returns error if missing or wrong type. |
| `GetInt64FromKV(kv map[string]any, key string) (int64, error)` | Gets int64 from map. |
| `GetBoolFromKV(kv map[string]any, key string) (bool, error)` | Gets bool from map. |
| `GetValueFromNestedMap(m map[string]any, dotPath string) (any, error)` | Retrieves value from nested map using dot-separated path (e.g. `"db.host"`). |
| `SetValueInNestedMap(m map[string]any, dotPath string, value any)` | Sets value in nested map using dot-separated path, creating intermediate maps as needed. |

### Functions — sensitive data masking

| Function | Description |
|---|---|
| `IsSensitiveField(fieldName string) bool` | Returns true if fieldName contains keywords like "password", "token", "secret", "key", "credential". |
| `MaskSensitiveValue(fieldName string, value interface{}) interface{}` | Masks one value for a log: `"***REDACTED***"` for a credential field, the host's rule (`SetMaskRules`, `SetMaskStrict`) for a PII field, and the default-deny posture (`SetMaskDefaultDeny`, `SetLogAllowedFields`) for anything else. A `MaskRule` has a `Kind`: `MaskKindPartial` (the default, keeps `Front` and `Back` characters), `MaskKindNumber` (the same after spaces and dashes are dropped), `MaskKindEmail` (`MaskEmail2by2`), `MaskKindInitials` (`MaskInitials`), `MaskKindLocation` (`MaskLocation2Decimals`) or `MaskKindRedacted` (`***REDACTED***`). The named rules below are ready-made values for `SetMaskRules`. |
| `MaskFrontBack(s string, front, back int) string` | Keeps the first `front` and last `back` runes with a fixed `***` between, so the length is hidden. A value of `front+back+3` runes or fewer keeps only its first rune (`PNS-1` with 2 and 2 is `P***`), or nothing when `front` is 0, so where `front` and `back` are kept at least four runes are hidden between them; an empty one is `***`. The e-mail local part keeps its own threshold (`MaskEmail2by2`). |
| `Mask2by2(s string) string` | `MaskFrontBack(s, 2, 2)`: `Pegawai Swasta` → `Pe***ta`. Rule `RuleMask2by2`. |
| `MaskNumber(s string, front, back int) string` | `MaskFrontBack` after dropping spaces and dashes, so the kept characters are digits and the grouping is gone: `0812-3456-7789` with 4 and 3 → `0812***789`. |
| `MaskNumber2by4(s string) string`, and `MaskNumber5by4`, `MaskNumber4by3`, `MaskNumber6by4` | Account number (`12***1234`), national ID or family card (`32010***1234`), phone (`0812***789`) and card number (`411111***1234`). Rules `RuleMaskNumber2by4`, `RuleMaskNumber5by4`, `RuleMaskNumber4by3`, `RuleMaskNumber6by4`. |
| `MaskEmail2by2(s string) string` | Local part: first 2 + `***` + last 2, or first rune + `***` at 4 runes or fewer. Domain: a known public ending from `MaskEmailKnownEndings` (longest match, kept as written) and the rest before it, sub-domains included, as first 2 + `***` (first rune + `***` at 2 runes or fewer). No known ending: the whole domain as first 2 + `***`. No `@`: `***`. `adinda@example.co.id` → `ad***da@ex***.co.id`, `x@mail.example.co.id` → `x***@ma***.co.id`. Rule `RuleMaskEmail2by2`. |
| `MaskEmailKnownEndings` | `var []string`, the one list of public endings (`.co.id`, `.ac.id`, `.go.id`, `.id`, `.com`, `.net`, `.org` and others) in `utils/mask_email_endings.go`. A host may append to it at init. |
| `MaskInitials(s string) string` | A name as initials, `B*** S***`. Rule `RuleMaskInitials`. |
| `MaskLocation2Decimals(value any) any` | A coordinate, a number or a `"lat,lng"` string, rounded to two decimals. Rule `RuleMaskLocation2Decimals`. |
| `MaskFull(string) string`, `MaskRedacted(string) string` | `********`, and `***REDACTED***` for a secret or an image. Rules `RuleMaskFull`, `RuleMaskRedacted`. |
| `MaskSensitiveDataInJSON(data JSON) JSON` | Deep-copies a `JSON` map, replacing credential values with `"***REDACTED***"` in nested objects. Only the built-in credential keywords apply, not the host's rules. Used by `configuration.FilterSensitiveData()`. |
| `IsCredentialHeader(name string) bool` | Returns true for a header that carries a credential: the built-in list (`Authorization`, `Proxy-Authorization`, `Cookie`, `Set-Cookie`, `X-Api-Key`, `X-Auth-Token`, `X-Csrf-Token` and the like), the host's list (`SetCredentialHeaders`), or a name holding a credential keyword (`IsSensitiveField`). Case-insensitive. |
| `SetCredentialHeaders(names []string)` | Replaces the host's own list of credential headers, added to the built-in list and the keywords. Called once at init. |
| `MaskHeaderValue(name, value string) string` | Returns `"***REDACTED***"` for a credential header, the value itself otherwise. A credential header is never partially shown. For a log: the debug override (`dxlib.IsDebug` with `OverrideShowPasswordOnLog`) shows the value raw. |
| `MaskHeaderValueForAnswer(name, value string) string` | `MaskHeaderValue` for a header value that leaves the process in an answer: the debug override is not consulted, so a credential header is redacted whatever it says. |
| `WriteHeadersForLog(h http.Header, exclude map[string]bool) string` | Renders headers as `Name: value` lines in name order, one per value, with every credential value masked and line breaks inside a value flattened. Names in `exclude` are left out. `RequestDump` and the request proxy's dumps go through it; the `oam` Receive line renders its headers as a JSON object instead. Every header value a log or an echo carries goes through `MaskHeaderValue` or `MaskHeaderValueForAnswer`. |
| `MaskForLog(data JSON) JSON` | Deep-copies a `JSON` map applying `MaskSensitiveValue` at every depth, in objects and arrays. A credential key masks its container whole as `"***REDACTED***"`; a PII-rule key masks an object whole as `"********"` (a location rule instead walks it and rounds its numeric leaves) and an array element by element. A struct, a pointer and a `json.RawMessage` are walked as the JSON they are written as, and come back as a map; one that cannot be written as JSON is `"********"`. Use it for any request or response body written to a log. The debug override shows every value raw. |
| `MaskForAnswer(data JSON) JSON` | `MaskForLog` for data that leaves the process in an answer: the same walk and rules, but the debug override is not consulted, so what a caller is answered does not depend on a switch meant for an operator reading their own log. `oam.MaskedRequest` uses it. |

### Functions — collections

| Function | Description |
|---|---|
| `TsIsContain[T comparable](arr []T, v T) bool` | Returns true if slice contains value. Generic version. |
| `StringsIsContain(arr []string, v string) bool` | Returns true if string slice contains value. |
| `Diff[T comparable](first []T, second []T) (included, missing []T)` | Returns elements in `first` that are also in `second` (included), and those only in `first` (missing). |
| `RemoveDuplicates[T comparable](slice []T) []T` | Returns new slice with duplicates removed, preserving order. |
| `FindCommonValues[K comparable, V comparable](arrays1, arrays2 []map[K]any, key K) []V` | Returns values of `key` that appear in both slices of maps. |

### Functions — network

| Function | Description |
|---|---|
| `GetAllMachineIP4s() []string` | Returns all IPv4 addresses of the local machine (excluding loopback). |
| `GetAllActualBindingAddress(configuredBindingAddress string) []string` | Expands `"0.0.0.0:port"` to all machine IPs; returns as-is for specific IPs. |
| `TCPIPPortCanConnect(ip string, port string) bool` | Returns true if TCP connection to ip:port succeeds within 1 second. |
| `TCPAddressCanConnect(address string) bool` | Returns true if TCP connection to `"host:port"` address succeeds. |

### Functions — miscellaneous

| Function | Description |
|---|---|
| `NowAsString() string` | Returns current UTC time as RFC3339 string. |
| `GetBuildTime() string` | Returns VCS build time from Go build info, or empty string if unavailable. |
| `AskForConfirmation(key1 string, key2 string) error` | Reads stdin, returns error if input does not match `key1` or `key2`. Used for CLI confirmation prompts. |

---

## `utils/xlsx`

**Import:** `github.com/donnyhardyanto/dxlib/utils/xlsx`

Writes `.xlsx` workbooks, streaming rows into an `io.Writer`: `Writer` for one sheet of text cells with a header style, `Workbook` for several sheets with typed numbers, number formats, a cell style table, merged ranges, row heights and frozen panes. `Reader` reads workbooks it cannot trust: the sheet list and each sheet's rows as text, rendered the way excelize's `GetRows` renders them or as stored (`GetRowsRaw`), within limits on the zip, the XML and the sheet. No dependency outside the standard library. `utils/xlsx/DESIGN.md` has the design, the limits and the text encoding (§10 for `Workbook`, §11 for `Reader`).

| Identifier | Kind | Description |
|---|---|---|
| `Style` | `struct` | `Bold`, `Center`, `FillRGB` (six hex digits): `Writer`'s header formatting. |
| `Options` | `struct` | `SheetName` (required, Excel's rules), `ColumnWidths` (0 leaves the default), `HeaderStyle` (nil for none). |
| `NewWriter(w io.Writer, opts Options) (*Writer, error)` | `func` | Checks the options and writes the fixed parts. |
| `(*Writer) WriteHeader(cells []string) error` | method | The first row, in `HeaderStyle`; at most once, before any `WriteRow`. |
| `(*Writer) WriteRow(cells []string) error` | method | The next row; every cell is text, never a formula. |
| `(*Writer) Close() error` | method | Writes the shared strings and the zip directory; does not close `w`. |
| `WorkbookOptions` | `struct` | `Sheets []SheetOptions`: at least one; the first is the active sheet. |
| `SheetOptions` | `struct` | `Name` (Excel's rules, unique ignoring case), `ColumnWidths`, `FreezeRows` (rows kept above a frozen pane). |
| `CellStyle` | `struct` | `Font` (`Name`, `Size`, `Bold`, `Italic`, `ColorRGB`), `FillRGB` (solid), `Border` (thin `Left`/`Right`/`Top`/`Bottom`, `ColorRGB`), `Horizontal` (`left`/`center`/`right`), `Vertical` (`top`/`center`/`bottom`), `Wrap`, `NumberFormat` (a format code such as `"Rp"#,##0`). |
| `Text(s, style)`, `Number(v, style)`, `Blank(style)` | `func` | A `Cell`: text (never a number or formula), a finite number, or a styled cell with no value. The zero `Cell` is not written. |
| `Row` | `struct` | `Cells` (from column A), `Height` (points, 0 default), `Style` (the row's own style). |
| `NewWorkbook(w io.Writer, opts WorkbookOptions) (*Workbook, error)` | `func` | Checks the options; writes nothing until the first row. |
| `(*Workbook) AddStyle(s CellStyle) (int, error)` | method | Adds a style and returns its index (0 is the default); only before the first `WriteRow`, `Merge`, `NextSheet` or `Close`. |
| `(*Workbook) WriteRow(r Row) error` | method | The next row of the current sheet. |
| `(*Workbook) Merge(firstRow, firstCol, lastRow, lastCol int) error` | method | Merges a range of the current sheet, 1-based, inclusive; more than one cell, no overlap. |
| `(*Workbook) NextSheet() error` | method | Ends the current sheet and starts the next one in `Sheets`. |
| `(*Workbook) Close() error` | method | Ends the sheets (those never reached are written empty), the shared strings and the zip; does not close `w`. |
| `MaxRows`, `MaxColumns`, `MaxCellUnits`, `MaxSheetNameUnits` | `const` | Excel's limits: 1,048,576 rows, 16,384 columns (more is an error), 32,767 UTF-16 units per cell (longer values are cut), 31 units per sheet name. |
| `ReaderLimits` | `struct` | Limits for `Reader`, each defaulted when zero: `MaxFileSize` (50 MiB), `MaxEntries` (1,000), `MaxPartSize` (100 MiB), `MaxTotalSize` (200 MiB), `MaxCompressionRatio` (100), `MaxXMLDepth` (64), `MaxXMLTokens` (50,000,000), `MaxSheets` (1,000), `MaxRows` (1,048,576), `MaxColumns` (16,384), `MaxCells` (5,000,000), `MaxSheetBytes` (200 MiB), `MaxSharedStrings` (1,048,576), `MaxStringUnits` (32,767), `MaxStyles` (65,536). |
| `DefaultReaderLimits() ReaderLimits` | `func` | The defaults above. |
| `LimitError` | `struct` | The error for a limit passed: `Limit` (what was counted), `Max`, `Seen`, `Part`; found with `errors.As`. |
| `OpenReader(r io.Reader, limits *ReaderLimits) (*Reader, error)` | `func` | Reads at most `MaxFileSize` bytes and opens the workbook; `nil` limits for the defaults. |
| `OpenBytes(b []byte, limits *ReaderLimits) (*Reader, error)`, `Open(r io.ReaderAt, size int64, limits *ReaderLimits) (*Reader, error)` | `func` | The same, from memory or from a file. A Compound File (encrypted workbook, legacy `.xls`) is refused. |
| `(*Reader) GetSheetList() []string` | method | Sheet names in workbook order, hidden and chart sheets included. |
| `(*Reader) GetRows(sheet string) ([][]string, error)` | method | The rows as text, shaped and rendered as excelize's `GetRows` (number formats applied, cached formula results, never evaluated); `sheet` matched ignoring case. |
| `(*Reader) GetRowsRaw(sheet string) ([][]string, error)` | method | The rows as `GetRows` gives them, with each value as stored and no number format applied, as excelize's `GetRows` with `Options{RawCellValue: true}`: a date serial as `45717`, booleans as `1`/`0`, `t="d"` as its ISO text; the same limits. |
| `(*Reader) Close() error` | method | Marks the reader closed; holds no file. |

Errors stick: after one, every later call returns it. Characters XML cannot hold are written as `_xHHHH_`, and a literal `_xHHHH_` in a value is escaped so Excel shows it as typed.

---

## `utils/crypto/aes`

**Import:** `github.com/donnyhardyanto/dxlib/utils/crypto/aes`

Symmetric encryption with the standard library's AES. New code uses the authenticated pair: `EncryptAESGCM` writes `FormatAESGCM` (one byte), a random 96-bit nonce, the AES-256-GCM ciphertext and its 16-byte tag, and `DecryptAESGCM` returns the plaintext only when all of it authenticates under the same key and associated data. The format byte lets a reader accept the output of both helpers while callers move over (`IsAESGCMFormat`). The CBC helper (`EncryptAES`, `DecryptAES`, `Pad`, `RemovePad`) is deprecated, unchanged in signature, behaviour and output, and stays until a major version for the peers and the stored data that use it.

| Identifier | Kind | Description |
|---|---|---|
| `FormatAESGCM` | `const byte` | `1`: the first byte of every `EncryptAESGCM` output. |
| `AESGCMKeySize`, `AESGCMNonceSize`, `AESGCMTagSize`, `AESGCMOverhead` | `const` | 32, 12, 16 and 29: the key, the nonce, the tag and the bytes added to a plaintext. |
| `EncryptAESGCM(key, plaintext, additionalData []byte) ([]byte, error)` | `func` | AES-256-GCM under a 32-byte key with a fresh nonce from `crypto/rand`; `additionalData` (may be nil) is authenticated, not encrypted. One key for at most about 2^32 messages. |
| `DecryptAESGCM(key, data, additionalData []byte) ([]byte, error)` | `func` | Opens `EncryptAESGCM`'s output; any change to the data, the key or the associated data is an error (`AES_GCM_AUTHENTICATION_FAILED`, `AES_GCM_INVALID_FORMAT`, `AES_GCM_INVALID_KEY_SIZE`), and no input length panics. |
| `IsAESGCMFormat(data []byte) bool` | `func` | The format byte first and at least `AESGCMOverhead` bytes: a shape check for a reader of both formats, not a proof. |
| `EncryptAES(key, data []byte) ([]byte, error)` | `func` | Deprecated: AES-CBC under a 16, 24 or 32-byte key; a random 16-byte IV then the PKCS#7-padded ciphertext. |
| `DecryptAES(key, data []byte) ([]byte, error)` | `func` | Deprecated: the padded plaintext of `EncryptAES`'s output; `data` must be at least 16 bytes and a multiple of 16, which a reader of untrusted input checks first. |
| `Pad(data []byte, blocksize int) []byte`, `RemovePad(data []byte) ([]byte, error)` | `func` | Deprecated: PKCS#7 padding on and off (`INVALID_PADDING` when the count exceeds the block or the data). |

## `utils/crypto/datablock`

**Import:** `github.com/donnyhardyanto/dxlib/utils/crypto/datablock`

An envelope for payloads between two peers that share an encryption key and each other's Ed25519 public key: the data block (time, a 32-byte nonce, the pre-key index, the combined payloads and their SHA-512) is encrypted, the ciphertext signed, and the two combined as LVs and hex-encoded. `UnpackLVPayload` verifies the signature before decrypting, reads the block in either format of `utils/crypto/aes`, and refuses a block older than `PayloadUnpackTTL`, another pre-key index or a hash mismatch.

| Identifier | Kind | Description |
|---|---|---|
| `PayloadUnpackTTL` | `var time.Duration` | How far the time of an envelope may be from the clock of the reader when it is unpacked, before it or after it (5 minutes). |
| `DataBlock` | `struct` | `Time`, `Nonce`, `PreKey`, `Data`, `DataHash` as `lv.LV`; `NewDataBlock`, `NewDataBlockFromLV` (`INVALID_DATA_BLOCK` for an LV of fewer than five elements), `AsLV`, `SetTimeNow`, `GenerateNonce`, `SetDataValue`, `GenerateDataHash`, `CheckDataHash`. |
| `PackLVPayload(preKeyIndex string, edSelfPrivateKey, encryptKey []byte, payloads ...*lv.LV) (string, error)` | `func` | The envelope with the data block encrypted by `aes.EncryptAES`: the format every reader so far understands. |
| `PackLVPayloadAESGCM(preKeyIndex string, edSelfPrivateKey, encryptKey []byte, payloads ...*lv.LV) (string, error)` | `func` | The same envelope with the data block encrypted by `aes.EncryptAESGCM` (32-byte key, no associated data); only `UnpackLVPayload` from dxlib v1.133.0 on opens it, so use it once every reading peer has moved. |
| `UnpackLVPayload(preKeyIndex string, peerPublicKey, decryptKey []byte, dataAsHexString string) ([]*lv.LV, error)` | `func` | Verifies the signature (`INVALID_SIGNATURE`), decrypts the block in whichever format it was written (`INVALID_DATA` for a block that fits neither), then checks its time (`TIME_EXPIRED`, `TIME_IN_THE_FUTURE`), pre-key index (`INVALID_PREKEY`) and hash (`INVALID_DATA_HASH`). |

## `secure_memory`

**Import:** `github.com/donnyhardyanto/dxlib/secure_memory`

Stores sensitive data (API keys, passwords, tokens) in locked, non-swappable RAM using `memguard`. Integrates with `configuration.GetString()` via `SecureValue` — the config layer returns the raw string transparently, without the caller ever holding a pointer to the locked buffer.

### Types

**`DXSecureMemoryType`** — Storage variant enum.
| Constant | Description |
|---|---|
| `DXSecureMemoryTypeLockedBuffer` | Plaintext bytes in locked RAM (non-swappable). |
| `DXSecureMemoryTypeEnclave` | Bytes encrypted in RAM (decrypted on access). |

**`DXSecureMemory`** — Single entry. Rarely used directly; go through `Manager`.
| Field | Type | Description |
|---|---|---|
| `Owner` | `*DXSecureMemoryManager` | Parent manager |
| `Key` | `string` | Lookup key |
| `StorageType` | `DXSecureMemoryType` | Which variant |
| `LockedBuffer` | `*memguard.LockedBuffer` | Set if LockedBuffer type |
| `Enclave` | `*memguard.Enclave` | Set if Enclave type |

| Method | Description |
|---|---|
| `Get() ([]byte, error)` | Returns plaintext bytes (decrypts if Enclave). |
| `Destroy()` | Zeros and frees locked memory. |

**`DXSecureMemoryManager`** — Manages all secure entries.
| Method | Description |
|---|---|
| `Store(key string, data []byte) error` | Stores bytes as LockedBuffer. |
| `StoreEnclave(key string, data []byte) error` | Stores bytes as encrypted Enclave. |
| `StoreFromVault(v *vault.DXHashicorpVault, vaultKey string, secureMemoryKey string) error` | Fetches secret from HashiCorp Vault, stores as LockedBuffer. |
| `StoreEnclaveFromVault(v *vault.DXHashicorpVault, vaultKey string, secureMemoryKey string) error` | Fetches from Vault, stores as Enclave. |
| `Get(key string) ([]byte, error)` | Retrieves plaintext bytes. Returns an error for a missing key and for a secret that a purge of `memguard` destroyed, also when the purge comes during the read. |
| `MustGet(key string) []byte` | Like `Get`, but any error of `Get` ends the process. |
| `Use(key string, fn func(plain []byte) error) error` | Calls `fn` with the plaintext in locked, read-only memory of its own and wipes it after. Leaves no copy in normal memory, unlike `Get`. Returns the error of `fn` unchanged. See the rules below. |
| `Exists(key string) bool` | Returns true if key is stored. |
| `Delete(key string)` | Destroys and removes entry. |
| `DestroyAll()` | Destroys all entries. Called by `app.Stop()`. |
| `Count() int` | Number of stored entries. |
| `Keys() []string` | List of all stored keys. |

For an Enclave, the type that `Secure()` stores, `memguard` decrypts into normal memory first, moves the plaintext to the locked buffer and wipes the first copy before `fn` runs. That short copy is not locked, so swap or a core dump taken at that moment can hold it. A LockedBuffer entry has no such copy during `Use`.

Rules for the `fn` of `Use`:
- Write the data directly to its destination. Do not change it, keep it, or turn it into a `string`. A write to it, or a read after `Use` has returned, is a memory fault that ends the program.
- Do not pass it to `http.Header`, `fmt`, a logger or `append` to a normal slice: each makes a copy that nobody wipes.
- Put a conversion, such as base64, into a locked buffer too (`memguard.NewBuffer`) and destroy that buffer after the use.
- Each running `Use` holds locked memory until `fn` returns, and the system limits how much a process may lock (`ulimit -l`). When too little is left, `Use` returns an error (see "The limit of locked memory" below), so limit how many slow uses run at once.
- A call of `memguard.Purge`, and a panic of `memguard`, which purges first, also destroy the buffer of every other `Use` that runs at that moment: the next read in its `fn` is a memory fault that ends the program, and a recover of the panic does not prevent it. When the purge comes before `fn` starts, `Use` returns an error and does not call `fn`. After a purge, `Use` and `Get` of a secret stored before return an error (`SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED` or `SECURE_MEMORY_ENCLAVE_OPEN_ERROR`); a secret stored empty still reads as empty. Store the secrets again.
- Do not call `memguard.Purge` while another goroutine reads a secret. A purge during the decryption of an Enclave gives `SECURE_MEMORY_ENCLAVE_OPEN_ERROR`, but it can leave a decrypted copy in normal memory, and `memguard` can write to memory that the system has already given to other code.

The limit of locked memory (`ulimit -l`):
- `Get`, `Use`, `Resolve` and `StoreEnclave` first check that the process can lock the memory that `memguard` needs. When it cannot, they return `SECURE_MEMORY_NOT_ENOUGH_LOCKED_MEMORY:<key>` with the number of bytes and the cause. The stored secrets stay, and the next call works when there is memory again. `MustGet` and `Secure` end the process with this error.
- A read or a store of an Enclave needs 4 free pages for the key of `memguard`, and a read needs the pages of the data too. `Use` of a LockedBuffer needs the pages of the data, and `Get` of one needs none. A page is 4 KiB on most servers. Set the limit high enough before the program starts.
- `Store` gives no such error: when it cannot lock its memory, `memguard` panics, and every secret stored until then is lost, also when the panic is recovered.
- `Store` of a key that has a LockedBuffer keeps the old secret until the new one is ready, so it needs the memory of both for a moment. When there is too little for both, it destroys the old secret first, as it always did before. A `Get` of that key at that moment returns `SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED`, and a `MustGet` ends the process.
- `Use` of a LockedBuffer returns that error too when `Delete` or `DestroyAll` destroys the secret before `fn` starts.
- One wait stays possible. `memguard` v0.23.0 waits for ever for a lock that it holds itself when it cannot lock the memory for its key. The check prevents this, except in the two cases below. The call then never returns, and only a restart of the process ends the wait. `Get` of a LockedBuffer, `Exists`, `Delete` and `DestroyAll` (which `app.Stop()` calls) return in both cases.
  - A call of this package waits: code outside the package locked the last memory between the check and the call. Every later `Store`, `StoreEnclave` and `Use`, and `Get` of an Enclave, waits too.
  - A call of `memguard` from outside this package waits, for example `Open` of an Enclave of your own at the limit. `StoreEnclave`, and `Use` and `Get` of an Enclave, return `SECURE_MEMORY_NOT_ENOUGH_LOCKED_MEMORY` while there is too little memory, and wait too when there is enough. `Store` waits when it gets no memory. With memory, `Store` and `Use` of a LockedBuffer work until one of the Enclave calls waits: then they wait behind it.
- The calls that need `memguard` to lock memory run one after another, in all managers. `fn` of `Use` does not count: other calls go on while it runs.

**`SecureValue`** — Token that `configuration.GetString()` resolves transparently.
| Method | Description |
|---|---|
| `Resolve() (string, error)` | Returns the stored plaintext string. |
| `Use(fn func(plain []byte) error) error` | Like `Use` of the manager, for this secret. Prefer it to `Resolve`, whose string cannot be wiped. |
| `MarshalJSON() ([]byte, error)` | Always marshals as `"***REDACTED***[SECURE]"` to prevent accidental logging. |

### Variables

| Identifier | Description |
|---|---|
| `Manager` | `var DXSecureMemoryManager` — Global instance. Used by `Secure()` and `configuration`. |

### Functions

| Function | Description |
|---|---|
| `Secure(value string) *SecureValue` | Stores `value` in `Manager` as an Enclave (encrypted in RAM, decrypted on access) and returns a `*SecureValue` token. The token resolves back to the string via `Resolve()`. Use in configuration to store sensitive defaults. |

---

## `configuration`

**Import:** `github.com/donnyhardyanto/dxlib/configuration`

Loads JSON or YAML config files into `map[string]any` structures. Supports dot-path access (`GetString("db.host")`), sensitive data masking, and transparent `*SecureValue` resolution. `app` calls `configuration.Manager.Load()` during startup.

### Types

**`DXConfiguration`** — One configuration document (maps to one file or one in-memory block).
| Field | Type | Description |
|---|---|---|
| `Owner` | `*DXConfigurationManager` | Parent manager |
| `NameId` | `string` | Logical name used to retrieve this config |
| `Filename` | `string` | File path to load from |
| `FileFormat` | `string` | `"json"` or `"yaml"` |
| `MustExist` | `bool` | Fatal if file missing when true |
| `MustLoadFile` | `bool` | Whether to load from file on `Manager.Load()` |
| `Data` | `*utils.JSON` | Loaded data (merged from file + defaults) |
| `SensitiveDataKey` | `[]string` | Dot-path keys whose values are always masked in logs |

| Method | Description |
|---|---|
| `GetString(dotPath string) (string, error)` | Gets string value at dot-path. Transparently resolves `*SecureValue`. |
| `GetSecureString(dotPath string) (string, error)` | Alias for `GetString`. |
| `GetInt(dotPath string) (int, error)` | Gets int at dot-path. |
| `GetInt64(dotPath string) (int64, error)` | Gets int64 at dot-path. |
| `GetBool(dotPath string) (bool, error)` | Gets bool at dot-path. |
| `GetFloat64(dotPath string) (float64, error)` | Gets float64 at dot-path. |
| `GetStringFromSubMap(subMapKey, fieldKey string) (string, error)` | Shorthand for `GetString(subMapKey + "." + fieldKey)`. |
| `FilterSensitiveData() utils.JSON` | Returns deep copy with sensitive fields masked as `"***REDACTED***"` (a `*SecureValue` as `"***REDACTED***[SECURE]"`), in maps and lists of every type. A struct is copied as it is. |
| `ShowToLog()` | Logs the filtered (masked) config at Info level. |
| `AsString() string` | Returns full config as indented JSON string. |
| `AsNonSensitiveString() string` | Returns masked config as indented JSON string. |
| `LoadFromFile() error` | Reads and merges file into `Data`. Deep-merges: file values override defaults. |

**`DXConfigurationManager`** — Manages a named set of configurations.

| Method | Description |
|---|---|
| `NewConfiguration(nameId, filename, fileFormat string, mustExist, mustLoadFile bool, data utils.JSON, sensitiveDataKey []string) *DXConfiguration` | Creates and registers a new config. `data` provides default values; file values override on load. |
| `NewIfNotExistConfiguration(...)` | Same as `NewConfiguration` but updates existing entry's defaults if nameId already registered, and adds `sensitiveDataKey` to its `SensitiveDataKey`. |
| `GetConfigurationData(nameId string) (*utils.JSON, error)` | Returns raw data pointer for a registered config. |
| `Load() error` | Loads all configs with `MustLoadFile=true`. Called by `app` at startup. |
| `ShowToLog() error` | Calls `ShowToLog()` on every registered config. |
| `AsString() string` | Concatenates `AsString()` for all configs. |
| `AsNonSensitiveString() string` | Concatenates masked strings for all configs. |

### Variables

| Identifier | Description |
|---|---|
| `Manager` | `var DXConfigurationManager` — Global instance. All configs registered here. |

---

## `base`

**Import:** `github.com/donnyhardyanto/dxlib/base`

Database type enum shared by `databases` and `tables`, and the built-in security fields shared by `api` and
`tables`.

### Built-in security fields

The columns the library writes itself on a table write: the soft-delete flag, the two timestamps and who
created and last changed the row. No request may set them. `api` refuses an endpoint that declares one as a
parameter when it is registered (see `api`), and every `tables` write that has a request drops whatever value
the data carries for them and writes its own (see `tables`). Only internal code, a write with no request
(jobs, migrations, seeding), may set the identity fields. The row id and uid are not on the list: the
database assigns them, and edit, read and delete endpoints declare them to name a row.

| Identifier | Description |
|---|---|
| `FieldNameIsDeleted` | `"is_deleted"` |
| `FieldNameCreatedAt` | `"created_at"` |
| `FieldNameLastModifiedAt` | `"last_modified_at"` |
| `FieldNameCreatedByUserId` | `"created_by_user_id"` |
| `FieldNameCreatedByUserNameId` | `"created_by_user_nameid"` |
| `FieldNameLastModifiedByUserId` | `"last_modified_by_user_id"` |
| `FieldNameLastModifiedByUserNameId` | `"last_modified_by_user_nameid"` |
| `BuiltInSecurityFields []string` | The seven names above: the one list the registration check and the table writes read. Read-only. |
| `IsBuiltInSecurityField(name string) bool` | Whether `name` is on the list, compared without case (MariaDB, SQL Server and Oracle fold an unquoted column name). |

The identity a table write records, told apart by what the library knows of the caller:

| Constant | Value | Written for |
|---|---|---|
| `SystemUserId`, `SystemUserNameId` | `"0"`, `"SYSTEM"` | Internal code (no request) that set no identity of its own. A request never writes them. |
| `AnonymousUserId`, `AnonymousUserNameId` | `"-1"`, `"ANONYMOUS"` | A request with no signed-in user (an endpoint open to anyone). |
| `ServiceUserNameIdPrefix` | `"SERVICE:"` | A request with no signed-in user whose caller presented a client certificate the TLS layer verified: `SERVICE:<the certificate's identity>` (`api` `DXAPIEndPointRequest.PeerIdentity`, cut to 255 bytes), with id `AnonymousUserId`. |

The ids are written as text. The library's own DDL makes identity columns text (`varchar(255)` and the
like), and a signed numeric column takes `-1` too; an unsigned integer column cannot hold it.

### Types

**`DXDatabaseType`** — Enum.
| Constant | Description |
|---|---|
| `UnknownDatabaseType` | Unrecognized / not configured |
| `DXDatabaseTypePostgreSQL` | PostgreSQL (pgx driver) |
| `DXDatabaseTypeMariaDB` | MySQL / MariaDB (go-sql-driver) |
| `DXDatabaseTypeOracle` | Oracle (go-ora) |
| `DXDatabaseTypeSQLServer` | Microsoft SQL Server (go-mssqldb) |
| `DXDatabaseTypePostgresSQLV2` | PostgreSQL with alternate driver config |

| Method | Description |
|---|---|
| `String() string` | Returns human-readable name. |
| `IsValid() bool` | Returns true if not `UnknownDatabaseType`. |
| `Driver() string` | Returns the Go SQL driver name string. |

### Functions

| Function | Description |
|---|---|
| `StringToDXDatabaseType(v string) DXDatabaseType` | Parses `"postgresql"`, `"mariadb"`, etc. to enum. |
| `NormalizeDriverName(driverName string) string` | Maps `"mysql"` → `"mariadb"` for consistency. |

---

## `databases`

**Import:** `github.com/donnyhardyanto/dxlib/databases`

Multi-database connectivity via `jmoiron/sqlx`. Supports PostgreSQL (pgx), MySQL/MariaDB, Oracle, and MSSQL. Does **not** support SQLite. Provides connection pooling, transaction management, and query helpers.

### Types

**`DXDatabase`** — One database connection.
| Field | Type | Description |
|---|---|---|
| `NameId` | `string` | Logical name |
| `DatabaseType` | `base.DXDatabaseType` | Which DB engine |
| `Address` | `string` | `host:port` |
| `UserName`, `UserPassword`, `DatabaseName` | `string` | Connection credentials |
| `IsConnectAtStart` | `bool` | Connect during `Manager.ConnectAllAtStart()` |
| `MustConnected` | `bool` | Fatal if connection fails |
| `Connected` | `bool` | Current connection state |
| `Connection` | `*sqlx.DB` | Active connection (nil if not connected) |
| `PgxPool` | `*pgxpool.Pool` | PostgreSQL connection pool (PostgreSQL only) |
| `CredentialProvider` | `DXDatabaseCredentialProvider` | `func(ctx) (userName, password string, err error)`. When set, every new connection takes its user and password from it (pgx `BeforeConnect`), in place of `UserName` and `UserPassword`, which the configuration may then leave out. PostgreSQL only: `Connect` refuses it for the other engines. Its error text must not hold the password |

| Method | Description |
|---|---|
| `EnsureConnection() error` | Reconnects if disconnected. Called before every query. |
| `RotateCredentials() error` | After `CredentialProvider` starts returning a new credential (a database lease replaced): closes the idle connections at once and every connection in use when its query or transaction releases it (pgx pool `Reset`), so no request in flight fails; new connections ask the provider. A lease renewed with the same user needs no call. Before `Connect`, nothing to do. Refused without a provider |
| `TransactionBegin(ctx context.Context, isolationLevel DXDatabaseTxIsolationLevel) (*DXDatabaseTx, error)` | Starts a transaction. |

**`DXDatabaseTx`** — Active transaction.
| Field | Description |
|---|---|
| `*sqlx.Tx` | Embedded sqlx transaction |
| `Database *DXDatabase` | Parent connection |
| `Log *log.DXLog` | Logger for this transaction |
| `Ctx context.Context` | Transaction context |

**`DXDatabaseManager`** — Manages multiple databases.
| Method | Description |
|---|---|
| `NewDatabase(nameId string, ...) *DXDatabase` | Creates and registers a database. |
| `LoadFromConfiguration(configurationNameId string) error` | Reads DB config from `configuration.Manager`. |
| `ConnectAllAtStart() error` | Connects all databases with `IsConnectAtStart=true`. |
| `ConnectAll() error` | Connects all registered databases. |
| `DisconnectAll() error` | Disconnects all databases. |

**`DXOrderByDirection`** — `"ASC"` or `"DESC"`.
Constants: `DXOrderByDirectionAsc`, `DXOrderByDirectionDesc`.

**`DXOrderByNullPlacement`** — `"FIRST"` or `"LAST"`.
Constants: `DXOrderByNullPlacementFirst`, `DXOrderByNullPlacementLast`.

**`DXDatabaseTxIsolationLevel`** — Transaction isolation.
Constants: `LevelDefault`, `LevelReadUncommitted`, `LevelReadCommitted`, `LevelWriteCommitted`, `LevelRepeatableRead`, `LevelSnapshot`, `LevelSerializable`, `LevelLinearizable`.

### Variables

| Identifier | Description |
|---|---|
| `Manager` | `var DXDatabaseManager` — Global instance. |

### `databases/db` and `databases/db/query/utils`: bound IN clauses and expressions with arguments

| Identifier | Description |
|---|---|
| `utils.SQLBuildWhereInClauseStringsFor(dbType, fieldName string, values []string, argPrefix string) (string, utils.JSON, error)` | `fieldName IN (:p_0, :p_1, ...)` with every value bound as `<argPrefix>_<n>`, returned with its arguments. `argPrefix` must be an identifier; `fieldName` is a column or `alias.column`, quoted for the engine, anything else refused. One value: `fieldName = :p_0`. No values: `1=0` and no arguments, never an empty string. Oracle, more than 1000 values: `(f IN (...) OR f IN (...))` (ORA-01795). More values than `SQLInClauseParameterLimit`: an error naming the count and the limit |
| `utils.SQLBuildWhereInClauseInt64For(...)` | The same for `[]int64` |
| `utils.SQLInClauseParameterLimit(dbType) (int, error)` | Parameters one statement takes: PostgreSQL, MariaDB/MySQL and Oracle 65535, SQL Server 2098 (2100 per request, less the `@stmt` and `@params` of the `sp_executesql` call the driver sends). The statement's other arguments count too |
| `utils.SQLBuildWhereInClauseStrings`, `utils.SQLBuildWhereInClauseInt64` | Removed after v1.137.0 (BUG-024): they wrote values inline and returned `""` for an empty list. Use the `For` versions above |
| `db.SQLExpression{Expression, Arguments}` | A raw SQL fragment in place of a value. `Arguments` (optional) are the values of its `:name` placeholders: every where map, set map and builder adds them to the statement's arguments, and a name already bound with another value is an error naming it. Only `:name` for a key of `Arguments` is a placeholder; other colons stay text. Without `Arguments`, written as before. Holds a map, so not comparable with `==`. The encrypted update (`tables`) binds by position and refuses an expression with `Arguments` |
| `db.MergeSQLExpressionArguments(driverName, dst, kv utils.JSON) error` | Adds the `Arguments` of every `SQLExpression` value in `kv` to `dst`, converted for the driver |
| `(db.SQLExpression).MergeArgumentsInto(dst utils.JSON) error` | Adds its `Arguments` to `dst` unconverted, for a builder's `Args` |

A bound IN through a where map:

```go
clause, args, err := utils.SQLBuildWhereInClauseStringsFor(dbType, "code", codes, "code_in")
where := utils.JSON{"code": db.SQLExpression{Expression: clause, Arguments: args}}
```

### `databases/db`: tracing

With OpenTelemetry on, each call has a span of the tracer `dxlib.db`. The span has no value of a row. Of the SQL text it has the names, the keywords, `true`, `false`, `null` and the placeholders:

- The status of a failed call is `database <operation>: <reason>`. The reason is the error code of the server, a network or context error, a fixed text of Go or of a driver, or the Go type of any other error. The returned error has the text of the server, which can quote a value, and the SQL text, so do not put it into a span.
- `db.statement` is the SQL text with `?` in place of each text and number, and no comments. Names, `true`, `false`, `null` and placeholders stay. It ends with `[the rest is left out]` where the SQL text cannot be read without doubt, for example at a backslash before a quote, at a `$$` text, at a comment inside a comment or at a word with a character such as `£` or a no-break space.
- A word without quotes stays as a name, but some statements take a word as a value:
  - After the first name that follows `SET`, one `?` stands for all up to the next `;`: `SET app.x = word` gives `SET app.x ?`, and `SET LOCAL app.x = word` gives `SET LOCAL ?`. Each `SET` is read so, except the `SET` of `UPDATE` and, on MariaDB, of `INSERT`. Write a `;` after a `SET` to keep the next statement in the span.
  - The statement ends after `IDENTIFIED BY`, where a password follows.
  - On SQL Server the statement ends after the name of a procedure that is called, with `EXEC` or as the first word of the text (`p word`), and after the name of a procedure or function that is created. A text is read as such a call when its first word is not `ALTER`, `BEGIN`, `CREATE`, `DECLARE`, `DELETE`, `DROP`, `EXEC`, `EXECUTE`, `IF`, `INSERT`, `MERGE`, `SELECT`, `SET`, `TRUNCATE`, `UPDATE` or `WITH`.
- `"x"` is a name on PostgreSQL and Oracle and stays. It is `?` on MariaDB, and on SQL Server, where `QUOTED_IDENTIFIER` decides if it is a name or a text. Write a name as `[x]` there to keep it in the span.
- `db.sql.table` is read from that masked text.
- `db.system` and `peer.service` name the engine of the driver: `postgresql`, `mariadb`, `mssql`, `oracle`, or `other_sql` when it is not known. The metrics have the same `db.system`. The driver `mysql` is `mariadb`, also for a MySQL server.

| Identifier | Description |
|---|---|
| `db.DbOtelStartForDriver(ctx, driverName, spanName, query string, callerSkip int) (context.Context, func(err error, rowsAffected int64))` | Starts such a span for a query of your own. `driverName` is what sqlx gives in `DriverName()`: it decides, for example, if `"x"` is a name (PostgreSQL) or can be a text (MariaDB). Call the returned function with the error and the row count (below 0: not known) |
| `db.DbOtelStart(ctx, spanName, query string, callerSkip int)` | The same without the engine: `db.system` is `other_sql`, and the statement in the span ends at the first character that the engines read differently, also at the `$1` of PostgreSQL, after `EXEC`, `EXECUTE`, `PROC`, `PROCEDURE` or `FUNCTION`, and after a first word that is not in the list above |

### `databases/models`: the catalogue of a declared model

`ModelDB.CatalogueAsJSON(path, commit string) ([]byte, error)` writes the model as the catalogue document of the PostgreSQL database its DDL makes: the JSON that SpecArch's catalogue query (`tools/catalogue/catalogue.sql`) prints from `pg_catalog` after the DDL is applied, in `jsonb_pretty`'s layout, so a declared model and a live database can be compared with `diff`. `"catalogue"` is `"postgresql"` (`models.CatalogueFormat`); `path` and `commit` are written as given.

- Types are `format_type`'s (`VARCHAR(255)` → `character varying(255)`, `SERIAL` → `integer` with a `nextval(...)` default); keys, their backing indexes and sequences get PostgreSQL's own names (`<table>_pkey`, `<table>_<col>_key`, `<table>_<col>_fkey`), cut to 63 bytes as PostgreSQL cuts them; explicit indexes are written as `pg_get_indexdef` prints them.
- A literal default gets PostgreSQL's cast (`'active'::character varying`). Any other default, a generated column's expression and a partial index's condition are written as declared, where PostgreSQL may add casts and parentheses.
- Every foreign key is `on delete no action`, comments are null and `enums` is empty, because the model declares none of them.
- Tables are listed by schema and name, columns by `Order` and then name, constraints and indexes by name; the same model gives the same bytes. Two primary-key fields in one table, or one table declared twice, are refused, as PostgreSQL would refuse the DDL.

`databases/models/testdata/catalogue.json` was printed by the catalogue query against PostgreSQL 18.6 after the test model's DDL was applied. The test requires the model to write the same bytes; `TestCatalogueFixtureDDL` writes that DDL, so the file can be printed again.

### `databases/models`: encrypted columns and their key sources

A field of type `DataTypeEncryptedBlob` names where its key (`EncryptionKeySource`, `EncryptionKeyValue`) and its hash salt (`HashSaltKeySource`, `HashSaltKeyValue`) come from. `ModelDBTable.Insert` and `Update` encrypt and hash in the statement:

| Source | PostgreSQL | MariaDB | SQL Server | Oracle |
|---|---|---|---|---|
| `ModelDBKeySourceDbSessionCurrentSetting` | `current_setting('<name>')` | `@<name>`, dots as underscores (`db.MariaDBSessionVariable`) | `CAST(SESSION_CONTEXT(N'<name>') AS NVARCHAR(MAX))` (BUG-149) | `SYS_CONTEXT('<NAMESPACE>_CTX', '<attribute>', 4000)` |
| `ModelDBKeySourceConfig` | `current_setting('<name>')` | as the session source | the value, bound | the value, bound |
| `ModelDBKeySourceEnv` | `current_setting('<name>')` | the value, bound | the value, bound | the value, bound |
| `ModelDBKeySourceSecureMemory` | the value, bound | the value, bound | the value, bound | the value, bound |
| `ModelDBKeySourceRaw` | the value, bound (BUG-145) | same | same | same |

A bound key is a positional argument in the order the statement reads it, except on SQL Server and PostgreSQL, where it comes after every value and after the WHERE arguments of `Update`, so a caller numbers its WHERE placeholders after the SET values (`$3` or `@p3` after two). On SQL Server it is a named `@dxlib_key_N`, cast to `NVARCHAR(MAX)`, the type the model's views decrypt with; those views read the value back with `CONVERT(NVARCHAR(MAX), ...)`, since the driver sends it as an NVARCHAR. A source that resolves to nothing refuses the statement with `MODEL_ENCRYPTION_KEY_NOT_RESOLVED`, naming the table, the field and the setting, never the value (BUG-133). On SQL Server, `Insert` and `Update` read each session setting of key source `DbSessionCurrentSetting` on the executor they run on before the statement, and refuse it with `MODEL_ENCRYPTION_KEY_NOT_SET`, naming the table, the field, the source (`db-session`) and the setting, when the session holds no value: `ENCRYPTBYPASSPHRASE` would store NULL and `CONCAT` would drop the salt (BUG-149).

On Oracle the cipher runs in the PL/SQL package `DXLIB_CRYPTO` (BUG-144): AES-256-CBC with PKCS#5 padding, a random IV for each value and an HMAC-SHA256 tag over the marker, the IV and the ciphertext; the AES and HMAC keys are HMAC-SHA256 of the passphrase with two fixed labels. The BLOB column holds `FF 44 58 45 31 | IV (16) | ciphertext | tag (32)`. A wrong key raises `ORA-20144`, a value not in the format `ORA-20145`, no key `ORA-20146`. The model's views and `WithSessionConfig` use an application context per namespace (`app` gives `APP_CTX`), created `USING DXLIB_CRYPTO` and local to each session; only that package may set it. With a hash column the salt and the value together are at most 2000 bytes, the size of a SQL RAW for the hash's `UTL_RAW.CAST_TO_RAW`.

| Identifier | Description |
|---|---|
| `SQLExecutor` | What `ModelDBTable.Insert`, `Update`, `Delete`, `SelectOne` and `SelectMany` run on: `ExecContext`, `QueryContext` and `QueryRowContext`, satisfied by `*sql.DB`, `*sql.Conn` and `*sql.Tx` |
| `WithSessionConfig(ctx context.Context, db *sql.DB, dbType base.DXDatabaseType, settings map[string]string, fn func(conn *sql.Conn) error) error` | Takes one connection from the pool, sets each setting (key to value) on it, runs `fn` with it, and sets them back to NULL before the connection returns to the pool; a connection it cannot clear is closed instead. A statement that reads a setting (a model view, key source `DbSessionCurrentSetting`) runs on `conn`: a setting made on the pool may be on another connection, and on SQL Server is reset when the pool hands the connection out again (BUG-146). An invalid key or unknown engine is refused before a connection is taken |
| `SetSessionConfig(ctx context.Context, conn *sql.Conn, dbType base.DXDatabaseType, key, value string) error` | Sets one setting on a connection the caller holds, as `BuildSetSessionConfigSQL` writes it |
| `GetSessionConfig(ctx context.Context, conn *sql.Conn, dbType base.DXDatabaseType, key string) (string, error)` | Reads one setting on the connection it was set on; a value not set reads as `""` |
| `ResolveKeySourceValue(source ModelDBKeySource, name string) (string, error)` | The value a source names: Raw the name itself, Env the environment variable (unset or empty is an error), Config `configName.keyPath` of a loaded configuration (a string), SecureMemory the entry. `DbSessionCurrentSetting` has no value here and is an error. `DXDatabaseTx.TxSetSessionKey` and the model's insert and update use it, so both resolve a key the same way |
| `OracleCryptoSetupStatements(namespaces ...string) ([]string, error)` | The statements that create `DXLIB_CRYPTO` and one context per namespace (`"app"` when none is given), each sent on its own. Run them as the package's owner, a user with `CREATE PROCEDURE`, `CREATE ANY CONTEXT` and a direct grant of `EXECUTE ON SYS.DBMS_CRYPTO`; the grants that follow are in the function's comment |
| `OracleCryptoSetupDDL(namespaces ...string) (string, error)` | The same statements as one SQL*Plus script |
| `InstallOracleCrypto(ctx context.Context, db SQLExecutor, namespaces ...string) error` | Runs the statements and returns the package's compile errors from `USER_ERRORS`, each with its line |
| `(*ModelDBTable).EncryptOraclePlainRows(ctx context.Context, db TxBeginner) (int64, error)` | The one-time step for an Oracle table written before BUG-144 was fixed: in one transaction it encrypts every value not in the format and returns the count. Safe to repeat: a value that has the format and verifies with the configured key is left alone. A value with the format that does not verify stops it with `MODEL_ORACLE_ENCRYPTED_ROWS_DO_NOT_VERIFY` before anything changes. Hash columns are not touched |
| `TxBeginner` | What `EncryptOraclePlainRows` begins its transaction on: `*sql.DB`, or the `*sql.Conn` that holds a session key |
| `EncryptOraclePlainColumns(ctx context.Context, tx OracleStepExecutor, tableName string, columns []OracleSessionKeyColumn) (int64, error)` | The same step for an Oracle table the model does not describe (one `databases` or `tables` wrote before BUG-151 was fixed), with each column's key read from the session (`SYS_CONTEXT`). It runs on the caller's transaction and does not commit; `databases.DXDatabaseTx.TxEncryptOraclePlainRows` sets the keys from secure memory and calls it |
| `OracleSessionKeyColumn{Column, SessionKey string}` | A column of `EncryptOraclePlainColumns` and the session config key that holds its key |
| `OracleStepExecutor` | What `EncryptOraclePlainColumns` runs on: `ExecContext` and `QueryRowContext`, satisfied by `*sql.Tx` and `*sqlx.Tx` |

### `databases/export`: rows to CSV or a workbook

`ExportToStream(rowsInfo, rows, opts) ([]byte, contentType string, error)` and `ExportQueryResults(rowsInfo, rows, opts) error` (to `opts.FilePath`) write a page of rows as `CSV`, `XLS` or `XLSX`; `XLS` and `XLSX` give the same OOXML workbook, written by `utils/xlsx`. The header row is the column names translated with `opts.Language`, bold, centred and filled `#E0EBF5`; every column is 15 wide; every cell is text from `formatValue` (dates in `opts.DateFormat` and `opts.Timezone`). `opts.SheetName` names the sheet (`Sheet1` when empty) and must follow Excel's sheet-name rules. CSV cells that a spreadsheet would read as a formula are prefixed with `'`; workbook cells need no such guard because they are never formulas.

---

## `tables`

**Import:** `github.com/donnyhardyanto/dxlib/tables`

ORM-like table abstraction over `databases`. Provides CRUD operations, auto-generated queries, encrypted fields, and export (XLS/XLSX/CSV). Used by `api` endpoints for standard REST operations.

### Types

**`DXTableManager`** — Manages all registered tables.
| Field | Type | Description |
|---|---|---|
| `Tables` | `map[string]*DXTable` | Standard tables |
| `RawTables` | `map[string]*DXRawTable` | Raw SQL tables (less abstraction) |
| `AuditOnlyTables` | `map[string]*DXTableAuditOnly` | Audit-only tables (insert + select, no update/delete) |
| `StandardOperationResponsePossibility` | `map[string]*api.DXAPIEndPointResponsePossibilities` | Canned API response templates |

| Method | Description |
|---|---|
| `ConnectAll() error` | Links all registered tables to their `DXDatabase` connections. Called by `app.start()`. |

**`DXRawTable.AnswerDeclaredListColumns`** (`bool`, default `false`) makes `DoRequestSearchPagingList` answer the columns the operation declares for its rows (`api` `DXAPIEndPoint.DeclaredListColumns`) instead of `OrderByFieldNames`. Each declared name must be a plain column name (otherwise 500 `LIST_COLUMNS_OF_THE_OPERATION`), and an encrypted column the view does not decrypt is selected through its decryption expression, as `OrderByFieldNames` is. An operation that declares none, or a caller that set `OutFields` or `ListColumns` itself, keeps what it had. `query_builder.TableSelectQueryBuilder.ListColumns []string` sets the list by hand: answered when `OutFields` is empty, decrypted the same way.

### Built-in security fields on table writes

`DXTable` and `DXTableAuditOnly` write the built-in security fields (`base.BuiltInSecurityFields`) on every
insert and update through `SetInsertAuditFields(aepr, data)` and `SetUpdateAuditFields(aepr, data)`;
`DXTable` also writes `is_deleted = false` on insert, and `DoSoftDelete` writes `is_deleted = true`.

- **With a request** (`aepr != nil`): every value `data` carries for a built-in security field, in any case
  and whatever its source (a parameter, a request body copied into the row, a handler), is dropped before
  the statement and logged as a warning `BUILT_IN_SECURITY_FIELD_DROPPED:TABLE=<table>:FIELD=<field>:ENDPOINT=<method> <uri>`,
  never with the value. Two kinds of value are dropped without a warning, because they are the library's
  own and not a request's: a value equal to what the library writes for that field (the identity it
  records, `is_deleted = false` on an insert), as when a handler ran the setter itself before a library
  write that runs it again; and any `time.Time` in `created_at` or `last_modified_at` (the timestamp the
  setter wrote earlier, replaced by a new one). A timestamp sent as text, or any other value, warns. The library then writes the timestamps and the identity: the signed-in
  user (`CurrentUser.Id` / `LoginId`); with no user, `-1` and `SERVICE:<certificate identity>` for a caller
  with a verified client certificate, else `-1` / `ANONYMOUS`. A request never writes `0` / `SYSTEM`. An
  update from a request never changes `is_deleted` or the creation fields.
- **With no request** (`aepr == nil`, internal code): the timestamps (and `is_deleted` on a `DXTable`
  insert) are the library's; an identity the caller set is kept, and a missing one is `0` / `SYSTEM`.
- **`DXRawTable`** writes no audit fields, but its request paths (`DoInsert`, `DoCreate`,
  `DoCreateWithValidation`, `DoUpdate`, `DoUpdateWithValidation` and the `Request*` methods over them) drop
  and log a built-in security field the same way.

Request variants of the internal writes, so a handler's write records the request's identity:

| Method | Description |
|---|---|
| `DXTable.UpsertWithAudit(aepr, data, where) (sql.Result, int64, bool, error)` | `Upsert` with the request's audit fields; `Upsert` itself is internal code's (no request). |
| `DXTable.TxUpsertWithAudit(aepr, dtx, data, where) (sql.Result, int64, bool, error)` | `TxUpsert` with the request's audit fields, in the handler's transaction. |
| `DXTableAuditOnly.UpsertWithAudit(aepr, data, where) (sql.Result, int64, error)` | As above for an audit-only table. |
| `DXTableAuditOnly.TxUpsertWithAudit(aepr, dtx, data, where) (sql.Result, int64, error)` | As above, in the handler's transaction. |
| `DXTableAuditOnly.DoCreateWithValidation(aepr, data) (int64, error)`, `RequestCreateWithValidation(aepr) error` | Create with the unique-field check and the audit fields (before, these reached `DXRawTable`'s and wrote no audit fields). |
| `DXTableAuditOnly.DoUpdateWithValidation(aepr, id, data) error`, `RequestEditWithValidation(aepr) error`, `RequestEditByUidWithValidation(aepr) error` | Update with the unique-field check and the audit fields. |

`InsertAutoWithAudit` and `TxInsertAutoWithAudit` take the request for the encrypted insert, and
`DXTable.DoUpdate` (through `UpdateByIdAuto`) for the encrypted update. `DoInsert`, the `DoCreate` functions
and `DoUpdateWithValidation` encrypt a value of `EncryptionColumnDefs` too, and the check of
`ValidationUniqueFieldNameGroups` finds such a value by its `HashFieldName`, which it needs; the plain `Insert` and `Update`
and the upsert functions do not. The other encrypted, auto and
upsert helpers take no request: they are internal code's, and a handler that passes request data to one
must drop the built-in security fields itself or use a request variant.

What the request functions of the three table types answer when the fault is the client's:

| Status | Reason | When |
|---|---|---|
| 404 | `NOT FOUND`, with `RECORD_NOT_FOUND:<id or uid>` in `cause` | A read, an edit or a delete of a row that is not there |
| 409 | `UNIQUE_FIELD_VIOLATION`, with `fields` | A `WithValidation` function finds the value of a unique group in another row |
| 409 | `ERROR_DB_DUPLICATE_KEY` | The database refuses a duplicate key (`ErrInsertRefused`) |
| 422 | `ERROR_DB_CONSTRAINT_VIOLATION` | The database refuses a foreign-key, check or not-null violation (`ErrInsertRefused`) |
| 422 | `LIST_REQUEST_NOT_ACCEPTED`, with the parameter and the cause | A list or download refuses `filter_key_values`, `search_columns` or `order_by` (`api.DXAPIError`) |

### Constants

| Constant | Description |
|---|---|
| `DXTableExportFormatXLS` | Export format: Excel; writes the same OOXML workbook as XLSX (through `databases/export` and `utils/xlsx`) |
| `DXTableExportFormatXLSX` | Export format: Excel (OOXML), written by `utils/xlsx` |
| `DXTableExportFormatCSV` | Export format: CSV |
| `ListRequestRefusedCode` | `LIST_REQUEST_NOT_ACCEPTED`, the reason of a refused filter, search column or sort order |

### Standard API response variables

Pre-built response possibility sets for common CRUD endpoints:
| Variable | Description |
|---|---|
| `DXAPIEndPointResponsePossibilityCreate` | Standard create response: 200 with the new id, 400 invalid request, 401 invalid credential, 409 conflict (duplicate key or unique-field-group violation), 422 unprocessable entity (a foreign-key, check or not-null violation, or a parameter the endpoint cannot accept), 500 internal error |
| `DXAPIEndPointResponsePossibilityCreateByUid` | Create by UID response: 200 with the new uid, otherwise the same status set as Create |
| `DXAPIEndPointResponsePossibilityRead` | Standard read response: 200, 400, 401, 422, 500 (no 409: a read has no conflict) |
| `DXAPIEndPointResponsePossibilityUpdate` | Standard update response: 200, 400, 401, 409 conflict (duplicate key, or unique-field-group violation on the WithValidation paths), 422 (also a foreign-key, check or not-null violation), 500 |
| `DXAPIEndPointResponsePossibilityDelete` | Standard delete response: 200, 400, 401, 422 (also a row that another row still uses, on a hard delete), 500 |
| `DXAPIEndPointResponsePossibilityList` | Standard list response: 200 with rows, total_rows and total_page, 400, 401, 422, 500 |

### Variables

| Identifier | Description |
|---|---|
| `Manager` | `var DXTableManager` — Global instance. |

---

## `redis`

**Import:** `github.com/donnyhardyanto/dxlib/redis`

Redis client wrapper using `go-redis/v8`. Supports a single node (ring), Sentinel failover, TLS, OTel instrumentation, and JSON-native get/set. Managed by `DXRedisManager`.

### Types

**`DXRedis`** — One Redis connection.
| Field | Type | Description |
|---|---|---|
| `NameId` | `string` | Logical name |
| `Address` | `string` | `host:port` |
| `UserName`, `Password` | `string` | Auth credentials |
| `HasUserName`, `HasPassword` | `bool` | Whether credentials are set |
| `DatabaseIndex` | `int` | Redis database number |
| `IsConnectAtStart` | `bool` | Auto-connect on startup |
| `MustConnected` | `bool` | Fatal if connection fails |
| `Connected` | `bool` | Current state |
| `Connection` | `redis.UniversalClient` | Active client: `*redis.Ring` (single node) or `*redis.Client` (Sentinel) |
| `TLSConfig` | `*tls.Config` | TLS for the connection; `nil` = plain TCP. Set it directly on a struct built by hand (`IsConfigured=true`), or let the `tls` block fill it. Applied to the ring and, under Sentinel, to the sentinels and the data nodes; a `MinVersion` below TLS 1.2 is raised to TLS 1.2 |
| `TLS` | `*utilsTLS.DXClientTLS` | The parsed `tls` block behind `TLSConfig`; `nil` when `TLSConfig` was set directly |
| `CredentialProvider` | `DXRedisCredentialProvider` | `func(ctx) (userName, password string, err error)`. When set, every new connection sends `AUTH` with what it returns (password alone for an empty user name), then `SELECT DatabaseIndex`, in place of `UserName` and `Password`. Single node only: `Connect` refuses it with Sentinel. go-redis v8 cannot close its pool on demand, so connections of an earlier credential go when `MaxConnAgeMinutes` passes (set it under the time between a new credential and the old one's revocation), or when the server drops them as the old user is removed, after which go-redis retries the command on a new connection (`MaxRetries`, default 3). Its error text must not hold the password |

| Method | Description |
|---|---|
| `Connect() error` | Opens connection. |
| `Disconnect() error` | Closes connection. |
| `Ping(ctx context.Context) error` | Tests connectivity. |
| `Set(ctx context.Context, key string, value utils.JSON, expirationDuration time.Duration) error` | Stores JSON value with TTL. |
| `Get(ctx context.Context, key string) (utils.JSON, error)` | Retrieves JSON value. Returns error if missing. |
| `GetEx(ctx context.Context, key string, duration time.Duration) (utils.JSON, error)` | Gets value and resets TTL. |
| `MustGet(ctx context.Context, key string) (utils.JSON, error)` | Like `Get` but logs fatal on miss. |
| `Delete(ctx context.Context, key string) error` | Deletes key. |
| `ApplyFromConfiguration() error` | Reads config from `configuration.Manager`. |
| `SetTLSFromBlock(kv utils.JSON) error` | Parses a `tls` block (below), loads its files and sets `TLSConfig` and `TLS`. |

**TLS.** An optional `tls` object inside a Redis configuration entry, in the same vocabulary as the API and HTTP client `tls` blocks (`utils/tls`). `tls-policy` and `ca-trust` are required in it; `intermediate` means TLS 1.2 and 1.3, `modern` TLS 1.3 only. Without the block, or with `enabled: false`, the connection is plain TCP. A malformed block stops configuration with an error naming `redis.<name>.tls`.

```json
"session": {
  "address": "valkey.internal:6380", "database_index": 0,
  "user_name": "session", "password": "...",
  "tls": {
    "tls-policy": "intermediate",
    "ca-trust": "custom", "ca-files": ["/etc/valkey/ca.crt"],
    "cert-file": "/etc/app/valkey-client.crt", "key-file": "/etc/app/valkey-client.key",
    "server-name": "valkey.internal"
  }
}
```

`ca-trust` is `system`, `custom` (with `ca-files`) or `system-and-custom`; `cert-file`/`key-file` are needed only when the server requires a client certificate; `server-name` is needed when the certificate does not name the host in `address` (or, under Sentinel, the addresses the sentinels report). The connect log line and every connect error carry the TLS posture (`tls=off`, or `tls=on (...)`).

**Tracing.** With OpenTelemetry on, each call has a span `redis.<operation>`. The status of a failed call is `redis <operation>: <reason>` and never has the key or the value: the reason is the code of a server error, a network or context error, a fixed text of go-redis, or the Go type of any other error. The returned error names the key, and its cause can hold the value when the server repeats the arguments of a command it does not know, so do not put it into a span.

**`DXRedisManager`** — Manages multiple Redis instances.
| Method | Description |
|---|---|
| `NewRedis(nameId string, isConnectAtStart, mustConnected bool) *DXRedis` | Creates and registers instance. |
| `LoadFromConfiguration(configurationNameId string) error` | Reads Redis config block. |
| `ConnectAllAtStart() error` | Connects all with `IsConnectAtStart=true`. |
| `ConnectAll() error` | Connects all registered instances. |
| `DisconnectAll() error` | Disconnects all. |

### Variables

| Identifier | Description |
|---|---|
| `Manager` | `var DXRedisManager` — Global instance. |

---

## `api`

**Import:** `github.com/donnyhardyanto/dxlib/api`

HTTP API server. Endpoints are registered with parameter definitions and handler functions. Supports plain JSON, file upload/download streams, WebSocket, and E2E encryption (V1/V2/V3). Integrates with `tables` for standard CRUD, and with `log` for audit trails.

An endpoint is keyed by its method and URI together: `GET /members` and `POST /members` are two endpoints. Registering the same method and URI twice stops the process. `FindEndPoint(method, uri)` returns the endpoint for a method; `FindEndPointByURI(uri)` the first registered on the URI. `OPTIONS` is answered with 200 as before; any other method no endpoint on the URI serves is refused with 405 by the first HTTP endpoint registered there. `api/OPENAPI.md` section 2.2 has the operationId rule for a URI with several methods.

A guard in front of everything: `DXAPI.OuterMiddleware func(next http.Handler) http.Handler`, set before the API starts (before `StartAll`; `StartAndWait` reads it once), wraps the whole request multiplexer, so the server's handler is `OuterMiddleware(mux)`. A check by client address or Host name put there runs before dxlib or the ServeMux answers any request net/http hands to the server's handler: the 200 to every OPTIONS request, the ServeMux's redirects (`/ui` when `/ui/` is registered, `//x`, `/a/../b`) and its 404, and `OPTIONS *`, which net/http then hands to the guard instead of answering it itself (a guard that lets `OPTIONS *` through gets the ServeMux's 400). A check in an endpoint's handler or a raw handler cannot refuse those, because they are answered before it runs. What net/http refuses before calling any handler (a failed TLS handshake, an unparsable request, an HTTP/1.1 request without Host, headers too large) never reaches the guard. The guard runs before routing, so `r.Pattern` is empty there. With OpenTelemetry on, tracing wraps the guard, so a refused request is still traced. A guard that returns a nil handler makes `StartAndWait` fail with `OUTER_MIDDLEWARE_RETURNED_NIL`. nil, the default, leaves the server as it was.

How long a stop waits: `shutdown-timeout-sec` in the API's configuration beside `address`, or `DXAPI.ShutdownTimeoutSec`, is the number of seconds that a stop waits at most for the requests that still run. Absent or 0, a stop signal (SIGTERM, SIGINT) does not wait and cuts them. A value below 0 in the configuration stops the start with `API_CONFIG_ERROR`; one that the program sets in the field works as 0. Set it below the time after which the host kills the process: Podman and Docker give 10 seconds when nothing else is set, so 8 fits. With OpenTelemetry on, set 4 or raise the stop time of the container: `DXApp.Stop` stops OpenTelemetry after the wait, which takes up to 5 seconds more when the trace collector is down, and destroys the keys of `secure_memory` after that. New requests are refused at once, and an open WebSocket connection is not waited for. When the time is over, the log has the warning `API_SHUTDOWN_NOT_COMPLETE`.

Which websites may call: `cors-allowed-origins` in the API's configuration beside `address`, or `DXAPI.CORSAllowedOrigins` set before the API starts, is a comma-separated list of websites, each as a browser sends it in `Origin`: scheme, host in lower case, and the port when it is not the scheme's own, without a path or a final slash (`https://app.example,https://admin.example:8443`). A value in the configuration that is not a text (a JSON array, a number, `null`) stops the start with `CORS_CONFIG_ERROR`, which names the key and the type; without the key the list set in the program stays. The other settings beside `address` (`enable-browser-security-headers`, `problem-details`, `omit-server-error-cause`, `echo-raw-request`, `writetimeout-sec`, `readtimeout-sec`, `shutdown-timeout-sec`, `problem-type-base-uri`) stop the start with `API_CONFIG_ERROR` in the same way when their value cannot be read; without the key they take their default. For a normal call the list only decides the `Access-Control-Allow-Origin` header of the answer. For a WebSocket endpoint the browser does not check that header, so dxlib checks `Origin` itself, before the endpoint's middlewares and `OnExecute`:

| The caller of a WebSocket endpoint | Answer |
|---|---|
| Sends no `Origin` header: a program, not a browser | Goes on |
| Is a page of the same host and port as the call's `Host` | Goes on. When the listener has TLS of its own the page has to be `https`; without it both schemes go on, because a proxy in front may have ended the TLS |
| Is a page of a website in the list, compared exactly | Goes on |
| Is any other page (`null`, another port or scheme, an empty or a second `Origin`) | A plain 403, and the warning `WEBSOCKET_ORIGIN_REFUSED` with the website and the `Host` |
| Any, with the list empty or `*` | Goes on; the start of an API with a WebSocket endpoint logs `WEBSOCKET_ORIGIN_NOT_CHECKED` once |

The check trusts `Host`: a proxy that sends another `Host` than the browser did makes the service's own page a strange one, so add that website to the list; and a service that must refuse a `Host` name it does not know does it in `OuterMiddleware`. A raw handler that upgrades by itself is not checked.

Before the upgrade, the middlewares and `OnExecute` of a WebSocket endpoint run as those of an HTTP endpoint do: they find the headers in `EffectiveRequestHeader`, and an error they return is logged and answered (400 for a middleware, 500 for `OnExecute`, or the status of a `*DXAPIError` or a domain error). The audit log gets 101 for an opened WebSocket, and the status of the answer for one that was not opened.

An endpoint may not declare a built-in security field (`base.BuiltInSecurityFields`: `is_deleted`,
`created_at`, `last_modified_at`, `created_by_user_id`, `created_by_user_nameid`, `last_modified_by_user_id`,
`last_modified_by_user_nameid`, compared without case) as a parameter, at any depth: top level, a child in
`Children`, or a parameter linked by `Parent`. Only inside a parameter named `filter_key_values` or
`order_by` (a search filter or a sort order, not a row's values) may one be named. The refusal is
`BUILT_IN_SECURITY_FIELD_DECLARED_AS_PARAMETER:ENDPOINT=<method> <uri>:PARAMETER=<dotted path>`, with the
rule and the list: `NewEndPoint` and `NewParameter` stop the process, as a duplicate endpoint does;
`BindOpenAPI` returns it (path parameters included) before the endpoint is added; `StartAndWait` checks every
registered endpoint again and returns it before the server listens. A `readOnly: true` property is no
exemption: `readOnly` is an annotation and `BindOpenAPI` still makes it a request parameter, so an OpenAPI
document that reuses a row schema carrying the audit columns as a `requestBody` is refused; give the request
body its own schema. The table writes drop such a value anyway (see `tables`); the check makes the mistake
show before the service runs.

A POST or PUT to an operation that declares no request body (`RequestContentTypeNone`, an OpenAPI operation without `requestBody`) accepts no body, white space or `{}`; any other body is refused with 422 `REQUEST_BODY_NOT_DECLARED` (its size named, not its content), the body size cap still answers 413, and its parameters come only from `X-Var`, the mandatory ones checked.

A paging list can answer the columns its operation declares: `(*DXAPIEndPoint).DeclaredListColumns() (columns []string, ok bool, err error)` returns the row properties under `list.rows` (or `data.list.rows`) in the template of its 200 response, in declaration order; `ok` is false when none declares them, and two 200 responses that declare different columns are an error. A table answers them with `AnswerDeclaredListColumns` on (see `tables`).

A POST or PATCH endpoint can take an idempotency key, a request header the client fills per request: `SetEndPointIdempotencyKey(method, uri, key)` declares it as a `DXAPIEndPointParameter` whose `NameId` is the header name (`Idempotency-Key`, say), `IsMustExist` whether it is required, `Type` `string` or `non-empty-string` and the string bounds its format. `PreProcessRequest` refuses a required key left out with 400 and a malformed one with 422, and the handler reads it from `aepr.IdempotencyKey`; remembering keys and answering a repeat is the handler's work. The OpenAPI document carries it as an `in: header` parameter named by `x-dxlib-idempotency-key`; `api/OPENAPI.md` section 2.8.

### Refusal bodies

By default a refusal (status 400 and above) is answered as `application/json` with `{status, status_code, reason, reason_message}`, plus `fields` or `error_log_ref` where the refusal has them. An API can answer with an RFC 9457 problem document (`application/problem+json`) instead. It is off unless turned on, in the API's configuration beside `address` or on the `DXAPI` value:

| Configuration key | `DXAPI` field | Description |
|---|---|---|
| `problem-details` | `ProblemDetailsEnabled bool` | Answer every refusal with a problem document. Default `false` |
| `problem-type-base-uri` | `ProblemTypeBaseURI string` | Put in front of the reason code to name the problem type, such as `https://example.com/problems/`. Default empty, which leaves the bare code as a relative reference |

| Problem member | Taken from |
|---|---|
| `type` | The base URI and `reason`, when `reason` is a code (upper case letters, digits and underscores), so a client branches on the type's last segment. Otherwise `about:blank`: a refusal written with `WriteResponseAndNewErrorf` and no response message has only the status text as its reason, so its code (`REQUEST_FIELD_VALUE_IS_NOT_STRING:...`) is at the front of `detail` |
| `title` | The status text, translated like `status` was; left out for a status Go has no text for |
| `status` | The status code, as a number |
| `detail` | `reason_message`, translated like it was; left out when it is empty or only repeats the status text, as it does for a refusal that names no message of its own |
| `instance` | The request path, without its query string |

`status_code`, `reason` and a string `reason_message` are not sent; every other member (`fields`, `error_log_ref`, anything a handler put in its refusal) is kept as an extension member. A handler that writes its own `type`, `title`, `detail` or `instance` keeps them; `status` is always the status code. `NewProblemDetails(statusCode, body, typeBaseURI, instance)` does the same conversion for a caller that builds its own answer. Success bodies are not changed. An encrypted endpoint (V2, V3, V4) whose keys are gone answers `REFRESH_PREKEY`, `REFRESH_CAPTCHA` or `REFRESH_SESSION` in plain JSON, and with the setting on that answer is a problem document too, untranslated as before. An encrypted answer keeps its outer envelope and Content-Type as before; the problem document and its Content-Type travel inside the envelope.

### Error answers

An error that reaches the route handler is answered with the operation that failed, the underlying cause, what to do next and the status, in the same shape services such as dx-service-push-notification answer themselves:

| Member | Content |
|---|---|
| `error` | One line, `<operation>: <cause>` |
| `operation` | What was being done: `executing POST /v1/things`, `running middleware 2 of 3 for POST /v1/things`, `reading and checking the request (decryption, body, parameters) for ...`, or the handler's own |
| `cause` | The error's text, with credentials masked by `RedactErrorText` (key=value pairs whose key names a password, secret, token or key; key: value pairs of the same keys when the value is quoted, follows a password key or is shaped like a credential (a digit or one of `._~+/=-`, or 20 characters or more), but never after an upper snake case error code such as `TOKEN_EXPIRED:`; the credential after `Authorization: Bearer` or `Basic`, and a credential-shaped word after a bare `Bearer` or `Basic`; the password in a URL's user info, up to the last `@` before a white space, or before the closing quote of a URL with a double quote right before it, so a URL with a port and such an `@` loses the text between them; in Go's error for a URL that does not parse, all the text after the first `:`, with or without an `@`, and the part of the URL in the reason; what stays is in the comment of `RedactErrorText` and, for outbound calls, below). Error codes and prose such as `Basic authentication failed` keep every word. A DB error is named by its operation, table and the driver's error (`DB_INSERT_ERROR table=widget: <driver error>`); the row values it carries (`data=`, `set=`, `where=`) stay in the log |
| `next` | What the caller can do; left out when empty |
| `status_code` | The status, as a number |
| `status`, `reason`, `reason_message`, `error_log_ref` | As before: the status text, the code (`PREPROCESS_ERROR`, `MIDDLEWARE_ERROR`, `INTERNAL_SERVER_ERROR`, or the handler's), the same line as `error` (it used to repeat the code) and the log reference of a 5xx or a preprocess or middleware failure |

A handler or middleware that returns a `*DXAPIError` (`NewAPIError(status, code, operation, cause, next)`), directly or wrapped, is answered with its own status, code, operation and next instead of the fixed 400 (preprocess, middleware) or 500 (execute) an untyped error gets. One returned from `OnExecute` with a status below 500 is logged at Warn and carries no `error_log_ref`; from a preprocess or middleware it is logged at Error with its `error_log_ref`, as those failures always were. A refusal written by `WriteResponseAndNewErrorf`, `WriteResponseAndLogAsError` or `WriteResponseAsError` (parameter checks, an unreadable body, the request proxy's 502s, object storage's 500s) keeps its `reason` and gains `error`, `operation`, `cause` and `next`; `reason_message` is the cause. `WriteResponseAndNewErrorf` and `WriteResponseAndLogAsError`, which log at Error, also add the `error_log_ref` of that log line. Its cause goes through the same masking as the route handler's answers: credentials masked, a DB error named without its row values, and `WriteResponseAsError`'s `reason` (which is the error text) masked the same way. `aepr.WriteResponseAsAPIError(status, operation, err, next)` answers and logs one from inside a handler, and `ErrorResponseBody(status, code, operation, cause, next)` builds the body for a caller that writes its own. A domain error (`DXAPIDomainError`, such as `ErrUniqueFieldViolation`) is answered with its own body as before, without its log details. With problem documents on, these members are kept as extension members and `detail` is the `error` line.

| Configuration key | `DXAPI` field | Description |
|---|---|---|
| `omit-server-error-cause` | `OmitServerErrorCause bool` | Keep the error text out of every 5xx answer dxlib writes (the route handler's, `WriteResponseAsInternalServerError`, `WriteResponseAsAPIError` and the older helpers above), for an API whose callers must not see table names, SQL or hosts: `cause`, `error` and `reason_message` then say it was withheld (naming the `error_log_ref` where the answer carries one), and a `reason` that held the error text becomes the status code (`BAD_GATEWAY`). A bare code is not error text and stays as it is, as `reason` and as `cause`: one in upper snake case (`CANNOT_GET_ID_FROM_ROW`) or the status text the helpers default to (`BAD GATEWAY`). A body a handler builds itself and writes with `WriteResponseAsJSON` is not touched. A 4xx answer always carries its cause. Default `false`: the answer carries the real cause. An internet-facing service sets it to `true` in its configuration; the full error is then only in the log, under the `error_log_ref` the answer names |

What goes into a log or an answer from the request is masked: `RequestDump` masks the query values and the body by field name (a JSON body through `utils.MaskForLog` at every depth, a form body value by value) and writes any other body (a file, multipart, text, JSON that does not parse) only as its size and type. A JSON text or number outside an object has no field name, so its value is left out. The Debug lines of an outbound call (`HTTPClientDo` and the functions on it) mask the query and both bodies the same way, and the error of a failed call has the masked URL: the password of its user part is masked, and a user part without a password is masked whole. The error of a URL that does not parse names the reason without the part of the URL that Go quotes. A URL without a host, such as `http:/ana:hunter2@host/x`, is masked too. Not masked: a password or a token with a `/`, `?` or `#` that is not escaped can still give a URL that parses and has a host (`http://ana:12/34@host` is the host `ana` with port 12), and the call then goes to that wrong address, which the log and the error show. The `cause` of an error answer masks a password there only when its `@` is still in the path (`http://ana:12/34@host`); with a `#` or a `?` before the `@` (`http://ana:1/34#er@host`) it shows the part before that character. Write such a character as its percent code (`%2F`). A parameter value named in any refusal of a parameter is masked the same way, under the parameter's name, and a body that cannot be read or parsed is named by its size, not echoed.

### Operations endpoints (`api/oam`)

`oam.Ping` is the liveness handler a service registers at `GET /ping`. It logs the request as `oam.RequestForLog` and answers only that the service is up: the envelope's `status` (`OK`), `service` (the name `app.Set` gave the process) and `time` (UTC, RFC 3339). It echoes nothing of the request. It used to answer the whole request as received under `log_request`, which handed a caller every header a proxy or gateway added on the way in, and `Authorization` and `Cookie` with them.

`oam.Echo(r)` returns the request in the masked form, `oam.MaskedRequest`, under `log_request`: each header name with its values, every value through `utils.MaskHeaderValueForAnswer` (a credential header is named, its value `***REDACTED***`); the query and a JSON-object body through `utils.MaskForAnswer`, by field name under the host's rules; any other body by its length; and the request URI cut to its `path`. `oam.EchoHandler` is its endpoint form and answers the same, unless its API opts in:

| Configuration key | `DXAPI` field | Description |
|---|---|---|
| `echo-raw-request` | `EchoRawRequest bool` | Let `oam.EchoHandler` answer the request as received: every header value, the query, the request URI and the body (as base64 bytes), unmasked. Unsafe behind a proxy or gateway that adds headers on the way in (a signed internal token, gateway auth headers, `X-Forwarded-*`, routing headers), because the caller gets them back, and a script that can read the answer reads the `Cookie` header, HttpOnly or not. The only switch to a raw echo: the debug override for logs does not reach it. `oam.Ping` never echoes the request, whatever this says. Default `false` |

The debug override that shows raw values in logs (`dxlib.IsDebug` with `utils.OverrideShowPasswordOnLog`) does not reach the echo: `oam.MaskedRequest` masks through `utils.MaskHeaderValueForAnswer` and `utils.MaskForAnswer`, which never consult it, so `echo-raw-request` is the only way to a raw echo. The Receive line `oam.RequestForLog` writes is the same shape masked through `utils.MaskHeaderValue` and `utils.MaskForLog`, so the override shows the values raw there, as it does in every log line.

### Types

**`DXAPIEndPointType`** — Endpoint variant enum.
| Constant | Description |
|---|---|
| `EndPointTypeHTTPJSON` | Standard JSON request/response |
| `EndPointTypeHTTPUploadStream` | Multipart file upload |
| `EndPointTypeHTTPDownloadStream` | File download |
| `EndPointTypeHTTPDownloadStreamV2` | Chunked download variant |
| `EndPointTypeWS` | WebSocket |
| `EndPointTypeHTTPEndToEndEncryptionV1/V2/V3` | E2E encrypted variants |

**`DXAPIEndPointParameter`** — Declares one expected request parameter.
| Field | Type | Description |
|---|---|---|
| `NameId` | `string` | Parameter name |
| `Type` | `types.APIParameterType` | Expected type (string, int64, bool, json, etc.) |
| `Description` | `string` | Human-readable description |
| `IsMustExist` | `bool` | Returns 400 if missing |
| `IsNullable` | `bool` | Allows null value |
| `Children` | `[]DXAPIEndPointParameter` | Nested parameters for JSON objects |
| `Enum` | `[]any` | Valid values — returns 400 if value not in list. On `array`, `array-string` and `array-int64` it lists what each item may be: every item is checked and the first one outside is named (`items.enum` in the OpenAPI document; an `enum` on the array itself is refused when the document is read) |
| `Minimum`, `ExclusiveMinimum`, `Maximum`, `ExclusiveMaximum`, `MultipleOf` | `*float64` | Numeric bounds beyond the type's own, for the integer and number types; nil means none. A value outside is refused with 422 |
| `MinLength`, `MaxLength` | `*int` | Length bounds in characters of the string as sent, for the string types |
| `Pattern` | `string` | Go RE2 regular expression the string, as sent, must match somewhere (anchor it with `^...$` for a whole match) |
| `MinItems`, `MaxItems` | `*int` | Item count bounds, for the array types |
| `UniqueItems` | `bool` | No two array items may be equal |
| `Const` | `*any` | The one value accepted, for a string, number or boolean, of the same JSON type as the parameter |
| `Title` | `string` | Short name for the generated document (`title`); not checked |
| `Default` | `*any` | Value the document names as the default (`default`), a scalar of the parameter's JSON type; not filled in when the parameter is left out |
| `ReadOnly`, `WriteOnly` | `bool` | Annotations for the generated document (`readOnly`, `writeOnly`; not both). Not enforced: a read-only value is still read, and nothing strips a write-only one from a response |

| Method | Description |
|---|---|
| `PrintSpec(leftIndent int64) string` | Returns human-readable parameter spec. |

**`DXAPIUser`** — Authenticated user attached to a request.
| Field | Description |
|---|---|
| `Id`, `Uid` | Internal and public user identifiers |
| `LoginId` | User's login credential |
| `FullName` | Display name |
| `OrganizationId`, `OrganizationUid`, `OrganizationName` | Org membership |

**`DXAPIEndPointRequest`** — The request context passed to every endpoint handler.
| Field | Type | Description |
|---|---|---|
| `Id` | `string` | Unique request ID |
| `Context` | `context.Context` | Request-scoped context |
| `EndPoint` | `*DXAPIEndPoint` | Endpoint definition |
| `ParameterValues` | `map[string]*DXAPIEndPointRequestParameterValue` | Parsed parameters |
| `Log` | `log.DXLog` | Per-request logger |
| `Request` | `*http.Request` | Raw HTTP request |
| `RequestBodyAsBytes` | `[]byte` | Raw request body |
| `ResponseWriter` | `http.ResponseWriter` | Response writer |
| `ResponseStatusCode` | `int` | HTTP status to send |
| `ErrorMessage` | `[]string` | Accumulated error messages |
| `CurrentUser` | `DXAPIUser` | Authenticated user |
| `LocalData` | `utils.JSON` | Per-request scratch space for handler data. What `OnBeforePreProcessRequest` puts here survives reading the body and reaches the middlewares and the handler; `PreProcessRequest` makes the map only when it is nil |
| `ResponseHeaderSent` | `bool` | Whether headers have been flushed |
| `ResponseBodySent` | `bool` | Whether body has been written |
| `SuppressLogDump` | `bool` | When true, skips full request dump in logs |
| `WSClient` | `*websocket.Conn` (`websocket/gorillaws`) | WebSocket connection (WebSocket endpoints only) |

| Method | Description |
|---|---|
| `GetParameterValues() utils.JSON` | Returns all parsed parameter values as a flat `utils.JSON` map. |
| `TranslateMessage(messageKey string) string` | Translates key using the user's detected language. |
| `TranslateMessageWithArgs(messageKey string, args ...any) string` | Formatted translation. |
| `RequestDump() ([]byte, error)` | Returns the HTTP request dump for logging: request line with the query values masked by key, headers in name order with every credential header masked (`utils.WriteHeadersForLog`), and the body masked by field (JSON and form bodies; any other body only as its size and type), cut at 1 KB. |
| `WriteResponseAsAPIError(statusCode int, operation string, err error, next string)` | Answers with an error body (see Error answers) and logs it with the masked request dump: at Error with `error_log_ref` for 5xx, at Warn below. |
| `WriteResponseAsInternalServerError(label string, err error)` | Logs `err` (the whole chain with its stack trace, and the DB context) at Error with the request dump and answers 500 with the operation, the masked cause, the next step and `error_log_ref`; a `*DXAPIError` in the chain is answered with its own status. |

**`DXAPIAuditLogEntry`** — Audit record written per API call.
| Field | Description |
|---|---|
| `StartTime`, `EndTime` | Request duration |
| `IPAddress` | Client IP |
| `UserId`, `UserUid`, `UserLoginId`, `UserFullName` | User identity |
| `APIURL`, `APITitle`, `Method` | Endpoint details |
| `StatusCode`, `ErrorMessage` | Response outcome |

### Constants

| Constant | Description |
|---|---|
| `DXAPIDefaultWriteTimeoutSec = 300` | Default HTTP write timeout (5 min) |
| `DXAPIDefaultReadTimeoutSec = 300` | Default HTTP read timeout (5 min) |
| `UseResponseDataObject = true` | Whether responses wrap data in a `{data: ...}` envelope |

### Functions

| Function | Description |
|---|---|
| `LogExecutionTrace(ctx, phase, requestId, endpoint, method string, startTime time.Time, statusCode int, errMsg string)` | Writes a structured trace log entry for API execution phases. |
| `LogExecutionTraceWithStack(...)` | Same with stack trace attached. |

### Variables

| Identifier | Description |
|---|---|
| `Manager` | `var DXAPIManager` — Global API server manager. |

---

## `task`

**Import:** `github.com/donnyhardyanto/dxlib/task`

Background task scheduler. Tasks run in goroutines managed by `errgroup`. Integrates with `configuration.Manager` for per-task config (start_at, after_delay_sec). Started by `app` when a `"tasks"` config block exists.

### Types

**`DXTaskOnExecute`** — `type func(task *DXTask) error`. Handler signature for all tasks.

**`DXTask`** — One background task.
| Field | Type | Description |
|---|---|---|
| `NameId` | `string` | Logical name |
| `StartAt` | `string` | Execution mode: `"once"`, `"always"`, `"none"` |
| `AfterDelaySec` | `int64` | Seconds to sleep between `"always"` iterations |
| `OnExecute` | `DXTaskOnExecute` | The task function |
| `Log` | `log.DXLog` | Per-task logger |
| `RuntimeIsActive` | `bool` | True from `StartAndWait` until the task's goroutine has ended; guarded by the task's lock, so read it through `IsActive()` |
| `Context` | `context.Context` | Derived from manager context — cancelled on shutdown |
| `Cancel` | `context.CancelFunc` | Cancels this task's context |

| Method | Description |
|---|---|
| `ApplyConfigurations() error` | Reads `start_at` and `after_delay_sec` from `configuration.Manager["tasks"]`. |
| `StartAndWait(errorGroup *errgroup.Group) error` | Launches task goroutine and registers in errgroup. |
| `StartShutdown() error` | Calls `Cancel()` to stop a running task. |
| `IsActive() bool` | Whether the task's goroutine is running; safe to call from any goroutine. |

**`DXTaskManager`** — Manages multiple tasks.
| Method | Description |
|---|---|
| `NewTask(nameId string, startAt string, afterDelaySec int64, onExecute DXTaskOnExecute) (*DXTask, error)` | Creates and registers a task. |
| `StartAll(errorGroup *errgroup.Group, errorGroupContext context.Context) error` | Starts all tasks and registers a shutdown listener goroutine. |
| `StopAll() error` | Cancels every task `StartAll` started, waits only for those tasks (not the rest of the error group) and returns the first error a task ended with. |

### Constants

| Constant | Description |
|---|---|
| `DXTaskDefaultAfterDelaySec = 1` | Default sleep between `"always"` iterations (1 second). |

### Variables

| Identifier | Description |
|---|---|
| `Manager` | `var DXTaskManager` — Global instance. Context derived from `core.RootContext`. |

---

## `app`

**Import:** `github.com/donnyhardyanto/dxlib/app`

Application lifecycle orchestrator. One `DXApp` per process. `app.Run()` calls lifecycle hooks in order: `OnDefine` → `OnDefineConfiguration` → load configs → connect databases/redis/api → `OnDefineSetVariables` → `OnDefineAPIEndPoints` → start API/tasks → `OnAfterConfigurationStartAll` → `OnExecute` → wait → `OnStopping` → stop everything.

**OpenAPI dump.** With `DXLIB_OPENAPI_DUMP=<dir>` in the environment (`app.OpenAPIDumpEnv`), `Run` only defines: vault clients created, `OnDefine` → `OnDefineConfiguration` → configuration loaded → APIs created from the `"api"` configuration → `OnDefineAPIEndPoints`. It then writes `<dir>/<NameId>.openapi.json` (`DXAPI.OpenAPIAsJSON`) for every API in `NameId` order, and `<dir>/<Name>.catalogue.json` (`models.ModelDB.CatalogueAsJSON`) for every model in `ModelDBs` in `Name` order, and ends the process with status 0, or 1 with the reason logged. A catalogue's `path` and `commit` come from `DXLIB_CATALOGUE_PATH` and `DXLIB_CATALOGUE_COMMIT` (`app.CatalogueDumpPathEnv`, `app.CatalogueDumpCommitEnv`), `""` when unset. A model is dumped only when `ModelDBs` holds it once `OnDefineAPIEndPoints` has returned: set it before `Run` or in `OnDefine`, `OnDefineConfiguration` or `OnDefineAPIEndPoints`. Nothing is connected or served, and `OnDefineSetVariables`, `OnStartStorageReady`, `OnAfterConfigurationStartAll` and `OnExecute` do not run. See `api/OPENAPI.md`.

### Types

**`DXApp`** — The application.
| Field | Type | Description |
|---|---|---|
| `NameId` | `string` | App identifier — used as log prefix and monitoring name |
| `Title` | `string` | Display name |
| `Description` | `string` | Human-readable description |
| `Version` | `string` | Version string — `BuildTime` injected via ldflags |
| `IsLoop` | `bool` | If true, app runs `OnExecute` in an infinite loop |
| `LoopInterval` | `time.Duration` | Sleep between loop iterations (IsLoop=true only) |
| `RuntimeErrorGroup` | `*errgroup.Group` | Goroutine group for all background workers |
| `RuntimeErrorGroupContext` | `context.Context` | Context for the errgroup |
| `LocalData` | `map[string]any` | Free-form scratch space for app-specific data |
| `IsRedisExist` | `bool` | Set true if `"redis"` config block found |
| `IsStorageExist` | `bool` | Set true if `"storage"` config block found |
| `IsObjectStorageExist` | `bool` | Set true if `"object_storage"` config block found |
| `IsAPIExist` | `bool` | Set true if `"api"` config block found |
| `IsTaskExist` | `bool` | Set true if `"tasks"` config block found |
| `OnDefine` | `DXAppEvent` | First hook — define structure before configuration |
| `OnDefineConfiguration` | `DXAppEvent` | Register configs with `configuration.Manager` |
| `OnDefineSetVariables` | `DXAppEvent` | Set package-level vars after config is loaded |
| `OnDefineAPIEndPoints` | `DXAppEvent` | Register HTTP endpoints |
| `OnAfterConfigurationStartAll` | `DXAppEvent` | Called after all subsystems have started |
| `OnExecute` | `DXAppEvent` | Main work — called once (or in loop if `IsLoop=true`) |
| `OnStopping` | `DXAppEvent` | Called before shutdown; save state here |
| `InitVault` | `*vault.DXHashicorpVault` | Optional Vault for init-time secrets |
| `EncryptionVault` | `*vault.DXHashicorpVault` | Optional Vault for encryption keys |
| `ModelDBs` | `[]*models.ModelDB` | The service's data models, one per database; read only by the OpenAPI dump, which writes each one's catalogue |

| Method | Description |
|---|---|
| `Run() error` | Entry point. Call from `main()`. Orchestrates full lifecycle. |
| `Stop() error` | Called internally on shutdown. Calls `OnStopping`, stops tasks, APIs, databases, Redis, destroys secure memory. |
| `SetupNewRelicApplication()` | Initializes New Relic APM from config. Called by `Set()`. |
| `SetupOpenTelemetry()` | Initializes OTel from config. Called by `Set()`. |

### Type aliases

| Alias | Description |
|---|---|
| `DXAppCallbackFunc = func() error` | General callback |
| `DXAppEvent = func() error` | Lifecycle hook signature |
| `DXAppArgCommandFunc = func(s *DXApp, ac *DXAppArgCommand, T any) error` | CLI command handler |
| `DXAppArgOptionFunc = func(s *DXApp, ac *DXAppArgOption, T any) error` | CLI option handler |

### Package-level functions and variables

| Identifier | Kind | Description |
|---|---|---|
| `App` | `var DXApp` | Global application instance. Use directly: `app.App.LocalData[...]`. |
| `BuildTime` | `var string` | Injected via `-ldflags "-X github.com/donnyhardyanto/dxlib/app.BuildTime=..."`. Appended to `App.Version`. |
| `Set(nameId, title, description string, isLoop bool, debugKey, debugValue string)` | `func` | Initializes `App` fields. Call before `App.Run()`. Also sets log prefix and initializes monitoring. |
| `GetNameId() string` | `func` | Returns `App.NameId`. |

---

## `module`

**Import:** `github.com/donnyhardyanto/dxlib/module`

Base type for extensible components (handlers, domain modules). Embed `DXModule` to inherit database association fields.

| Type | Field | Description |
|---|---|---|
| `DXModuleInterface` | — | Empty interface. Type-assert to check module behavior. |
| `DXModule` | `DXModuleInterface` | Embedded interface |
| | `NameId string` | Module identifier |
| | `DatabaseNameId string` | Primary database logical name |
| | `ReadOnlyDatabaseNameId string` | Read-only database logical name (for replicas) |

---

## `object_storage`

**Import:** `github.com/donnyhardyanto/dxlib/object_storage`

Object storage on any S3-compatible server (SeaweedFS, which we run; the last MinIO Community Edition release; AWS
S3 and the like). Manages bucket connections and integrates with `configuration.Manager`. It carries its own small
S3 client: `net/http`, AWS Signature Version 4 (HMAC-SHA256), every payload hashed with SHA-256
(`x-amz-content-sha256`), never a `Content-MD5` header, and no MD5 code in the build. Addressing is path-style
(`<scheme>://<address>/<bucket>/<key>`) and the key is sent as given, so objects written by releases built on
minio-go keep their names.

`dxlib.object_storage` is the universal name: tracer `dxlib.object_storage`, spans `object_storage.<operation>`
(`PutObject`, `GetObject`), attributes `object_storage.operation` and `object_storage.bucket`, `peer.service` `s3`,
and error strings `OBJECT_STORAGE_*`.

The status of a failed span is `object_storage <operation>: <reason>` and never has the path of the object. The reason
is the S3 operation with its HTTP status and error code, a network or context error, the name of an error of the S3
client (`S3_READ_ERROR` and the like), or the Go type of any other error. An error code that is not a known one is left
out. The returned error names the bucket and the path, so do not put it into a span.

MINIO_* error strings: last in v1.137.0; from the release after it they are OBJECT_STORAGE_*:

| Until v1.137.0 | From the next release |
|---|---|
| `MINIO_CLIENT_CONNECT_ERROR` | `OBJECT_STORAGE_CLIENT_CONNECT_ERROR` |
| `MINIO_ERROR` | `OBJECT_STORAGE_ERROR` (now also names the HTTP status) |
| `MINIO_OBJECT_STAT_ERROR` | `OBJECT_STORAGE_OBJECT_STAT_ERROR` |

### Configuration

One entry per storage under the `object_storage` configuration: `address` (host or host:port, no scheme),
`user_name`, `password`, `bucket_name`, `base_path`, `use_ssl`, `is_connect_at_start`, `must_connected`, and,
optional, `type` (`"s3"`, the default and the only value) and `region`
(signing region, default `us-east-1`). An unknown `type` is logged as `OBJECT_STORAGE_TYPE_UNKNOWN` and used as S3.

### Types

**`DXObjectStorageType`** — `UnknownObjectStorageType`, `S3` (1, the value of `Minio` up to v1.137.0).

**`DXObjectStorage`** — One storage connection.
| Field | Description |
|---|---|
| `NameId` | Logical name |
| `ObjectStorageType` | Storage protocol; `S3` |
| `Address` | S3 server address, host or host:port |
| `UserName`, `Password` | Access key and secret key |
| `BasePath` | Path prefix for all operations |
| `UseSSL` | https when true |
| `Region` | Signing region; `us-east-1` when empty |
| `BucketName` | Target bucket |
| `IsConnectAtStart`, `MustConnected` | Connection behavior |
| `Connected` | Current state |
| `Client *S3Client` | Active S3 client (was `*minio.Client` up to v1.137.0) |

**`DXObjectStorageManager`** — Manages multiple storage instances. Methods parallel `DXDatabaseManager`: `NewObjectStorage`, `LoadFromConfiguration`, `ConnectAllAtStart`, `ConnectAll`, `DisconnectAll`, `FindObjectStorageAndReceiveObject`, `FindObjectStorageAndSendObject`.

**`DXObjectStorage` methods** — `Connect`, `Disconnect`, `ApplyFromConfiguration`;
`UploadStream(ctx, reader, objectName, originalFilename, contentType, disableMultipart, objectSize) (*UploadInfo, error)`
creates the bucket when missing and stores the object (`objectSize` -1 when unknown; tag `original-filename`);
`DownloadStream(ctx, objectName) (*Object, error)` fetches it, a missing one being an `*ErrorResponse` with `Code`
`NoSuchKey`; `ReceiveStreamObject` and `SendStreamObject` do the same for an API request, the latter answering 404
`OBJECT_NOT_FOUND` for a missing object.

**`S3Client`** — The S3 client. `NewS3Client(endpoint string, opts S3ClientOptions) (*S3Client, error)`;
`S3ClientOptions{AccessKey, SecretKey, Secure, Region, HTTPClient}`. Methods: `BucketExists(ctx, bucket) (bool,
error)` (a 404 is false with no error), `MakeBucket(ctx, bucket) error`, `GetObject(ctx, bucket, key) (*Object,
error)`, `PutObject(ctx, bucket, key, reader, size, PutObjectOptions) (UploadInfo, error)`. An object up to one part
goes in one PUT; a longer one in parts, each hashed before it is sent, so an upload holds one part in memory; a
failed multipart upload is aborted. `PutObjectOptions{ContentType, UserTags, DisableMultipart, PartSize}`; with
`DisableMultipart` a body longer than one part is spooled to a temporary file so its SHA-256 can be signed.

**`UploadInfo`** — `Bucket`, `Key`, `ETag`, `Size`, `UploadID`, `Parts` (0 for a single PUT).

**`Object`** — `io.ReadCloser` over the object; `Stat() (ObjectInfo, error)`.

**`ObjectInfo`** — `Key`, `Size` (-1 when unknown), `ContentType`, `ETag`, `LastModified`, `UserMetadata`
(`x-amz-meta-*` keyed in lower case without the prefix, RFC 2047 values decoded).

**`ErrorResponse`** — An S3 error answer: `StatusCode`, `Code` (`NoSuchKey`, `NoSuchBucket`,
`SignatureDoesNotMatch`, ...), `Message`, `BucketName`, `Key`, `Resource`, `RequestID`, `Operation`.

### Functions

| Function | Description |
|---|---|
| `StringToDXObjectStorageType(v string) DXObjectStorageType` | Parses `"s3"` (any case) to `S3`; anything else, `"minio"` included, is `UnknownObjectStorageType`. |
| `NewS3Client(endpoint string, opts S3ClientOptions) (*S3Client, error)` | Refuses an empty endpoint or one with a scheme or a path. |

### Constants and variables

| Identifier | Description |
|---|---|
| `DefaultRegion` | `"us-east-1"`. |
| `Manager` | `var DXObjectStorageManager` — Global instance. |
| `UnknownSizePartSizeBytes` | `var uint64` — Part size of an upload (16 MiB by default): the memory one upload holds, and the largest object sent in one PUT. A known size that would need more than 10000 parts gets a larger part. |
| `ObjectStorageMaxFileSizeBytes` | `var int`. |

### Integration tests

`go test -tags integration ./object_storage` against the server named by `DXLIB_S3_ENDPOINT`,
`DXLIB_S3_ACCESS_KEY` and `DXLIB_S3_SECRET_KEY`. `object_storage/testdata/integration/run.sh` (bash, Podman) starts
SeaweedFS 4.56, pinned by digest, with signed access only, and runs them against it. MinIO CE is not tested: it
publishes no image any more.

---

## `language`

**Import:** `github.com/donnyhardyanto/dxlib/language`

Simple dictionary-based translation. Supports Indonesian (`id`) and English (`en`). Used by `api.DXAPIEndPointRequest.TranslateMessage()`.

### Types

| Type | Description |
|---|---|
| `DXLanguage` | String type for language code (`"id"`, `"en"`). |
| `DXTranslateFallbackMode` | What to return when translation key is missing. |

### Constants

| Constant | Description |
|---|---|
| `DXLanguageIndonesian` | `"id"` |
| `DXLanguageEnglish` | `"en"` |
| `DXTranslateFallbackModeOriginal` | Return the key as-is |
| `DXTranslateFallbackModeEmpty` | Return empty string |
| `DXTranslateFallbackModeTitleCase` | Return key in Title Case |

### Variables

| Identifier | Description |
|---|---|
| `DXLanguageDefault` | `var DXLanguage` — Defaults to `DXLanguageEnglish`. Override at startup. |
| `Dictionaries` | `var map[DXLanguage]map[string]string` — Preloaded translations. |

### Functions

| Function | Description |
|---|---|
| `LoadDictionary(lang DXLanguage, content string)` | Parses and loads a `key=value` dictionary for the given language. |
| `ParseDictionary(content string) map[string]string` | Parses newline-separated `key=value` pairs. |
| `Translate(key string, lang DXLanguage, fallback DXTranslateFallbackMode) string` | Returns translation for key, or applies fallback. |

---

## `time`

**Import:** `github.com/donnyhardyanto/dxlib/time`

Timezone-aware day boundary calculations. Useful for generating date-range queries in the correct local time.

### Functions

| Function | Description |
|---|---|
| `LocationStartOfDayInUTC(timezone string) (time.Time, error)` | Returns 00:00:00 of today in the given timezone, expressed as UTC. |
| `LocationEndOfDayInUTC(timezone string) (time.Time, error)` | Returns 23:59:59 of today in the given timezone, expressed as UTC. |

---

## `types`

**Import:** `github.com/donnyhardyanto/dxlib/types`

Type definitions for API parameter declarations. Used by `api.DXAPIEndPointParameter.Type`.

### Types

| Type | Description |
|---|---|
| `APIParameterType` | String type for parameter kind declarations. |
| `JSONType` | JSON schema type (string, number, boolean, object, array). |
| `GoType` | Go type representation. |
| `DataType` | Complete type mapping: API type → JSON type → Go type → DB-specific types. |

### Constants (selection of `APIParameterType` values)

| Constant | Description |
|---|---|
| `APIParameterTypeString` | String parameter |
| `APIParameterTypeInt64` / `Int64P` / `Int64ZP` / `NullableInt64` | 64-bit integer; `P` positive, `ZP` zero or positive, `Nullable` may be left out of the request. A JSON number or a decimal string (query string) is taken; read with `GetParameterValueAsInt64` |
| `APIParameterTypeInt32` / `Int32P` / `Int32ZP` / `NullableInt32` | 32-bit integer, same wire forms as the 64-bit family; a value outside the int32 range is refused with 422. Read with `GetParameterValueAsInt32`; the Go value is a plain `int32`. Read a `NullableInt32` with `GetParameterValueAsNullableInt32` as `*int32`: in a JSON body, null and a value left out both mean not given and answer `nil` (or the `int32` default passed in), as `GetParameterValueAsNullableInt64` and `GetParameterValueAsNullableString` do |
| `APIParameterTypeMoney` | Fixed-point amount sent as a plain decimal string (`"1250000.375"`), held as `decimal.Decimal` (shopspring); a JSON number is refused with 422, as are exponent notation, spaces and signs other than a leading `+` or `-`. Read with `GetParameterValueAsDecimal` |
| `APIParameterTypeFloat32` / `Float64` | Floating point |
| `APIParameterTypeBoolean` | Boolean |
| `APIParameterTypeEmail` | Email string (validated) |
| `APIParameterTypeJSON` | Nested JSON object |
| `APIParameterTypeArray` | JSON array |
| `APIParameterTypeDate` | Date string |
| `APIParameterTypeISO8601` | ISO 8601 datetime string |

### Registry

| Name | Description |
|---|---|
| `DataTypeMoney` | The money type: `NUMERIC(23,4)` on PostgreSQL, `DECIMAL(23,4)` on SQL Server and MariaDB, `NUMBER(23,4)` on Oracle; JSON string, Go `decimal.Decimal`. Use it for amounts instead of the deprecated `DataTypeDecimal` |
| `DataTypes` | Slice of the API parameter data types, money included. It lacks `id` and `map-string-string`, which only `Types` holds |
| `Types` | Map from `APIParameterType` to its `DataType`, money included |
| `GetDataTypeFromString(s)` | Looks a type up in `Types` by name (leading and trailing spaces removed, any case); `"money"` resolves to `DataTypeMoney`. Not in the registry: `blob`, `encrypted-blob`, the column-only types (serials, fixed-width strings, geometry point) and the deprecated `decimal` |

---

## `state_diagram`

**Import:** `github.com/donnyhardyanto/dxlib/state_diagram`

Finite state machine. States connected by named actions. Records full action history.

### Types

**`State`** — `{ NameId string }`

**`StateConnection`** — One valid transition.
| Field | Description |
|---|---|
| `FromStateNameId` | Source state |
| `ToStateNameId` | Target state |
| `ActionNameId` | Trigger action name |

**`ActionHistory`** — Record of one transition that occurred.
| Field | Description |
|---|---|
| `At` | Timestamp |
| `ActionNameId` | Action that triggered this transition |
| `ActorNameId` | Who performed it |
| `FromStateNameId` | Previous state |
| `ToStateNameId` | New state |

**`StateDiagram`** — The state machine.
| Field | Description |
|---|---|
| `States []State` | All valid states |
| `Connections []StateConnection` | All valid transitions |
| `ActionHistory []ActionHistory` | Recorded history |
| `CurrentState string` | Current state name |

| Method | Description |
|---|---|
| `SetState(stateNameId string) error` | Sets current state without recording history. |
| `Action(actionNameId string, actorNameId string) error` | Executes named action from current state. Fails if transition is not defined. Records history. |
| `ActionTo(actionNameId string, actorNameId string, toStateNameId string) error` | Like `Action` but explicitly names the target state: takes the connection from the current state with that action that leads to `toStateNameId`, for an action with more than one target. Fails with `CURRENT_STATE_NOT_SET`, `STATE_NAME_ID_NOT_FOUND` or `ACTION_NOT_FOUND`. Same hooks and history as `Action`. |
| `GetState() string` | Returns current state name. |
| `GetStateAsStrings() []string` | Returns all state names as string slice. |
| `IsStateNameIdExist(s string) bool` | Returns true if state name is registered. |

### Functions

| Function | Description |
|---|---|
| `NewStateDiagram() *StateDiagram` | Creates empty state machine. |

**`StateDiagramInterface`** — The methods above (`SetState`, `Action`, `ActionTo`, `GetState`, `GetStateAsStrings`, `IsStateNameIdExist`), with the same signatures; `*StateDiagram` implements it.

---

## `vault`

**Import:** `github.com/donnyhardyanto/dxlib/vault`

HashiCorp Vault client for fetching secrets at startup. Used by `secure_memory.StoreFromVault()` and `app.InitVault`.

### Types

**`DXVault`** — Base vault config.
| Field | Description |
|---|---|
| `Vendor` | `"hashicorp"` |
| `Address` | Vault server URL |
| `Token` | Auth token |
| `Prefix` | Key prefix in Vault |
| `Path` | Base path in Vault |

**`DXHashicorpVault`** — HashiCorp Vault implementation. Embeds `DXVault`.
| Field | Description |
|---|---|
| `Client *vault.Client` | Active Vault client |

| Method | Description |
|---|---|
| `Start() error` | Connects to Vault server. |

### Functions

| Function | Description |
|---|---|
| `NewVaultVendor(vendor, address, token, prefix, path string) *DXVault` | Creates base vault config. |
| `NewHashiCorpVault(address, token, prefix, path string) *DXHashicorpVault` | Creates and returns a HashiCorp Vault client. Call `Start()` before use. |

### Tracing

With OpenTelemetry on, each read of `DXHashicorpVault` has a span `vault.READ`. The status of a failed read is `vault READ: <reason>`: the HTTP status, a network or context error, or the Go type of any other error. It never has the text of the server; the returned error has it, so do not put that error into a span. `vault.path` and `server.address` are the configured path and address. `DXAppRoleClient` writes no span.

### AppRole client

**`DXAppRoleClient`**, made by `NewAppRoleClient(cfg AppRoleConfig) (*DXAppRoleClient, error)`: a Vault or OpenBao client that logs in with AppRole, keeps its token alive, and reads and writes KV version 2 secrets at any path. Safe for concurrent use. `NewAppRoleClient` reads no file and makes no request. The client is configured from `AppRoleConfig` alone: the `VAULT_*` variables the Vault API client reads by itself are ignored (`VAULT_ADDR`, `VAULT_AGENT_ADDR`, `VAULT_TOKEN`, `VAULT_NAMESPACE`, `VAULT_HEADERS`, `VAULT_CACERT`, `VAULT_CACERT_BYTES`, `VAULT_CAPATH`, `VAULT_CLIENT_CERT`, `VAULT_CLIENT_KEY`, `VAULT_SKIP_VERIFY`, `VAULT_TLS_SERVER_NAME`, `VAULT_CLIENT_TIMEOUT`, `VAULT_MAX_RETRIES`, `VAULT_RATE_LIMIT`, `VAULT_SRV_LOOKUP`, `VAULT_DISABLE_REDIRECTS`, `VAULT_HTTP_PROXY`, `VAULT_PROXY_ADDR`, `VAULT_WRAP_TTL`), so requests go to `Address` only, the certificate is always verified against `CAFile` or the system roots, no answer is response-wrapped, and no token is held before the first login. The client builds a transport of its own and never uses `http.DefaultTransport`, so a process that replaced or changed that does not affect it. A malformed value in one of them still fails `NewAppRoleClient`. The standard `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY` apply.

**`AppRoleConfig`**
| Field | Description |
|---|---|
| `Address` | Server URL |
| `CAFile` | PEM file of the CA (or CAs) of the server's certificate; empty: the system roots |
| `RoleIDFile`, `SecretIDFile` | Files holding the role_id and secret_id, both read again at every login and never cached, so a secret_id rotated on disk is used at the next login |
| `AppRoleMount` | Mount of the AppRole auth method; default `approle` |
| `Timeout` | Per request; default 30 s |
| `OnAuthError func(error)` | Called from the renewal goroutine with every failed renewal or login; the error names the operation and the server, never a credential |
| `OnLogin func()` | Called after a login that follows a failure succeeds |

| Method | Description |
|---|---|
| `Start(ctx) error` | Logs in and starts the renewal goroutine. A failed first login is returned and starts nothing. After `Stop` it returns an error naming the address: a stopped client is not restarted, build a new one |
| `Stop()` | Ends the renewal goroutine and waits for it; the client cannot be started again |
| `Login(ctx) error`, `Renew(ctx) error` | One login, one token renewal |
| `TokenTTL() (time.Duration, bool)` | TTL of the current token as of its last login or renewal, and whether it is renewable |
| `KVRead(ctx, mount, path) (*KVSecret, error)` | Latest version |
| `KVReadVersion(ctx, mount, path, version int) (*KVSecret, error)` | One version; 0 is the latest |
| `KVMetadata(ctx, mount, path) (*KVMetadata, error)`, `KVCurrentVersion(ctx, mount, path) (int, error)` | Metadata (current, oldest and max versions, update time) without reading a value |
| `KVWrite(ctx, mount, path, data map[string]any) (int, error)` | Writes a new version and returns its number |
| `KVDeleteVersions(ctx, mount, path, versions ...int) error` | Soft-deletes versions (they can be undeleted on the server) |
| `Client() *vault.Client`, `Address() string` | The underlying API client, the configured address |

Renewal: the token is renewed when two thirds of its TTL have passed. When the renewal fails, the token is not renewable, or what a renewal leaves is under a third of the TTL at login (near its max TTL), the client logs in again; a failed login is retried with a backoff of 1 s doubling to 1 min, each failure reported to `OnAuthError`. Every KV error names the mount, the path, the version where there is one, and the server, never a value.

**`KVSecret`** — `Data map[string]any`, `Version int`, `CreatedTime time.Time`, `Deleted bool` (a version deleted or destroyed; `Data` is nil then). **`KVMetadata`** — `CurrentVersion`, `OldestVersion`, `MaxVersions int`, `UpdatedTime time.Time`.

---

## `messaging/fcm`

**Import:** `github.com/donnyhardyanto/dxlib/messaging/fcm`

Firebase Cloud Messaging clients, one per application id, in `FirebaseAppManager` (the package's `Manager`, or `NewFirebaseAppManager()`, which also holds a `Limiter` of 500 messages a minute).

| Method | Description |
|---|---|
| `StoreApplicationVersion(ctx, applicationId int64, credentialVersion string, serviceAccountData utils.JSON, opts ...option.ClientOption) (*FirebaseServiceAccount, error)` | The client for the service account at `credentialVersion` (a secret store's version, a hash: any text that changes with the credential). The cached client is returned while its version matches; another version builds a new client and replaces the cached one, while a client already handed out keeps working. `opts` come after the credentials: `option.WithEndpoint(url)` sends to `url + "/projects/<project id>/messages:send"` in place of `https://fcm.googleapis.com/v1`; the OAuth token is still fetched from the service account's `token_uri`. Concurrent callers with the same new version get one client. Errors name the application and the version, never the service account |
| `StoreApplication(ctx, applicationId int64, serviceAccountData utils.JSON) (*FirebaseServiceAccount, error)` | The cached client, or a new one cached with an empty version. A cached client is kept whatever `serviceAccountData` holds |
| `GetServiceAccount(applicationId int64) (*FirebaseServiceAccount, error)`, `RemoveApp(applicationId int64)` | Read and drop the cached client |

**`FirebaseServiceAccount`** — `App *firebase.App`, `Client *messaging.Client`, `CredentialVersion string`.

---

## `otel`

**Import:** `github.com/donnyhardyanto/dxlib/otel`

OpenTelemetry setup and pre-built metrics. Initialized by `app.SetupOpenTelemetry()`. Metrics are used internally by `databases`, `redis`, and `api` packages for automatic instrumentation.

### Functions

| Function | Description |
|---|---|
| `SetupOpenTelemetry(serviceName string) error` | Initializes OTel trace and metric exporters (OTLP HTTP). Sets `core.IsOtelEnabled = true` on success. |
| `ShutdownOpenTelemetry() error` | Flushes pending traces and metrics at the same time, in 5 seconds at most. A collector that does not answer takes no time from the other signal. Called by `app.Stop()`. |
| `InitMetrics() error` | Creates all standard metric instruments (called internally by setup). |

### What the spans leave out

A span goes to a trace collector, which more people can read than the data. So no span of dxlib has the path of a request, of a call of `utils/http/client` or of an object in `object_storage`. `databases/db`, `redis` and `vault` say in their sections what their spans have.

- A request to an `api`: the span `routeHandler|<uri>` has the registered URI in `http.url` and `http.route`, for example `/files/{name}`. The span around the server has `url.path` = `[the path is left out]`, and the route in its name when a route takes the request. A `CONNECT` request has no route there and none in the metrics of `otelhttp`, because the Go mux can give its path as the route. A name in the registered URI is in the span, so do not register a private value as a part of a URI.
- A call of `utils/http/client`: `http.url` is the scheme and the host. The status of a failed call is `http client <method>: <reason>`, where the reason is a network or context error, or the Go type of any other error. The returned error has the URL, so do not put it into a span.

### Metrics variables (used by other dxlib packages internally)

| Variable | Type | Description |
|---|---|---|
| `HTTPRequestDuration` | `metric.Float64Histogram` | HTTP server request duration in seconds |
| `HTTPRequestCount` | `metric.Int64Counter` | Total HTTP server requests |
| `DBQueryDuration` | `metric.Float64Histogram` | Database operation duration in seconds |
| `DBQueryCount` | `metric.Int64Counter` | Total database operations |
| `RedisOpDuration` | `metric.Float64Histogram` | Redis operation duration in seconds |
| `RedisOpCount` | `metric.Int64Counter` | Total Redis operations |
| `HTTPClientDuration` | `metric.Float64Histogram` | Outbound HTTP client request duration in seconds |
| `HTTPClientCount` | `metric.Int64Counter` | Total outbound HTTP client requests |

---

## `endpoint_rate_limiter`

**Import:** `github.com/donnyhardyanto/dxlib/endpoint_rate_limiter`

Redis-backed rate limiter per API endpoint group and user identifier.

### Types

**`RateLimitConfig`** — Limits for one group.
| Field | Description |
|---|---|
| `MaxAttempts int` | Allowed requests before blocking |
| `TimeWindow time.Duration` | Window over which attempts are counted |
| `BlockDuration time.Duration` | How long to block after limit exceeded |

**`EndpointRateLimiter`** — Rate limiter instance.
| Field | Description |
|---|---|
| `RedisInstance **DXRedis` | Pointer to Redis connection |
| `KeyPrefix string` | Redis key namespace |
| `Group map[string]RateLimitConfig` | Per-group configs |
| `DefaultConfig RateLimitConfig` | Fallback config for ungrouped endpoints |

| Method | Description |
|---|---|
| `RegisterGroup(groupNameId string, config RateLimitConfig)` | Registers a named group with its config. |
| `IsAllowed(ctx context.Context, groupNameId, identifier string) (bool, error)` | Returns true if identifier has remaining attempts. Decrements counter. |
| `Reset(ctx context.Context, groupNameId, identifier string) error` | Clears attempt count for identifier. |
| `GetRemainingAttempts(ctx context.Context, groupNameId, identifier string) (int, error)` | Returns remaining allowed attempts. |
| `ResetAll(ctx context.Context, groupNameId string) error` | Clears all identifiers in a group. |
| `GetBlockedStatus(ctx context.Context, groupNameId, identifier string) (bool, time.Duration, error)` | Returns whether blocked and remaining block duration. |

### Functions

| Function | Description |
|---|---|
| `NewEndpointRateLimiter(redisInstance **DXRedis, keyPrefix string, defaultConfig RateLimitConfig) *EndpointRateLimiter` | Creates a new rate limiter. |

---

## `login_system`

**Import:** `github.com/donnyhardyanto/dxlib/login_system`

Session/token management with flexible device and storage policies. Supports Redis-only, Redis+DB, or DB-only storage. Handles token expiry, device limits, and pub/sub notifications on session events.

### Types

**`DeviceInstanceType`** — Session multiplicity policy.
| Constant | Description |
|---|---|
| `SingleDeviceSingleInstancePerDevice` | One session per device, one device total |
| `SingleDeviceMultipleInstancePerDevice` | Multiple sessions per device, one device total |
| `MultipleDeviceSingleInstancePerDevice` | One session per device, multiple devices |
| `MultipleDeviceMultipleInstancePerDevice` | Multiple sessions on multiple devices |

**`StorageType`** — Where sessions are persisted.
| Constant | Description |
|---|---|
| `RedisOnly` | Sessions in Redis only |
| `RedisWithDB` | Sessions in Redis, durably backed to DB |
| `DBOnly` | Sessions in DB only |

**`TokenLifetimeType`** — Token expiry policy.
| Constant | Description |
|---|---|
| `ShortLived` | Sliding window — activity extends TTL |
| `LongLived` | Fixed expiry from creation time |

**`TokenRemoveReasonType`** — Why a session ended.
| Constant | Description |
|---|---|
| `LoggedOut` | User explicitly logged out |
| `Replaced` | New login replaced this session |
| `Expired` | TTL elapsed |
| `ServerError` | Internal error |
| `Closed` | Connection closed |
| `Evicted` | Redis eviction |

**`LoginSystem`** — Session manager instance.
| Field | Description |
|---|---|
| `TenantId` | Multi-tenant isolation key |
| `KeyPrefix` | Redis key namespace prefix |
| `Type` | `DeviceInstanceType` |
| `Storage` | `StorageType` |
| `TokenLifetime` | `TokenLifetimeType` |
| `ExpiredTimeDuration` | Session TTL |
| `Log` | Per-instance logger |
| `RedisClient`, `RedisDB` | Redis connections |
| `Db *databases.DXDatabase` | Optional database for durable storage |
| `SyncInterval` | How often to sync Redis→DB |

### Type aliases

| Alias | Description |
|---|---|
| `OnSessionRegisteredFunc = func(sessionKey string, sessionData map[string]any)` | Called when a new session is created |
| `OnSessionUnregisteredFunc = func(sessionKey string, reason TokenRemoveReasonType, reasonData any, sessionData map[string]any)` | Called when a session ends |

### Constants

| Constant | Description |
|---|---|
| `SessionStoreName = "runtime_currently_user_sessions"` | Redis key used for session storage |

### Functions

| Function | Description |
|---|---|
| `NewLoginSystem(tenantId int64, aType DeviceInstanceType, tokenLifetime TokenLifetimeType, ...) *LoginSystem` | Creates a new login system instance. |
| `IsSessionNotFound(err error) bool` | Whether an error only says the session is not there (`goredis.Nil`, `ErrSessionNotFound`, `ErrSessionExpired`), as opposed to a store that failed. |
| `ShortSessionKey(sessionKey string) string` | The first 8 characters of a session key and `...`: a session key is a bearer credential, so errors and logs carry only this. |

`ErrSessionNotFound` (`session_not_found`) and `ErrSessionExpired` (`session_expired`) keep the texts the DB-only store returned before.

### Errors on session removal

`InstanceUnregister` returns a failed Redis `DEL` of the session's TTL key or `HDEL` of its field in the session hash, each naming the command, the Redis key, the shortened session key and the tenant, and logs it at Error. On `RedisOnly` the unregister callback is not fired when the `HDEL` failed, since the session is still live; when only the `DEL` failed the session's data is gone and cannot be read again, so the callback fires and the `DEL` failure is returned; on `RedisWithDB` the table delete still runs and both outcomes are returned together. Kicking an older session on a new login and the expiry callbacks log the same failures without failing the call. On `RedisOnly` a failed `HDEL` on expiry leaves the field without its TTL key, and the callback waits for the next sync, which removes it and fires the callback then, once. When the `HGET` that reads the session before an unregister fails (other than a missing field), the session is still removed but the callback is not fired; the Error log line says so.

`LoginSystemManager.InstanceUnregister` asks every tenant when the session's tenant is not known (each tenant answers nil for a key it does not hold, so stopping at the first nil reached only one tenant) and returns the failures of all of them, each prefixed `tenant N:`. `InstanceGet` and `InstanceUpdateSessionData` keep answering a session no tenant holds as before (`nil, nil` and `nil`), but return a tenant's store failure instead of reading it as "not found".

---

## `captcha`

**Import:** `github.com/donnyhardyanto/dxlib/captcha`

CAPTCHA image generation. Font embedded from `assets.CaptchaFontBytes`.

### Types

**`ICaptcha`** — Interface.
| Method | Description |
|---|---|
| `GenerateImage(text string) ([]byte, error)` | Generates PNG image bytes for given text. |
| `GenerateID() (string, string)` | Returns a new CAPTCHA ID and its text. |

**`Captcha`** — Concrete implementation of `ICaptcha`.

### Functions

| Function | Description |
|---|---|
| `NewCaptcha() ICaptcha` | Creates and returns a `Captcha` instance. |

---

## `auth/oidc`

**Import:** `github.com/donnyhardyanto/dxlib/auth/oidc`

OpenID Connect relying party for one issuer per `Client`: the authorization code flow with PKCE (S256), for a web application and for a native one that signs in through the system browser and a loopback redirect (RFC 8252). It uses only `golang-jwt/jwt/v5` and the standard library. The client keeps no per-sign-in state: `NewAuthRequest` returns the state, nonce and PKCE verifier, and the caller keeps them (server side, or in a signed and encrypted cookie) until the callback.

### Configuration

**`Config`** — one issuer.
| Field | Description |
|---|---|
| `Name` | Label of the issuer in failures (the issuer URL when empty) |
| `Issuer` | Issuer identifier, an https URL, exactly as its discovery document names it (a trailing slash counts) |
| `ClientID` | The client id at the issuer |
| `Secrets`, `ClientSecretKey` | Where the client secret is read, at each token request: any `SecretSource` (`GetString(ctx, key) (string, error)`), which `*vault.DXHashicorpVault` satisfies. Both empty for a public client (a native app), which authenticates by PKCE alone |
| `RedirectURL` | Where the issuer sends the browser back (web flow) |
| `Scopes` | Scopes asked for; `openid` is added when missing |
| `AllowedAlgorithms` | ID token algorithms accepted. Default `RS256`. Only `RS256/384/512`, `PS256/384/512`, `ES256/384/512` and `EdDSA`; `New` refuses `none` and every `HS*` |
| `HTTPClient` | For discovery, JWKS, token and userinfo. Default: 15 second timeout |
| `ClockSkew` | Leeway on `exp`, `nbf` and `iat`. Default one minute |
| `JWKSRefreshInterval` | Least time between two key-set fetches caused by an unknown key id. Default 30 seconds; negative turns the limit off |
| `OnFailure` | `func(ctx, *Error)`, called with every refusal and failure before it is returned, once per failure |
| `Now` | Clock; `time.Now` when nil |

### Functions and methods

| Identifier | Description |
|---|---|
| `New(cfg Config) (*Client, error)` | Checks the configuration (https issuer, client id, algorithms, secret source and key together). Makes no call to the issuer |
| `(*Client).Discover(ctx) (*Discovery, error)` | Fetches `/.well-known/openid-configuration` once and keeps it (a failed fetch is tried again next time). The issuer it names must equal `Config.Issuer`; the authorization, token, JWKS and userinfo endpoints must be https; a `code_challenge_methods_supported` without `S256` is refused. Called by every step that needs it |
| `(*Client).NewAuthRequest(ctx, opts ...AuthOption) (*AuthRequest, error)` | A new `State`, `Nonce` and `CodeVerifier` (32 random bytes each, base64url) and the authorization `URL` with `code_challenge_method=S256`. `WithAuthParam(name, value)` adds `prompt`, `login_hint` and the like; it cannot replace the flow's own parameters |
| `(*Client).HandleCallback(ctx, query url.Values, ar *AuthRequest) (*Tokens, error)` | Compares `state` first, in constant time, so a forged callback cannot pass an `error` or a `code` off as this sign-in's; then the `error` parameter, then exchanges the code with the verifier and verifies the ID token against the nonce |
| `(*Client).Exchange(ctx, code, codeVerifier, redirectURL, nonce string) (*Tokens, error)` | The token request alone, for a callback read some other way. Client authentication is `client_secret_basic` (id and secret form-encoded first, RFC 6749 section 2.3.1), or `client_secret_post` when the issuer lists only that; a public client sends its `client_id` alone. A refusal keeps only `error` and `error_description` of the issuer's answer |
| `(*Client).VerifyIDToken(ctx, raw, nonce string) (*IDToken, error)` | Algorithm against `AllowedAlgorithms` (read from the header before anything else), the key by `kid` whose type (and EC curve) fits the algorithm, the signature, `iss`, `aud` containing the client, `azp` (required with several audiences, and equal to the client when present), `exp` required, `iat` required and not in the future, `nbf` when present, and `nonce` in constant time; an empty `nonce` argument means the token must carry none. A token naming an unknown `kid` makes the key set be fetched again, at most once per `JWKSRefreshInterval`, so a key rotation needs no restart. Keys whose `use` is not `sig`, and kinds the client does not use, are skipped |
| `(*Client).UserInfo(ctx, accessToken string, idToken *IDToken) (map[string]any, error)` | Calls the userinfo endpoint; its `sub` must equal the ID token's, or the answer is refused. A signed userinfo answer (`application/jwt`) is not supported and is refused |
| `(*Client).Refresh(ctx, refreshToken string, previous *IDToken) (*Tokens, error)` | `grant_type=refresh_token`. A returned ID token is verified and must keep `previous`'s `iss`, `sub` and `aud`; its `nonce` must be absent or equal to the original's (OpenID Connect Core 1.0, section 12.2). A refresh token the issuer does not rotate is kept |
| `(*Client).SignInNative(ctx, NativeOptions) (*Tokens, error)` | Listens on `127.0.0.1` at a port the system picks, opens the system browser with that loopback redirect URI, and waits for the callback. A request whose `state` does not match is answered 400, reported and ignored, so a stray local request cannot end the sign-in; only `Timeout` (default five minutes) or `ctx` does. `NativeOptions` carries `OpenBrowser` (default `DefaultBrowserOpener`), `Timeout`, `CallbackPath` (default `/callback`), `SuccessPage`, `FailurePage` and `AuthOptions`. The issuer must accept a loopback redirect URI with any port |
| `DefaultBrowserOpener(ctx, url string) error` | `open` on macOS, `xdg-open` on Linux and the BSDs, `rundll32` on Windows, the URL as one argument and never through a shell; any URL that is not absolute https is refused |
| `ReasonOf(err) Reason` | The `Reason` of an `*Error` in the chain |

### Types

**`Tokens`** — `AccessToken`, `TokenType`, `RefreshToken`, `Expiry` (zero without `expires_in`), `Scope`, `IDToken *IDToken` (nil only on a refresh that returned none).

**`IDToken`** — `Issuer`, `Subject`, `Audience`, `AuthorizedParty`, `Expiry`, `IssuedAt`, `NotBefore`, `Nonce`, `Claims map[string]any` (every claim), `Raw` (for an `id_token_hint`; keep it out of logs).

**`Error`** — every failure the client returns and hands to `OnFailure`: `Stage` (`config`, `discovery`, `jwks`, `authorize`, `callback`, `token_exchange`, `id_token`, `userinfo`, `refresh`, `native`), `Issuer`, `Reason`, `HTTPStatus` (the issuer's status when it answered one), `Endpoint` (the URL called, without its query) and `Err` (the cause). Its text never holds a token, an authorization code, a verifier, the state, the nonce or the client secret. `Reason` tells a refusal that points at an attack from an outage, so the application can raise its own warning on the first one:

| Reason | Meaning |
|---|---|
| `STATE_MISMATCH`, `NONCE_MISMATCH`, `ALG_NOT_ALLOWED`, `SIGNATURE_INVALID`, `KEY_TYPE_MISMATCH`, `ISSUER_INVALID`, `AUDIENCE_INVALID`, `AZP_INVALID`, `SUBJECT_MISMATCH`, `UNKNOWN_KEY_ID` | A callback or token that is not this sign-in's or this issuer's: forged, replayed or misrouted |
| `TOKEN_EXPIRED`, `TOKEN_NOT_YET_VALID`, `IAT_INVALID`, `CLAIM_MISSING`, `TOKEN_MALFORMED`, `ID_TOKEN_MISSING` | A token outside its validity, or not a complete ID token |
| `AUTHORIZATION_ERROR`, `CODE_MISSING`, `EXCHANGE_REFUSED` | The issuer refused the sign-in or the code (a wrong PKCE verifier is `EXCHANGE_REFUSED` with HTTP 400) |
| `ISSUER_MISMATCH`, `INSECURE_URL`, `PKCE_S256_UNSUPPORTED`, `RESPONSE_INVALID` | The issuer's metadata or answer breaks what the client requires |
| `HTTP_FAILED`, `HTTP_STATUS` | The issuer could not be reached, or answered a non-2xx status |
| `CONFIG_INVALID`, `CLIENT_SECRET_UNAVAILABLE`, `LISTEN_FAILED`, `BROWSER_OPEN_FAILED`, `TIMEOUT` | Local: configuration, the secret source, the loopback listener, the browser, the native sign-in's time limit |

---

## `sso`

**Import:** `github.com/donnyhardyanto/dxlib/sso`

Single Sign-On management — organization configuration, JWT access tokens, and HMAC API keys. Integrates with `databases`, `redis`, and `configuration`.

### Types

**`DXOrganization`** — One SSO organization's config.
| Field | Description |
|---|---|
| `NameId` | Logical name |
| `Name` | Display name |
| `HMACSecret` | Secret for JWT signing and API key generation |
| `AuthenticationMethod` | Auth method identifier |
| `Applications utils.JSON` | Map of allowed applications |
| `Database` | Linked `*databases.DXDatabase` |
| `Redis` | Linked `*redis.DXRedis` |
| `AccessTokenTimeoutDurationSec` | JWT TTL in seconds |

| Method | Description |
|---|---|
| `ApplyData(d utils.JSON) error` | Populates fields from a config map. |

**`DXOrganizationsManager`** — Manages multiple organizations.
| Method | Description |
|---|---|
| `NewOrganization(nameid string) *DXOrganization` | Creates and registers an organization. |
| `GetValidOrganizationAndApplication(organizationNameId, applicationNameid string) (*DXOrganization, utils.JSON, error)` | Returns org and app config, error if either not found. |

### Functions

| Function | Description |
|---|---|
| `GenerateAccessToken(hmacSecret string) (string, error)` | Generates a signed JWT access token using the given HMAC secret. |
| `GenerateAPIKey(hmacSecret string) (string, error)` | Generates an HMAC-SHA512 API key. |

### Variables

| Identifier | Description |
|---|---|
| `OrganizationManager` | `var DXOrganizationsManager` — Global instance. |

---

## `assets`

**Import:** `github.com/donnyhardyanto/dxlib/assets`

Embedded static assets (Go embed).

| Variable | Description |
|---|---|
| `CaptchaFontBytes` | `var []byte` — TTF font embedded for CAPTCHA image generation. Used by `captcha.NewCaptcha()`. |

---

## `testing`

**Import:** `github.com/donnyhardyanto/dxlib/testing`

HTTP test helpers for integration tests. Not for production code.

### Functions

| Function | Description |
|---|---|
| `DoHTTPClientTest(t, mustSuccess, testName, method, url, contentType string, body []byte) *http.Response` | Makes HTTP request. Fails test if `mustSuccess=true` and status >= 400. |
| `ResponseBodyToJSON(t, r *http.Response) (utils.JSON, error)` | Parses HTTP response body as JSON. |
| `Style0HTTPClientTest(t, mustSuccess, testName, method, url, contentType string, body []byte) utils.JSON` | HTTP test — response has no `code` field. |
| `Style1HTTPClientTest(t, mustSuccess, testName, method, url, contentType string, body []byte) utils.JSON` | HTTP test — response has a `code` field. |
| `THTTPClient(t, mustStatusCode int, method, url, contentType, body string) string` | Simple HTTP test returning response body string. |

### Variables

| Identifier | Description |
|---|---|
| `Counter` | `var int` — Incrementing test counter for generating unique test data. |
