# Changelog

Every dxlib release, newest first, one section per tag. A change that breaks a consumer's build or changes what a
running consumer does is marked **BREAKING**. How to move a consumer across those changes is in
[MIGRATION.md](MIGRATION.md).

## Coverage and sources

- **Covered: v1.3.0 to v1.142.0** (all 182 tags, including the v1.27.2 to v1.27.12
  maintenance tags), plus `## Unreleased` for everything on `main` since v1.142.0.
- **Order**: tags are ordered by the date of the commit they point to, and tags on the same commit or the same day
  by version number. Up to v1.93.1 every tag is lightweight, so the commit date is the only date it carries; from
  v1.94.0 most tags are annotated, and their commit date is used too (the tag date differs only for v1.94.0, tagged
  a day after its commit). Every tag name in the repository has the form `vMAJOR.MINOR.PATCH`, with `-dev` on three
  pre-releases (v1.45.0-dev, v1.46.0-dev, v1.47.0-dev); no tag named `1.1.0` or `v.1.77.0` exists, locally or on
  GitHub (`git ls-remote --tags origin`: 177 tags). Version numbers skipped: v1.27.1, v1.83.0 to v1.89.0 and
  v1.92.1 were never tagged. The v1.27.2 to v1.27.12 tags branch from v1.27.0 but were made on 2025-06-19, after
  v1.71.0, so they sit between v1.71.0 and v1.72.0 here; they never join the main line.
- **Sources, for every tag**, in this order:
  1. The tag message. Lightweight tags (all up to v1.93.1, and v1.100.0, v1.100.1) carry the commit subject; those
     were read, and none states a consumer-facing warning. The annotated messages from v1.94.0 on are quoted or
     summarised in their sections.
  2. The GitHub release notes (`gh release view <tag> -R donnyhardyanto/dxlib`). Up to v1.102.0 only v1.6.0, v1.9.0,
     v1.11.0, v1.74.0 (a compare link) and v1.80.1 ("Security fix") have a body, and v1.3.0 has no release. GitHub
     releases exist from v1.115.1; the bodies of v1.116.0 to v1.137.0 are commit lists, and v1.103.0 to v1.115.0 and
     v1.120.0 have no release.
  3. README.md, "Behaviour changes" and "Deprecations and migrations": they start at v1.136.0 and are the source of
     the v1.136.0, v1.137.0 and v1.138.0 sections.
  4. BUG_HISTORY.md: one entry reaches back into the early range (BUG-096, from v1.32.0); the `BUG-NNN` entries of
     the v1.137.0 audit are named in that section.
  5. The exported API of each tag, read from the tag's own tree and compared with the tag before it (functions and
     methods with their parameter and result types, struct fields, interface methods, constants, variables,
     packages), plus the code of each behaviour change named below. For v1.66.0 to v1.73.0, `gofmt -e` of every Go
     file, since some packages of those tags do not parse.
- A section that says "no breaking change recorded" lists what was checked. "Same commit as vX" means the two tags
  point at one commit, so nothing changed.

## Unreleased

Everything on `main` since v1.142.0; the next release is planned as v1.142.1 (1.142.1-dev until then). The release
that follows turns this heading into its own version heading.

- No change recorded yet.

## v1.142.0 (2027-01-02)

Everything since v1.141.0.

- Added (secure_memory, security): `DXSecureMemoryManager.Use(key, fn)` and `SecureValue.Use(fn)` call `fn` with the
  plain secret in a locked, read-only buffer of its own, which is wiped when `fn` returns, returns an error or panics.
  `Get`, `MustGet` and `Resolve` still return a copy in normal memory that nobody wipes. The manager is not locked
  while `fn` runs. The rules for `fn` are in LIBRARY.md, `secure_memory`.
- **BREAKING** (behaviour, security): `secure_memory` `Get` of a secret stored with `Store` or `StoreFromVault` returns
  the error `SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED:<key>` after `memguard.Purge`, which memguard also runs before a
  panic of its own. `MustGet` then ends the process. Before, both returned empty data and no error, so a program could
  send an empty secret. A secret stored empty still reads back as empty (BUG-160).
- **BREAKING** (behaviour, security): `secure_memory` `Get` of a secret stored with `StoreEnclave`,
  `StoreEnclaveFromVault` or `Secure` returns the same error when memguard purges between the decryption and the read,
  and so do `SecureValue.Resolve` and `GetString` of `configuration`. Before, that moment gave empty data and no error.
  `Use` returns the error too and does not call `fn` when the purge comes before `fn` starts (BUG-162).
- **BREAKING** (behaviour, security): `secure_memory` `Get` of a secret stored with `Store` or `StoreFromVault` returns
  the same error when memguard purges while it copies the secret. Before, that moment could give a secret of which a
  part was zero bytes, and no error (BUG-163).
- **BREAKING** (behaviour, security): a purge of memguard while `Get`, `Use` or `SecureValue.Resolve` decrypts a secret
  stored with `StoreEnclave`, `StoreEnclaveFromVault` or `Secure` gives the error
  `SECURE_MEMORY_ENCLAVE_OPEN_ERROR:<key>` with the cause. Before, memguard panicked, or the program ended with
  `fatal error: fault`, which a recover does not stop. Any other panic of memguard in the decryption is this error
  too (BUG-164).
- **BREAKING** (behaviour): when the process has too little locked memory left (`ulimit -l`), `secure_memory` `Get` and
  `Use` of a secret stored with `StoreEnclave`, `StoreEnclaveFromVault` or `Secure`, `SecureValue.Resolve` and
  `StoreEnclave` return the error `SECURE_MEMORY_NOT_ENOUGH_LOCKED_MEMORY:<key>`, and the stored secrets stay. `Use` of a
  secret stored with `Store` returns it too. `MustGet` and `Secure` end the process with it. Before, such a call could
  wait for ever, and `app.Stop()` with it, or memguard destroyed every secret. A read or a store of an Enclave now needs
  4 free pages, and a read the pages of the data too; before, fewer could be enough. These calls now run one after
  another. `Get` of a secret stored with `Store` can return `SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED:<key>` while `Store`
  replaces it at the limit, and `Use` of it when the key is deleted at that moment. LIBRARY.md, `secure_memory`,
  has the numbers and the wait that stays possible (BUG-171).
- **BREAKING** (behaviour, security): with OpenTelemetry on, the span of a failed `redis` call has no key and no value in
  its status. The text is now `redis <operation>: <reason>`, for example `redis GETEX: ERR unknown command (error of the
  server)`. Before, it was the text of the returned error, with the key of the session or token in it. The returned error
  does not change (BUG-165).
- **BREAKING** (behaviour, security): with OpenTelemetry on, the span of a failed database call has the error code in its
  status, not the text of the error: `database <operation>: <reason>`, for example `database INSERT: MariaDB error 1062,
  SQLSTATE 23000 (its text is left out, it can hold a value)`. Before, it was the text of the returned error, with the
  SQL text and the value that the server quotes. The returned error does not change (BUG-166).
- **BREAKING** (behaviour, security): the attribute `db.statement` of each database span, also of a call that succeeds,
  has `?` in place of each text and number of the SQL text, and no comments. It ends with `[the rest is left out]` where
  the SQL text cannot be read without doubt, after `IDENTIFIED BY`, and on SQL Server after the name of a procedure that
  is called or created. One `?` stands for the value of a setting, also when it is a word: `SET x ?`. On SQL Server a
  name in double quotes is `?`; a name in `[...]` stays. `db.sql.table` is read from that masked text (BUG-166).
- Added (databases): `db.DbOtelStartForDriver(ctx, driverName, spanName, query, callerSkip)`, which is `DbOtelStart` for
  a known engine. `DbOtelStart` keeps its signature, but it does not know the engine, so it cuts the statement in the
  span at the first character that the engines read differently, also at the `$1` of PostgreSQL, and after a first word
  that can be the name of a procedure, and writes `?` for a name in double quotes (BUG-166).
- **BREAKING** (behaviour, security): with OpenTelemetry on, the span of a failed `UploadStream` or `DownloadStream` of
  `object_storage` does not have the path of the object in its status. The text is now `object_storage <operation>:
  <reason>`, for example `object_storage PutObject: S3 PutObject: HTTP 403 AccessDenied`. Before, it was the text of the
  error, with the bucket and the path in it. The returned error does not change (BUG-167).
- **BREAKING** (behaviour): with OpenTelemetry on, `db.system` and `peer.service` of each database span, and `db.system`
  of the metrics `db.client.operation.duration` and `db.client.operation.count`, name the engine: `postgresql`,
  `mariadb`, `mssql` or `oracle`, and `other_sql` when the engine is not known, which is so for `db.DbOtelStart`. Before,
  each engine was `postgresql` (BUG-168).
- **BREAKING** (behaviour, security): with OpenTelemetry on, no span of a request to an `api` has the path of the request.
  `http.url` of the span `routeHandler|<uri>` is the URI of the endpoint as it was registered, for example
  `/files/{name}`, and `url.path` of the span around the server is `[the path is left out]` for each request, also for one
  that no endpoint takes. Before, both were the path, with an object name or an id in it. For a `CONNECT` request, the
  name of the span around the server is `CONNECT`, and the `http.server.*` metrics of `otelhttp` have no `http.route`.
  Before, both had the route, or the path when the mux redirected the request to the final slash (BUG-169).
- **BREAKING** (behaviour, security): with OpenTelemetry on, the span of `HTTPClient` and `HTTPClientReadAll` of
  `utils/http/client` has only the scheme and the host in `http.url`, and the status of a failed call is `http client
  <method>: <reason>`. Before, `http.url` had the path and the names of the parameters, and the status was the text of
  the error, with the URL in it. The returned error and the log do not change (BUG-169).
- **BREAKING** (behaviour, security): with OpenTelemetry on, the status of the span of a failed read of
  `vault.DXHashicorpVault` is `vault READ: <reason>`, for example `vault READ: HTTP 403 (the text of the server is left
  out)`. Before, it was the text of the error, with the URL and what the server wrote. The returned error does not change
  (BUG-170).
- **BREAKING** (behaviour, security): with `cors-allowed-origins` (`DXAPI.CORSAllowedOrigins`) set to a list, a
  WebSocket endpoint of `api` refuses a page of a website that is not in the list and not of the same host as the
  service: a plain 403 before any middleware of the endpoint, and the warning `WEBSOCKET_ORIGIN_REFUSED` with the
  website. Before, a page of any website could open it. A call without an `Origin` header (a program) goes on. With
  the list empty or `*` every website is accepted as before, and the start of an API with a WebSocket endpoint logs
  `WEBSOCKET_ORIGIN_NOT_CHECKED` once (BUG-158).
- **BREAKING** (behaviour, security): `DXAPI.ApplyConfigurations` stops the process when `cors-allowed-origins` is
  written as anything but a text (a JSON array, an object, a number, a bool, `null`). The message `CORS_CONFIG_ERROR`
  names the configuration, the API, the key and the type. Before, the value was dropped without a message, the list
  stayed as the program set it, and an empty list allows every website (BUG-159).
- **BREAKING** (behaviour, security): `DXAPI.ApplyConfigurations` stops the process when one of these settings is in the
  configuration and cannot be read: `enable-browser-security-headers`, `problem-details`, `omit-server-error-cause`,
  `echo-raw-request`, `writetimeout-sec`, `readtimeout-sec`, `problem-type-base-uri`. The message `API_CONFIG_ERROR`
  names the configuration, the API, the key and the type. Before, the default was used without a message, so the
  security headers stayed off. The forms that were read before (`true`, `"true"`, `1`) are still read (BUG-161).
- **BREAKING** (behaviour, security): on an endpoint of `api` of type `EndToEndEncryptionV2`, `V3` or `V4`, an answer that
  cannot be encrypted, or whose pack hook is not set, is the answer of the request. No later answer and no
  handler follows it, and the audit log gets the real status, 400 or 422. Before, the handler ran for a caller that a
  middleware had refused, and the audit log got 0 or 200. The caller gets the same status as before (BUG-172).
- **BREAKING** (behaviour, security): `api` masks a password, PIN, OTP, token or key by its field name in the places that
  still wrote it: each refusal of a parameter, the Debug lines and the errors of an outbound call (`HTTPClientDo`,
  `HTTPClientDoBodyAsJSONString`, `HTTPClient`, `HTTPClient2`, `ProxyHTTPAPIClient`), and the dump of a request whose JSON
  body is a text outside an object. The Debug lines of an outbound call have only the size and type of a body that is
  not JSON or a form, for example XML. In the URL of an outbound call the password of the user part is masked, and a user
  part without a password is masked whole. The error of a URL that does not parse names the reason without the part of
  the URL that Go quotes, and so does the text for a query or a form that does not parse. Not masked: a password or a
  token with a `/`, `?` or `#` that is not escaped, when the URL still parses and has a host, with a part of the secret
  as the port, the host, the path or the query. The warning `TLS_CLIENT_HANDSHAKE_FAILED` masks a user part without a
  password too. The handler, the called service and the status codes see no change (BUG-173).
- **BREAKING** (behaviour): a WebSocket endpoint of `api` logs and answers an error of a middleware (400) or of `OnExecute`
  (500) as an HTTP endpoint does; a `*DXAPIError` and a domain error keep their own status. Before, the caller got an
  empty 200 and the log had no line. The middlewares find the headers of the request in `EffectiveRequestHeader`, which
  was empty, so a session check that reads `Authorization` there now accepts a good session. The audit log gets 101 for
  an opened WebSocket and the real status for a failed handshake, in place of 0 (BUG-174).
- Fixed (behaviour): `api` closes a WebSocket connection when a handler of its endpoint panics. Before, the panic was
  recovered and the connection stayed open with nobody who read it (BUG-175).
- Fixed (behaviour): `WSBroadcast` and `WSClients` work on the endpoint that `NewWSEndPoint`, `NewEndPoint`,
  `FindEndPoint` or `FindEndPointByURI` returns. Before, each copy of an endpoint had its own set of clients, so a
  broadcast from outside a handler reached nobody and returned 0 (BUG-176).
- Fixed (behaviour): `GetParameterValueAsString`, `GetParameterValueAsNullableString`, `GetParameterValueAsNullableInt64`
  and `GetParameterValueAsBool` with a default return the error of a mandatory parameter without a value. Before, the
  caller got 422 and the handler got no error. Only a service that makes entries in `ParameterValues` itself is affected.
  The message of a default of the wrong type shows that default (BUG-177).
- Fixed (security, behaviour): `WriteResponseAsJSON` answers 500 with the reason, and logs an error, when the body holds a
  value that JSON does not have (NaN, an infinity). Before, the caller got an empty 200, and a middleware that refused a
  request with such a body let the handler run (BUG-178).
- Fixed (behaviour): a request whose handler panicked has status 500 and the text of the panic in the `route_end` line, and
  status 500 in the trace and in the metric `http.server.request.count`. Before, the status there was 0. The answer to
  the caller is the same (BUG-179).
- Fixed: `api` logs an error of `OnAuditLogStart`, `OnAuditLogUserIdentified` and `OnAuditLogEnd`, and a failed shutdown of
  an API. Before, these errors left no line in the log. No request is refused for them, as before (BUG-180).
- Fixed (security, behaviour): `api` deletes the temporary files of a multipart request when the request ends, also when
  OpenTelemetry, New Relic or an `OuterMiddleware` handed on a copy of the request. Before, the files stayed on the
  disk in that case (BUG-181).
- Fixed (behaviour): a number in a `map-string-string` parameter becomes a text with all its digits. Before, a number from
  1000000 up got an exponent: 12345678 became `1.2345678e+07` (BUG-182).
- Added: the setting `shutdown-timeout-sec` of an API (`DXAPI.ShutdownTimeoutSec`), the seconds that a stop waits for the
  requests that still run. Without it a stop signal does not wait, as before. A value in the configuration that is
  not a whole number, or that is below 0, stops the start with `API_CONFIG_ERROR` (BUG-183).
- Fixed (behaviour): `ModelDBTable.SelectOne` and `SelectMany` give each value under the name of its own column when fields
  have the same `Order`. Before, the names could be mixed at random. `CreateDDL` writes such columns in the order of
  their names, before in a random order (BUG-184).
- Fixed (behaviour): the error of a failed `Select` or `BaseSelect` is a `DBOperationError` ("DB_SELECT_ERROR table=...
  data=where={...}"), which masks the values of sensitive names and which `api` keeps out of its answers. The error of a
  failed `RawCount` holds the names of the arguments. Before, both held every value as it is (BUG-185).
- **BREAKING** (behaviour): a delete builder with no condition is refused with `DELETE without WHERE clause is not allowed`
  and the name of the table: `DeleteWithDeleteQueryBuilder2`, `TxDeleteWithDeleteQueryBuilder2`, and `DeleteWithBuilder`,
  `TxDeleteWithBuilder` and their `Auto` forms in `tables`. Before, it deleted every row. `ModelDBTable.Delete` refuses
  an empty `where` in the same way (BUG-186).
- **BREAKING** (behaviour): `VaultMapString` gives the error `vault key <name> not found at path <path>` for a placeholder
  whose key is not in Vault. Before, the placeholder stayed in the text, or the value of a shorter key was put in with
  the rest of the name behind it. That still happens for a missing key with `-` or `.` in its name (BUG-187).
- **BREAKING** (behaviour): on a table with no `FilterableFieldNames`, the filter operators `gt`, `gte`, `lt`, `lte`, `between`,
  `like_any`, `is_null`, `not_null`, `not_empty` and `not_null_and_not_empty` refuse a column that no list of the table names,
  with `SHOULD_NOT_HAPPEN:INVALID_FIELD_NAME_IN_TABLE:<table>:<column>`, as `eq` does. Before, they were accepted on every
  column (BUG-188).
- **BREAKING** (behaviour): `DXConfiguration.FilterSensitiveData` masks in maps and lists of every type, also in a YAML map with
  number keys. It returns such a map as `map[string]any`, and a list of maps or lists as `[]any`, in place of the typed one.
  Before, a password in them was in the start-up log (BUG-189).
- Fixed (security): `NewIfNotExistConfiguration` adds the `sensitiveDataKey` of the caller to a configuration that exists
  already. Before, they had no effect, and the values were in the start-up log (BUG-190).
- **BREAKING** (behaviour): after a lost connection, `DXDatabase.Connect` closes the pool that it replaces, and callers at the
  same time share one attempt and its result. Before, each opened a pool and the others stayed open. A failed attempt
  keeps the pool of before in `Connection` and `PgxPool`; before, both were nil. `Disconnect` closes the pool also after a
  failed ping. `db.IsConnectionError` is true for `sql: database is closed` and `closed pool` (BUG-191).
- Fixed: with `OTEL_EXPORTER_OTLP_ENDPOINT` set and `SetupOpenTelemetry` not called, a program that uses `databases`, `redis`,
  `api`, `vault`, `object_storage` or `utils/http/client` no longer panics at its first call. The metric handles of `otel`
  exist from the start of the program (BUG-192).
- **BREAKING** (behaviour): an empty list gives no rows (`1=0`) in `InInt64`, `InStrings` and `ArrayContainsAnyInt64` of
  `TableSelectQueryBuilder`, in `InInt64`, `InStrings` and `OrInStrings` of `ConditionGroup`, and in the filter operator `in`.
  Before, they added no condition, so every row came back. A plain empty list in `filter_key_values` still means no
  filter (BUG-193).
- Fixed: the filter operator `not_in`, and `NotIn` of the query builder, accept the list of a request (`[]any`, `[]float64`)
  that `in` accepts: only texts, only whole numbers or only booleans. Before, every such list gave
  `NOT_IN_REQUIRES_INT64_OR_STRING_ARRAY`. For a list that is refused, this error now names the column, the position and the kind
  of the value (BUG-194, BUG-230).
- **BREAKING** (behaviour): a list in `filter_key_values`, plain or with the operator `in`, that holds a fraction, a number past
  2^53 - 1, a null, an object, a list, or values of different kinds is refused with `FILTER_VALUE_NOT_SUPPORTED`. The filter of an
  array column refuses a fraction and a number past 2^53 - 1 with `ARRAY_FILTER_VALUE_NOT_WHOLE`. Before, a fraction was cut, a
  value of another kind was left out, and a null became the text `<nil>` (BUG-195).
- **BREAKING** (behaviour, security): `DXTable.DoUpdateWithValidation`, and `RequestEditWithValidation` and
  `RequestEditByUidWithValidation` of `DXTable`, answer the row of the view (`ListViewNameId`), as a read does. Before, they
  answered every column of the table (BUG-196).
- **BREAKING** (behaviour, security): a select on a table with encrypted columns refuses a join text that it cannot read in full,
  for example one with `AND`, `WHERE` or `LEFT OUTER JOIN`, with `INVALID_JOIN_SYNTAX`, and a join that is not nil, a string or
  `[]builder.JoinDef` with `JOIN_TYPE_NOT_SUPPORTED`. Before, the unread part was left out with no error, so the result could
  hold more rows (BUG-197).
- **BREAKING** (behaviour, security, stored data): `DoInsert`, the `DoCreate` functions and `DoUpdateWithValidation` of `DXRawTable`,
  `DXTable` and `DXTableAuditOnly`, and the request handlers over them, encrypt the columns of `EncryptionColumnDefs`, as
  `DoUpdate` does. Before, they sent the value as plain text under its data name (BUG-198).
- **BREAKING** (behaviour, security): `utils.MaskForLog` and `utils.MaskForAnswer` mask the fields in a struct, a pointer, a
  `json.RawMessage`, a map with keys that are not strings and a type with its own `MarshalJSON`. Such a value comes back as a
  map or a slice, and as `********` when it cannot be written as JSON. Before, it was left as it was (BUG-199).
- `utils/json` `PrettyPrint` no longer writes the data to the standard output when it cannot be marshalled, and the error of
  `GetBool` names the key and the type in place of the value (BUG-199).
- **BREAKING** (behaviour, security): `databases.DXDatabaseTx.TxSetSessionKey` and `TxSetSessionKeyFromSecureMemory`, and so every
  statement of `databases` and `tables` with encrypted columns, refuse an empty key or salt with
  `TX_SET_SESSION_KEY_VALUE_IS_EMPTY`. Before, they wrote a warning and set the empty value. An empty value given with
  `ModelDBKeySourceRaw` is still set (BUG-200).
- **BREAKING** (behaviour, security): `utils/crypto/datablock.UnpackLVPayload` refuses an envelope whose time is more than
  `PayloadUnpackTTL` (5 minutes) ahead of the clock of the reader, with `TIME_IN_THE_FUTURE`. Before, any time in the future was
  accepted (BUG-201).
- **BREAKING** (behaviour): the selects of `databases/db`, `databases` and `tables` lock the rows for a `forUpdatePart` with the text
  `FOR UPDATE`, as they do for `true`, and refuse any other value but `nil`, `false` and `""` with `FOR_UPDATE_NOT_SUPPORTED`.
  Before, a text was left out with no error. The select of a table with encrypted columns does not change (BUG-202).
- Fixed: `tables.DXRawTable.TxSelectWithBuilderAuto` no longer panics as the first call on a table with encrypted columns, and a
  select of `databases/db` with a join that is not nil or a string is the error `JOIN_TYPE_NOT_SUPPORTED`, not a panic (BUG-203).
- **BREAKING** (behaviour): `DoInsert`, `DoCreateWithValidation`, `DoCreateReturnUidWithValidation`, `DoUpdate`,
  `DoUpdateWithValidation` and the hard deletes of `tables` return `ErrInsertRefused` when the database refuses the write for a value
  of the client: 409 `ERROR_DB_DUPLICATE_KEY` for a duplicate key, 422 `ERROR_DB_CONSTRAINT_VIOLATION` for another constraint, as
  `DoCreate` does. Before, the route handler answered 500 (BUG-204).
- **BREAKING** (behaviour): `DoUpdate`, `DoUpdateWithValidation`, `RequestHardDelete` and `RequestHardDeleteByUid` of
  `tables.DXRawTable` and `DXTableAuditOnly`, `DXRawTable.DoDelete` and `DXTableAuditOnly.RequestEditByUid` answer 404
  `RECORD_NOT_FOUND` for a row that is not there. Before, the route handler answered 500 (BUG-205).
- **BREAKING** (behaviour): the list and download handlers of `tables` answer 422 `LIST_REQUEST_NOT_ACCEPTED` (the new constant
  `tables.ListRequestRefusedCode`) for a `filter_key_values`, `search_columns` or `order_by` that the table refuses, and
  `DXRawTable.DoApplyRequestSearchFilter` returns that `api.DXAPIError`. Before, the route handler answered 500 (BUG-206).
- **BREAKING** (behaviour, security): the check of `ValidationUniqueFieldNameGroups` in `tables` finds the value of an encrypted column
  by its `HashFieldName`. A group with an encrypted column that has no `HashFieldName` is refused with
  `UNIQUE_GROUP_NEEDS_HASH_FIELD_NAME`. Before, the check searched a column that the encrypted write does not fill, so it
  accepted a duplicate, or failed when that column was not there (BUG-228).
- Fixed: the encrypted inserts and updates of `tables` and `databases` with a hash salt work on PostgreSQL. Before, each one failed
  with `could not determine data type of parameter` (BUG-229).
- Fixed (security): `golang.org/x/net` (indirect) v0.62.0 to v0.64.0 for GO-2026-7051, excessive CPU consumption in
  IDNA processing, which `utils/http/client` reaches through `http.Client.Do`, and GO-2026-7052, which dxlib does not
  call. v0.64.0 requires `golang.org/x/crypto` v0.60.0, `golang.org/x/sync` v0.25.0, `golang.org/x/sys` v0.50.0 and
  `golang.org/x/text` v0.44.0, so these move with it. No API change; the `go` directive stays at 1.27.3. The Go standard
  library has the same two advisories, fixed in Go 1.26.12 and 1.27.5: build with one of these or later.
- Fixed (security): OpenTelemetry v1.47.0 to v1.48.0, for three advisories in the two exporters that `otel` starts,
  `otlptracehttp` and `otlpmetrichttp`. GHSA-49pp-h3pg-v763: a request with a header that is not valid UTF-8 made the
  exporter drop the spans of other requests in the same batch. GHSA-fjhj-hvgg-j937: a `Retry-After` of the collector
  that is too large blocked the export. GHSA-g3pw-h497-xqr9: a malformed `OTEL_EXPORTER_OTLP_HEADERS` put a part of its
  value in the log. The `go` directive stays at 1.27.3. New indirect modules: `github.com/cenkalti/backoff/v7` (in place
  of v5), `go.opentelemetry.io/proto/slim/otlp` and `github.com/rogpeppe/go-internal`; `google.golang.org/grpc` moves
  to v1.85.0. osv-scanner still reports GHSA-fjhj-hvgg-j937 for the indirect module `otlptrace` v1.48.0, also in the
  project of a consumer: the OSV entry has no fixed version for that module. The advisory on GitHub limits it to versions
  below 1.3.0, and v1.48.0 of it has no retry code. It is recorded as accepted, with a review date of 2027-03-30
  (README.md, "Accepted findings").
- **BREAKING** (behaviour, security): with OpenTelemetry on, the scheme of `OTEL_EXPORTER_OTLP_ENDPOINT` decides between
  TLS and plain text, also when `OTEL_EXPORTER_OTLP_INSECURE` says the opposite. Before, `OTEL_EXPORTER_OTLP_INSECURE`
  won: `https://` with `true` sent plain text, and `http://` with `false` used TLS. The same holds for the `TRACES` and
  `METRICS` forms of both variables, in each combination. It comes with OpenTelemetry v1.48.0.
- **BREAKING** (behaviour): with OpenTelemetry on, `ShutdownOpenTelemetry` waits up to 5 seconds when nothing listens at
  the address of the collector and a span waits to be sent. Before, it ended at once. The trace exporter of
  OpenTelemetry v1.48.0 tries again after a refused or broken connection; before, it did not.
- Fixed (behaviour): `ShutdownOpenTelemetry` stops traces and metrics at the same time, so the last metrics are sent also
  when the trace collector does not answer. Before, the traces came first and could use the whole limit of 5 seconds, for
  example when their collector answered 503. The limit stays 5 seconds for both together (BUG-231).
- **BREAKING** (behaviour): the environment variable `OTEL_GO_X_CARDINALITY_LIMIT` has no effect any more; OpenTelemetry
  v1.48.0 does not read it. The limit is the default of OpenTelemetry, 2000 attribute sets for each instrument.
- **BREAKING** (behaviour, security): `api.RedactErrorText`, and with it the cause in each error answer of `api`, masks the
  whole password of a URL when it has a `/` or an `@` in it, when the user name is empty (`redis://:password@host`) and
  when the user name has an `@`. Before, a part of such a password or the whole of it stayed. The error of Go for a URL
  that does not parse loses all the text after the first `:` and the part of the URL in its reason: `parse
  "http://ana:***REDACTED***": invalid port after host`, and `http://host:8080/%zz` loses its port and path. In other texts
  a URL with a port loses them when an `@` comes before the next white space, or, when a double quote is right before
  the URL, before its closing quote. A few kinds of password text stay: BUG_HISTORY.md, "What stays" of BUG-233.
- **BREAKING** (behaviour, security): `DXTable.DoUpdateWithValidation`, `RequestEditWithValidation` and
  `RequestEditByUidWithValidation` stop with an error (500 through the route handler) when `is_deleted` of the row is a
  text or bytes: a text column (`CHAR(1)`), a `DECIMAL` of MariaDB or SQL Server, a `BIT(1)` of MariaDB. Before, such a
  value counted as not deleted. A number, as MariaDB and Oracle give it, is now read: each number but 0 is a deleted row
  and gives 404. Before, a number also counted as not deleted. The statement that reads the row already left out a
  deleted row, so this is the second check (BUG-234).
- Fixed (behaviour): `NotDeleted` of `TableSelectQueryBuilder`, `TableUpdateQueryBuilder` and `TableDeleteQueryBuilder` writes
  `is_deleted = 0` on Oracle. Before, it wrote `is_deleted = false`, which Oracle 21c refuses with `ORA-00904` (BUG-235).
- Changed: GO-2026-5932 (`golang.org/x/crypto/openpgp`) is no longer recorded as accepted, since `golang.org/x/crypto`
  v0.60.0 does not have that package and no scanner reports the advisory for it.

## v1.141.0 (2026-12-09)

Everything since v1.140.0.

- Added (api, security): `DXAPI.OuterMiddleware func(next http.Handler) http.Handler`. When set before the API starts,
  the server's handler is `OuterMiddleware(mux)`, so a guard that refuses by client address or Host name sees every
  request net/http hands to the server's handler before dxlib or the ServeMux answers it: the 200 dxlib's CORS
  middleware gives every OPTIONS request, the ServeMux's redirects (`/ui` with `/ui/` registered, `//x`, `/a/../b`)
  and 404, and `OPTIONS *`, which net/http then hands to the guard instead of answering 200 itself
  (`http.Server.DisableGeneralOptionsHandler`). What net/http refuses before any handler (a failed TLS handshake, an
  unparsable request, HTTP/1.1 without Host, headers too large) still does not reach the guard. A guard that returns a nil
  handler makes `StartAndWait` fail with `OUTER_MIDDLEWARE_RETURNED_NIL`. With the field nil (the default) nothing
  changes (BUG-157).

## v1.140.0 (2026-12-07)

Everything since v1.139.0.

- **BREAKING** (behaviour, Oracle): `databases.DXDatabaseTx.SelectWithEncryption` and `SelectOneWithEncryption`
  return each row with lower-case keys on Oracle (`id`, `name`), as the queries of `databases/db` do, so the
  decrypted value is found under its alias. Before, the keys were Oracle's upper-case names (`ID`, `NAME`) and
  `row["name"]` was nil. The other engines keep the keys the driver gives (BUG-154).
- Fixed (behaviour, Oracle and SQL Server): the same selects write a limit in the engine's own form (`offset 0 rows
  fetch next n rows only`; on SQL Server after `order by (select null)` when the caller gives no order). Before, they
  wrote ` LIMIT n` for every engine: `SelectOneWithEncryption`, and `SelectWithEncryption` with a limit, failed on
  Oracle with `ORA-03049` and could not run on SQL Server. PostgreSQL and MariaDB get ` limit n offset 0`, the same
  rows (BUG-155).
- Changed (behaviour, Oracle): `DXDatabaseTx.InsertWithEncryption` and `UpdateWithEncryption` of `databases` with
  RETURNING field names are refused on Oracle before anything is sent
  (`ENCRYPTED_INSERT_RETURNING_NOT_SUPPORTED_ON_ORACLE`, `ENCRYPTED_UPDATE_RETURNING_NOT_SUPPORTED_ON_ORACLE`, with
  the table and the engine); before, the statement went to the driver and failed with `incorrect array type`.
  Without RETURNING fields, and on other engines, nothing changes (BUG-156).

## v1.139.0 (2026-12-07)

Everything since v1.138.0.

- **BREAKING** (stored data, Oracle): encrypted columns of `databases/models` hold real ciphertext (AES-256-CBC with
  an HMAC-SHA256 tag) through the new PL/SQL package `DXLIB_CRYPTO` (`models.OracleCryptoSetupStatements`,
  `OracleCryptoSetupDDL`, `InstallOracleCrypto`), which needs a one-time setup and grants. Rows written before hold
  the plain bytes; a model view over them fails with `ORA-20145` until `ModelDBTable.EncryptOraclePlainRows` has
  encrypted them, once. Key source Config on Oracle is bound; the session settings and the views use a context
  bound to `DXLIB_CRYPTO`, local to each session (BUG-144). Setup, order of steps and the rehash: README.md, "Behaviour changes", "Next release after v1.138.0", and MIGRATION.md, "v1.139.0".
- Changed (Oracle): every `SYS_CONTEXT` read of a session key or setting gives the length 4000
  (`db.OracleSessionKeyExpression`, `db.SessionKeyExpression` and the `databases/models` session
  SQL), so `GetSessionConfig` and `BuildGetSessionConfigSQL` return a value longer than
  256 bytes whole; before, Oracle cut it at 256 bytes (BUG-144).
- Changed (behaviour, SQL Server): key source `DbSessionCurrentSetting` of `databases/models` reads the session key
  and salt as `CAST(SESSION_CONTEXT(N'<setting>') AS NVARCHAR(MAX))`, the form `databases` and `databases/db` write
  (BUG-148). Before, `Insert` and `Update` with this key source failed on SQL Server with error 8116 (key) or 257
  (salt). Before each `Insert` and `Update` that reads a session setting, the model now reads that setting on the
  same executor and refuses the statement with `MODEL_ENCRYPTION_KEY_NOT_SET` when the session holds no value:
  `ENCRYPTBYPASSPHRASE` would store NULL, and `CONCAT` would store the hash without its salt (BUG-149). Nothing
  stored changes: no row could be written with this key source on SQL Server before.
- Fixed (behaviour, Oracle): `databases.DXDatabaseTx.TxSetSessionKey` and `TxSetSessionKeyFromSecureMemory` set the
  key through `DXLIB_CRYPTO.SET_CONTEXT_VALUE`, the package the context is bound to. Before, they ran an anonymous
  `DBMS_SESSION.SET_CONTEXT` block and always failed with `ORA-01031`. They now need the package `DXLIB_CRYPTO`, its
  context and the `EXECUTE` grant (`models.OracleCryptoSetupStatements`). For key source Raw, the log lines of
  `TxSetSessionKey` no longer print the source value, which is the key (BUG-150).
- **BREAKING** (stored data, Oracle): the encrypted statements of `databases` (`InsertWithEncryption`,
  `UpdateWithEncryption`, `SelectWithEncryption`) and `db.DecryptExpression` encrypt and decrypt through
  `DXLIB_CRYPTO`, the package and format of `databases/models`, with the key read from the session. Before, they
  stored `UTL_RAW.CAST_TO_RAW(value)`, the plain value, and never read the key. Rows written before hold the plain
  bytes; a read over them fails with `ORA-20145` until the new one-time step `DXDatabaseTx.TxEncryptOraclePlainRows`
  (or `models.EncryptOraclePlainColumns`) has encrypted them, once. Needs the package, its context and the grants of
  BUG-144 (BUG-151).
- **BREAKING** (stored data, Oracle): the encrypted inserts and updates of `tables` (`InsertWithEncryption`,
  `InsertWithEncryptionReturningId`, `UpdateWithEncryption`, `UpdateByIdWithEncryption` and their `Tx` forms, on
  `DXRawTable` and `DXTable`) write `DXLIB_CRYPTO.ENCRYPT(value, key)` with the key read from the session. Before,
  they stored `UTL_RAW.CAST_TO_RAW(value)`, the plain value, and never read the key. Their encrypted selects read
  through `db.DecryptExpression`, which decrypts since BUG-151. Rows written before hold the plain bytes and are
  encrypted once by `DXDatabaseTx.TxEncryptOraclePlainRows`, as for BUG-151 (BUG-153).
- **BREAKING** (behaviour): five switches that did nothing for a value they did not know now return an error that
  names the value and the allowed values (BUG-002). `login_system.LoginSystem.Start` refuses an unknown `Storage`
  (it returned nil and started nothing); `LoginSystemManager.GetOrCreate` returns nil, logs why and stores nothing for
  an unknown `DefaultStorage` (it panicked), and `InstanceRegister` returns the error; `InstanceRegister` and
  `InstanceRegisterWithTTL` refuse an unknown `Type` before writing (the session was stored and no older session
  was kicked). The `tables` list filter on an array-of-int64 column refuses a value or list item that is not a number
  with `ARRAY_FILTER_VALUE_TYPE_NOT_SUPPORTED` (the filter was dropped, so every row was answered). `redis`
  `sentinel_addresses` that is not a string or a list of strings fails the configuration with
  `SENTINEL_ADDRESSES_WRONG_TYPE` (it was read as no sentinel, a single node).

## v1.138.0 (2026-12-06)

Everything since v1.137.0.

- **BREAKING** (compile time): `object_storage` no longer uses minio-go; it has an S3 client of its own (SigV4 with
  SHA-256 payload hashes, no `Content-MD5`) that works with any S3-compatible server. `DXObjectStorage.Client` is
  `*object_storage.S3Client`; `UploadStream` returns `*object_storage.UploadInfo`; `DownloadStream` returns
  `*object_storage.Object` and a missing object is an error of `DownloadStream` itself
  (`*object_storage.ErrorResponse`, `Code` `NoSuchKey`). The `Minio` const is removed (use `S3`, same value 1),
  `DXObjectStorageType.String()` gives `"s3"`, `StringToDXObjectStorageType("minio")` returns
  `UnknownObjectStorageType`, the error strings `MINIO_CLIENT_CONNECT_ERROR`, `MINIO_ERROR` and
  `MINIO_OBJECT_STAT_ERROR` are `OBJECT_STORAGE_CLIENT_CONNECT_ERROR`, `OBJECT_STORAGE_ERROR` and
  `OBJECT_STORAGE_OBJECT_STAT_ERROR`, and the traces and metrics are named `dxlib.object_storage` and
  `object_storage.*` with `peer.service` `s3`. Configuration is unchanged; `type` (`"s3"`) and `region` are new
  optional keys.
- **BREAKING** (compile time): `databases/db/query/utils` loses `SQLBuildWhereInClauseStrings` and
  `SQLBuildWhereInClauseInt64` (BUG-024 follow-up); use `SQLBuildWhereInClauseStringsFor` and
  `SQLBuildWhereInClauseInt64For`.
- **BREAKING** (compile time): `databases/models.BuildSetSessionConfigSQL` and `BuildGetSessionConfigSQL` return
  `(string, []any, error)` and refuse an invalid key or an unknown database type (BUG-134).
- **BREAKING** (compile time): `databases/models.SetSessionConfig` and `GetSessionConfig` take
  `(ctx context.Context, conn *sql.Conn, dbType, ...)`; new `models.WithSessionConfig` sets settings on one held
  connection and clears them before the connection returns to the pool. `ModelDBTable.Insert`, `Update`, `Delete`,
  `SelectOne` and `SelectMany` take a `models.SQLExecutor` (`*sql.DB`, `*sql.Conn` and `*sql.Tx` satisfy it)
  (BUG-146).
- **BREAKING** (compile time): `state_diagram.StateDiagramInterface` declares `SetState(...) error`,
  `Action(...) error` and `ActionTo(actionNameId, actorNameId, toStateNameId string) error`; `*StateDiagram`
  implements it and gains `ActionTo` (BUG-096).
- **BREAKING** (stored data): MariaDB encrypted columns of `databases/models` read the key from one session variable
  everywhere (`db.MariaDBSessionVariable`; `app.encryption_key` is `@app_encryption_key`). Rows written before hold
  NULL for those key sources (BUG-132).
- **BREAKING** (stored data): `ModelDBKeySourceEnv`, `Config` and `SecureMemory` encrypt with the value the source
  names, bound as an argument, not with the setting's name; an unresolved source refuses the write with
  `MODEL_ENCRYPTION_KEY_NOT_RESOLVED`. Rows written before need a one-time re-encrypt step; SQL Server views decrypt
  with `NVARCHAR(MAX)` (BUG-133).
- **BREAKING** (stored data, SQL Server): key source Raw binds its key and salt like the other sources. A key or salt
  with a character outside the database's code page needs a one-time re-encrypt step (BUG-145).
- **BREAKING** (behaviour, MariaDB): views and materialized views of a schema are named `` `schema.name` `` in the
  current database, as tables have been since BUG-126 (BUG-136).
- Changed: PostgreSQL salted hash columns can be written; both operands of `CONCAT` are cast to text (BUG-143).
- Changed (SQL Server): `databases` and `databases/db` read a decrypted value as `NVARCHAR(MAX)` (was `VARCHAR(MAX)`,
  which put a NUL after each character) and give the session key as `CAST(SESSION_CONTEXT(...) AS NVARCHAR(MAX))`,
  which `ENCRYPTBYPASSPHRASE` accepts (BUG-147, BUG-148). Nothing stored changes: no statement of these packages could
  encrypt on SQL Server before.
- Added: package `auth/oidc`, OpenID Connect sign-in with PKCE for web and native apps.
- Open and not in this release: BUG-144 (Oracle encrypted columns are stored as plain bytes) and BUG-149 (SQL Server
  key source `DbSessionCurrentSetting` of `databases/models` gives a `sql_variant` key); both are in
  BUG_OUTSTANDING.md.
- Detail for each change above: README.md, "Behaviour changes", "Next release after v1.137.0", and MIGRATION.md,
  "v1.138.0".

## v1.137.0 (2026-12-05)

- Added: `messaging/fcm.StoreApplicationVersion` takes the credential's version and client options and replaces the
  cached client when the version changes; `DXDatabase.CredentialProvider` (PostgreSQL), `DXDatabase.RotateCredentials`
  and `DXRedis.CredentialProvider` (single node) take a credential from a provider on every new connection; `vault`
  AppRole client (`NewAppRoleClient`, token renewal, CA file, KV v2 reads by path and version); bound IN-clause
  helpers `SQLBuildWhereInClauseStringsFor`, `SQLBuildWhereInClauseInt64For`, `SQLInClauseParameterLimit`;
  `db.SQLExpression.Arguments`; `base.BuiltInSecurityFields`; `DXTable.UpsertWithAudit`, `TxUpsertWithAudit`;
  `tables/query_builder` `LikeCondition`, `ILikeCondition`, `LikeContainsPattern`; `task.DXTask.IsActive`.
- **BREAKING** (compile time): `db.Count` takes `havingClause utils.JSON` (was `string`) and binds it (BUG-142).
  `databases/models.ModelDBTable.Delete` takes the engine: `Delete(db, dbType, where, args...)` (BUG-135).
  `db.SQLExpression` gained an `Arguments` field, so it is no longer comparable and the unkeyed literal
  `db.SQLExpression{"NOW()"}` no longer compiles (BUG-024).
- **BREAKING** (behaviour): every update refuses an empty WHERE (BUG-141); `db.Update` and `db.TxUpdate` on SQL Server
  return the values after the update (BUG-140); built-in security fields (`is_deleted`, `created_*`,
  `last_modified_*`) can no longer come from a request, an endpoint that declares one fails at startup with
  `BUILT_IN_SECURITY_FIELD_DECLARED_AS_PARAMETER`, and rows written by an endpoint open to anyone record
  `-1`/`ANONYMOUS` instead of `0`/`SYSTEM` (BUG-044).
- Changed (behaviour; each has its `BUG-NNN` entry in BUG_HISTORY.md and its paragraph in README.md, "Behaviour
  changes", "Next release after v1.136.0"): the `databases`, `tables`, `api`, `login_system`, `sso`, `redis`,
  `vault`, `object_storage`, `task`, `log`, `configuration`, `utils` and `databases/models` audits, BUG-011 to
  BUG-142. Many error paths that panicked, rounded numbers past 2^53 or returned success on failure now return an
  error.
- Deprecated: the inline IN-clause helpers, in favour of the bound `...For` helpers (SQL Server takes at most 2098
  values). They were removed after this release (see v1.138.0).
- Checked: tag message (quoted above in substance), GitHub release notes (the same text plus the commit list),
  README.md, BUG_HISTORY.md, exported-API diff against v1.136.0 (this confirmed the `Count` and `Delete` signature
  changes and the `SQLExpression` field).

## v1.136.0 (2026-12-02)

- Changed: `websocket/client` and `api` use `websocket/gorillaws`, a copy of gorilla/websocket v1.5.3 with the
  upstream fix for GO-2026-6278 applied (BSD-2-Clause, credited in NOTICE; its README lists every difference).
  `github.com/gorilla/websocket` is no longer in dxlib's `go.mod`.
- **BREAKING** (compile time): code that passes the `Dialer` or `Conn` of `websocket/client` or `api` as
  `github.com/gorilla/websocket` types must import `github.com/donnyhardyanto/dxlib/websocket/gorillaws`. The
  exported-API diff shows no signature change, because the package keeps the name `websocket`; the import path of
  the types changed.
- Added (from the exported-API diff against v1.135.0): `DXAPIEndPoint.DeclaredListColumns`; `DXAPIEndPointParameter`
  `Enum` is checked on every item of an array parameter.
- Checked: tag message, GitHub release notes, exported-API diff against v1.135.0, the import lines of `api` and
  `websocket/client` in both tags.

## v1.135.0 (2026-11-16)

- Fixed: `github.com/klauspost/compress` (indirect) v1.20.1 to v1.20.2 for GO-2026-6865. v1.134.0 and earlier shipped
  the flagged version (module level only; dxlib does not call the vulnerable code). Only `go.mod` and `go.sum`
  changed.
- No breaking change recorded (checked: tag message, GitHub release notes, exported-API diff against v1.134.0: none).

## v1.134.0 (2026-11-15)

- Added: TLS for `DXRedis` (Valkey and Redis over TLS): `DXRedis.TLSConfig`, `DXRedis.TLS`,
  `DXRedis.SetTLSFromBlock`, and an optional `"tls"` object in a Redis configuration entry read with the same
  vocabulary as the API and HTTP client tls blocks (`tls-policy`, `ca-trust`, `ca-files`, `cert-file`, `key-file`,
  `server-name`). A `MinVersion` below TLS 1.2 is raised to TLS 1.2 on a clone.
- Fixed: a failed `DXRedis.Connect` on a single node no longer leaves a heartbeat goroutine pinging the dead address
  (BUG-003). `Connect` probes with a one-connection client and builds the ring only once it answers.
- No breaking change recorded (checked: tag message, GitHub release notes, exported-API diff against v1.133.0:
  additions only).

## v1.133.0 (2026-10-28)

- Added: `utils/crypto/aes` `EncryptAESGCM`, `DecryptAESGCM`, `IsAESGCMFormat` and the `AESGCM*` constants
  (AES-256-GCM, 32-byte key, 96-bit random nonce; output is a format byte, the nonce, the ciphertext and the tag);
  `utils/crypto/datablock.PackLVPayloadAESGCM`. `UnpackLVPayload` reads both formats; `PackLVPayload` still writes the
  CBC format.
- Changed: `NewDataBlockFromLV` refuses a data block LV of fewer than five elements.
- Deprecated: `EncryptAES`, `DecryptAES`, `Pad`, `RemovePad` (AES-CBC); they keep working with the same output.
- No breaking change recorded (checked: tag message, GitHub release notes, exported-API diff against v1.132.1:
  additions only; the five-element check refuses what could not be read before).

## v1.132.1 (2026-10-28)

- Fixed: `golang.org/x/net` 0.62.0 (GO-2026-6866, GO-2026-6860), `go-jose/v4` 4.1.6 (GHSA-mgcc-cww5-fp2q).
- **BREAKING** (build): the `go` directive moves from 1.27.2 to 1.27.3, so a consumer's `go.mod` is raised to at least
  `go 1.27.3` when it takes this version.
- No API change (exported-API diff against v1.132.0: none).

## v1.132.0 (2026-10-27)

- Added: `utils/xlsx.Reader.GetRowsRaw`, which returns each cell's stored value without its number format, under the
  same `ReaderLimits` as `GetRows`.
- No breaking change recorded (checked: tag message, GitHub release notes, exported-API diff against v1.131.0).

## v1.131.0 (2026-10-27)

- Added: `utils/xlsx` reads untrusted workbooks: `Open`, `OpenReader`, `OpenBytes`, `Reader.GetSheetList`,
  `Reader.GetRows`, `ReaderLimits`, `DefaultReaderLimits`, `LimitError`; limits against zip bombs and oversized
  sheets. `GetRows` renders cells with their number format, as excelize's `GetRows` does.
- No breaking change recorded (checked: tag message, GitHub release notes, exported-API diff against v1.130.0:
  additions only).

## v1.130.0 (2026-10-27)

- Added: `utils/xlsx.SheetOptions.DefaultRowHeight`, written as `sheetFormatPr`, with `customHeight` only when it
  differs from Excel's 15 pt.
- No breaking change recorded (checked: tag message, GitHub release notes, exported-API diff against v1.129.0).

## v1.129.0 (2026-10-27)

- Added: `utils/xlsx` writes several sheets (`NewWorkbook`, `Workbook`, `WorkbookOptions`, `SheetOptions`), numeric
  cells (`Number`), custom number formats, cell styles (`CellStyle`, `Font`, `Border`), merges, row heights and frozen
  panes. `Writer` is now a layer over `Workbook`. Also `utils.MaskForAnswer`, `utils.MaskHeaderValueForAnswer`,
  `api/oam.EchoHandler`, `api/oam.MaskedRequest`, `DXAPI.EchoRawRequest`.
- **BREAKING** (behaviour): `oam.Ping` no longer echoes the request, and what `oam.Echo` answers is masked (the debug
  log override is kept out of it); `DXAPI.EchoRawRequest` turns the raw echo back on. Parameter error values are masked
  in the answer, not in the log.
- Changed: the 5xx cause is answered by default again: the intermediate commits withheld it, and the released default
  of `DXAPI.OmitServerErrorCause` is `false`, as in v1.128.0 (`api/api.go`, key `omit-server-error-cause`).
- Checked: tag message, GitHub release notes, exported-API diff against v1.128.0, `api/api.go` in both tags.

## v1.128.0 (2026-10-12)

- Added: `api.DXAPIError`, `api.NewAPIError`, `api.ErrorResponseBody`, `api.RedactErrorText`,
  `DXAPIEndPointRequest.WriteResponseAsAPIError`, `DXAPI.OmitServerErrorCause` (configuration key
  `omit-server-error-cause`, default `false`); `login_system` `ErrSessionNotFound`, `ErrSessionExpired`,
  `IsSessionNotFound`, `ShortSessionKey`; `api/oam.RequestForLog`.
- **BREAKING** (behaviour): the body of a 5xx answer written by the route handler changes from `reason` and
  `reason_message` `INTERNAL_SERVER_ERROR` plus `error_log_ref` to the members of `ErrorResponseBody` (the reason, the
  operation, the cause, what to do next and `error_log_ref`), and the refusal helpers answer through the same writer.
  A client that matches the old body shape must be checked. Logs mask the request dump (query by key, body by field,
  credential headers), `oam.Ping` logs its request through `RequestForLog`, and a request body that cannot be read or
  parsed no longer echoes its bytes into the error text.
- Checked: tag message, GitHub release notes, exported-API diff against v1.127.1, `api/api_endpoint_request_error_answer.go`,
  `api/api_endpoint_request.go`, `api/api.go`.

## v1.127.1 (2026-10-10)

- Fixed: dependency update (pgx 5.11.0, OpenTelemetry 1.47.0, x/crypto 0.58.0, google.golang.org/api 0.301.0).
- No breaking change recorded (checked: tag message, GitHub release notes, exported-API diff against v1.127.0: none).

## v1.127.0 (2026-10-10)

- Changed: `databases/export` writes the XLS and XLSX workbook through `utils/xlsx` and drops excelize and the modules
  only it needed. A `SheetName` other than `Sheet1` now works (excelize made only `Sheet1`), `ExportQueryResults`
  accepts xlsx, and a workbook file that fails half way is removed.
- Added: package `utils/xlsx` (`NewWriter`, `Writer`, `Options`, `Style`, limits `MaxRows`, `MaxColumns`,
  `MaxCellUnits`, `MaxSheetNameUnits`).
- **BREAKING** (build): no API change (exported-API diff against v1.126.9: additions only), but a consumer that
  imported `github.com/xuri/excelize/v2` through dxlib's `go.mod` must require it itself.
- Checked: commit message (the tag message), GitHub release notes, exported-API diff, `go.mod`.

## v1.126.9 (2026-10-09)

- Changed: `utils.MaskFrontBack` masks a value of `front+back+3` runes or fewer down to its first rune (`P***`), or to
  nothing when `front` is 0 (BUG-639); longer values keep front and back as before, so at least four runes are hidden
  between them. The e-mail local part keeps its own threshold, so `MaskEmail2by2` output is unchanged.
- **BREAKING** (behaviour): a log line or answer that used the old partial masks shows less of short values. Nothing
  to change in code.
- Checked: commit message (the tag message), GitHub release notes, exported-API diff against v1.126.8: none.

## v1.126.8 (2026-10-09)

- Fixed: `databases/export` neutralises formula cells in the CSV export: a cell starting with `=`, `@`, a tab or a
  carriage return, or with `+` or `-` that is not a plain number, gets a single quote in front (CWE-1236).
- **BREAKING** (behaviour): CSV cells of that form change text. A consumer that reads its own CSV back must strip the
  leading quote.
- Checked: tag message, GitHub release notes, `databases/export` diff against v1.126.7.

## v1.126.7 (2026-10-09)

- Added: OpenAPI keywords on parameters and schemas (`Minimum`, `Maximum`, `MinLength`, `Pattern`, `ReadOnly`, and the
  rest in the diff), `DXAPI.ProblemDetailsEnabled` (configuration key `problem-details`, default `false`, answers
  refusals as `application/problem+json`), `DXAPI.ProblemTypeBaseURI`, endpoint idempotency key
  (`SetEndPointIdempotencyKey`), `DXAPI.FindEndPoint`, `NewProblemDetails`, `GetParameterValueAsNullableInt32`,
  `DXApp.ModelDBs`, the catalogue and OpenAPI dump environment variables (`DXLIB_CATALOGUE_PATH`,
  `DXLIB_CATALOGUE_COMMIT`, `DXLIB_OPENAPI_DUMP`), `ModelDB.CatalogueAsJSON`.
- **BREAKING** (build): `go` directive 1.27.1 to 1.27.2; `golang.org/x/net` v0.60.0; excelize 2.11.0 advisories
  accepted until 2026-10-23.
- Checked: tag message, GitHub release notes, exported-API diff against v1.126.6, `go.mod`, `api/api.go` (the new
  switches default to off).

## v1.126.6 (2026-10-08)

- **BREAKING** (behaviour): `DXRawTable.DoCreate` answers a fixed reason code for a refused insert
  (`ERROR_DB_DUPLICATE_KEY` 409, `ERROR_DB_CONSTRAINT_VIOLATION` 422) or the sanitised 500 with `error_log_ref`,
  instead of the database error text, which named the table, the columns, the constraint and the driver message
  (those go to the log). New: `DXAPIEndPointRequest.WriteResponseAsDomainError`, `WriteResponseAsInternalServerError`.
  Fixes #20.
- Checked: tag message, GitHub release notes, exported-API diff against v1.126.5, `tables/tables_raw_table_insert.go`.

## v1.126.5 (2026-10-08)

- **BREAKING** (behaviour): a refused insert answers 409 only for a duplicate key, 422 for a foreign-key, check or
  not-null violation (MariaDB error 4025 counts), and 500 for anything else; `DXTable` and `DXTableAuditOnly` do the
  same in `DoCreate`, `DoCreateReturnId` and `DoCreateReturnUid`. The standard response possibilities label an invalid
  credential 401, not 409, and list a 409 for Create, CreateByUid and Update. Fixes #15 and #17.
- Changed: the nine parameter string types emit `VARCHAR2` on Oracle (#16); `int64` request parameters refuse a
  negative fraction and a JSON number out of range (#18); one standard function per log mask rule, each with a fixed
  `***` marker; secrets show as `***REDACTED***` in every log and config dump.
- Added: `tables.ErrInsertRefused`, `databases.IsConstraintViolationError`, `types.OracleVARCHAR255`,
  `types.OracleVARCHAR1024`, the `utils.Mask*` functions and `Rule*` variables.
- Checked: tag message, GitHub release notes, exported-API diff against v1.126.4, `tables` response possibilities.

## v1.126.4 (2026-10-08)

- Fixed: `int32` and money request parameters resolve instead of refusing every value (Fixes #13, #14); money must
  arrive as a JSON string. New: `GetParameterValueAsInt32`, `GetParameterValueAsDecimal`.
- No breaking change recorded (checked: tag message, GitHub release notes, exported-API diff against v1.126.3:
  additions only; the refused values could not be used before).

## v1.126.3 (2026-10-07)

- Changed: credential headers are masked in every log dump, and the name mask is the first letter plus three asterisks
  per word. New: `utils.IsCredentialHeader`, `MaskHeaderValue`, `SetCredentialHeaders`, `WriteHeadersForLog`.
- No breaking change recorded (checked: tag message, GitHub release notes, exported-API diff against v1.126.2:
  additions only; log text only).

## v1.126.2 (2026-10-07)

- Changed: the masked response dump keeps every digit of a number; the decrypted-body dump is masked at every depth with
  e-mail, initials and location rules; the non-200 response dump uses the host's rules at every depth. New:
  `utils.MaskKind`, `MaskRule.Kind`, `MaskForLog`.
- No breaking change recorded (checked: GitHub release notes, exported-API diff against v1.126.1: additions only; log
  text only).

## v1.126.1 (2026-10-05)

- Changed: text files are checked out with LF; the HTTP/2 client's lost connection is classified `TRANSPORT` with
  TLS 1.3 advice; the accepted GO-2026-5932 is ignored in Trivy scans.
- No breaking change recorded (checked: GitHub release notes, exported-API diff against v1.126.0: none).

## v1.126.0 (2026-10-05)

- Changed: the X25519 helper is built on `crypto/ecdh` instead of `golang.org/x/crypto/curve25519`; GO-2026-5932 is
  recorded as accepted.
- No breaking change recorded (checked: GitHub release notes, exported-API diff against v1.125.1: none, and
  `GenerateKeyPair` still returns raw 32-byte slices).

## v1.125.1 (2026-10-04)

- Added: the MIT `LICENSE` file, so the module carries licence metadata.
- No breaking change recorded (checked: tag message, GitHub release notes, exported-API diff: none).

## v1.125.0 (2026-10-03)

- Added: `DXDatabaseManager.Set`, `Names`, `Snapshot`; `login_system.SessionTTLField` and
  `LoginSystem.InstanceRegisterWithTTL`.
- **BREAKING** (build): `go` directive 1.27.0 to 1.27.1.
- **BREAKING** (behaviour): JSON and octet-stream request bodies are held to the endpoint's `RequestMaxContentLength`
  as they are read, so a chunked request over the limit now answers 413 `REQUEST_MAX_CONTENT_LENGTH_EXCEEDED`; a V2
  payload with fewer than two elements answers 422 `DATA_CORRUPT`; a session registered with its own TTL keeps it for
  registration and every sliding renewal.
- Fixed: an absent optional parameter on an octet-stream endpoint no longer dereferences nil; the login system's sync
  goroutine ends on `Stop`; a rate-limited attempt is checked, counted and blocked in one Redis script; the database
  registry is read under its lock in `NewDatabase`.
- Checked: GitHub release notes (a commit list, no tag message text), exported-API diff against v1.124.0, `go.mod`,
  `api` and `login_system` diffs.

## v1.124.0 (2026-09-04)

- Added: `DXApp.RunAndExit`, which runs the application and ends the process with a non-zero status if it fails. Use
  it as the last statement of `main`.
- No breaking change recorded (tag message says so; exported-API diff against v1.123.1: one addition).

## v1.123.1 (2026-09-04)

- Fixed: `databases/utils` `KillConnections`, `DropDatabase` and `CreateDatabase` quote and bind the database name per
  engine (it was interpolated unescaped).
- **BREAKING** (behaviour): a database name outside the allowlist is refused: letters, digits, underscore, dollar,
  hash, hyphen and dot, starting with a letter or underscore, up to 63 characters. New: `ValidateDatabaseName`.
- Checked: tag message, GitHub release notes, exported-API diff against v1.123.0, `databases/utils/utils.go`.

## v1.123.0 (2026-09-04)

- Added: mutual TLS for the `api` package and its HTTP and WebSocket clients (a `tls` block with `mode` `http`,
  `https` or `mtls`, named trust source, named handshake policy with deny lists, certificate and CA-pool reload, SAN
  allow-list, certificate denies by SPKI hash or issuer and serial, a preflight); OpenAPI 3.1 for the registered
  endpoints in both directions (emit a document, read one back and bind it to handlers by `operationId`).
- No breaking change recorded (tag message: "No breaking change to the Go API. The tls block is new"; exported-API
  diff against v1.122.0: 335 additions, no removal or changed signature).

## v1.122.0 (2026-09-03)

- Added: `utils.SetMaskDefaultDeny`, `MaskDefaultDeny`, `SetLogAllowedFields`: a switch for the log-mask default for
  fields that match no rule (BUG-SEC-220). The default stays allow.
- No breaking change recorded (checked: GitHub release notes, exported-API diff against v1.121.0, `utils/utils.go`:
  the default `false` keeps the old output).

## v1.121.0 (2026-09-01)

- Fixed: `object_storage` `SendStreamObject` marks the response committed before the body is written and copies the
  object straight through; a failed copy aborts the response (`http.ErrAbortHandler`) instead of appending a JSON error
  to a half-sent file. The same ordering is applied to the spreadsheet download in `tables`.
- No breaking change recorded (checked: GitHub release notes, exported-API diff against v1.120.3: none, the diff of
  `object_storage` and `tables`).

## v1.120.3 (2026-09-01)

- Fixed: `databases/export` accepts `XLSX` (it answered "unsupported export format: xlsx"); it writes the same bytes
  as `XLS`. New: the `XLSX` constant.
- No breaking change recorded (checked: GitHub release notes, exported-API diff).

## v1.120.2 (2026-09-01)

- Fixed: `DXTable.RequestSearchPagingDownload` applies `search_text`, `filter_key_values` and `order_by` once (it
  applied them twice on one builder; the rows were the same).
- No breaking change recorded (checked: GitHub release notes, `tables` diff against v1.120.1).

## v1.120.1 (2026-09-01)

- Fixed: a grouped count counts the groups, not the first group's rows (HAVING travels inside the wrapper).
- No breaking change recorded (checked: GitHub release notes, diff against v1.120.0).

## v1.120.0 (2026-08-31)

- **BREAKING** (stored data, MariaDB): `types.DataTypeISO8601` maps to `VARCHAR(35)` ISO-8601 text on MariaDB (was
  `DATETIME`, which drops the offset). Other engines are unchanged. Stored `DATETIME` values are not ISO-8601 text and
  need converting per deployment, since the old column did not record the zone.
- Added: `models.NormalizeFieldValueForDBType` (converts a time value into the form the column stores, on insert and
  update; required) and `types.ISO8601TextLayout` (UTC, fixed width, so byte order is chronological order).
- Checked: tag message, GitHub release notes (none), exported-API diff against v1.119.0, `types/types.go`.

## v1.119.0 (2026-08-31)

- Fixed: POST and PUT read multipart requests (every endpoint registered to take a file answered 422 before its
  handler ran); an `int64` parameter also resolves from a decimal string (a query-string parameter is always a string).
- No breaking change recorded (checked: tag message, GitHub release notes, exported-API diff: none).

## v1.118.3 (2026-08-31)

- Fixed: `HTTPClientDo` answers 502 (was 422) when the exchange with the downstream fails, which also lets three
  callers that already meant 502 write it. New: `api.HTTPClientDoTimeout` (zero means no timeout, the behaviour of
  every earlier release).
- **BREAKING** (behaviour): a client that treats 422 from a proxy endpoint as "downstream failed" must now read 502.
- Checked: tag message, GitHub release notes, exported-API diff against v1.118.2, `api/api_endpoint_request_proxy.go`.

## v1.118.2 (2026-08-31)

- Fixed: a transaction is rolled back when its callback panics.
- No breaking change recorded (checked: GitHub release notes, `databases/database.go` diff, exported-API diff: none).

## v1.118.1 (2026-08-30)

- Fixed: two goroutines no longer write one WebSocket; the database map is guarded. New:
  `DXDatabaseManager.Get`.
- No breaking change recorded (checked: GitHub release notes, exported-API diff against v1.118.0: one addition).

## v1.118.0 (2026-08-30)

- Added: the WebSocket lifecycle runs in the library: `DXAPI.NewWSEndPoint`, `DXAPIEndPoint.OnWSOpen`, `OnWSMessage`,
  `OnWSClose`, `OnWSPeriodic`, `WSPeriodicInterval`, `WSBroadcast`, `WSClients`.
- No breaking change recorded (checked: GitHub release notes, exported-API diff against v1.117.0: additions only).

## v1.117.0 (2026-08-30)

- Added: an optional JSONL log stream, `log.SetJSONLFileLogger(directory)`; off unless called.
- No breaking change recorded (checked: GitHub release notes, exported-API diff against v1.116.1: one addition).

## v1.116.1 (2026-08-30)

- Fixed: the `lib/pq` `go.sum` hash is recorded.
- No breaking change recorded (checked: GitHub release notes; the diff against v1.116.0 changes `go.sum` only).

## v1.116.0 (2026-08-30)

- **BREAKING** (build): built on Go 1.27: the `go` directive moves from 1.26.6 to 1.27.0.
- No API change (exported-API diff against v1.115.1: none).

## v1.115.1 (2026-08-29)

- Added: a CI workflow that builds without `-mod=mod` and with `GOWORK=off`; GoReleaser makes the releases from here
  (a checksummed source archive).
- No breaking change recorded: nothing in the library changed (tag message; exported-API diff against v1.115.0: none).

## v1.115.0 (2026-08-29)

- **BREAKING** (behaviour): `db.SQLExpression.String()` returns the expression exactly as written; it used to double
  every colon. A caller that builds SQL for a statement that passes through `sqlx.Named` must call
  `StringForNamedQuery()`, or `SQLExpressionForDriver(expr, driverName)` (new, with `SQLExpressionForDatabaseType`),
  which picks per engine. Inside the library everything is already updated. The old behaviour made an Oracle predicate
  such as `name = 'a:b'` run as `'a::b'` and match no row, with no error.
- Changed: dependencies refreshed; DB_UPDATE and DB_DELETE debug lines no longer print doubled colons.
- Checked: tag message, GitHub release notes (none), exported-API diff against v1.114.0 (the signature of `String()`
  differs only by a named result).

## v1.114.0 (2026-08-29)

- **BREAKING** (behaviour): `utils/json.GetBool` no longer returns `true` for zero of any integer or float type (it
  did for every width except plain `int`). `enable-browser-security-headers` set to `0` in a JSON configuration
  switched the headers on; it now switches them off as written.
- **BREAKING** (behaviour): rows read through `databases/db` have the same Go type on every engine. On MariaDB,
  Oracle and SQL Server: text and CLOB become `string`, every integer width `int64`, float `float64`, DECIMAL, NUMERIC
  and MONEY `string` (never parsed); BLOB, JSON, XML and timestamps are untouched, NULL stays `nil`. PostgreSQL is
  byte-identical. A type assertion written against another engine's type must be revisited. New:
  `db.NewRowNormalizer`, `BuildRowNormalizer`, `TextColumnToString`, `ColumnTypesProvider`.
- **BREAKING** (build): `go` directive 1.26.4 to 1.26.6.
- Fixed: encrypted select, insert and update, the SQL file runner, and the other items named in the tag message
  (thirteen fixes in the database and helper layers).
- Checked: tag message, exported-API diff against v1.113.0, `utils/json` tests, `databases/db/normalize.go`,
  `go.mod`.

## v1.113.0 (2026-08-12)

- **BREAKING** (behaviour): `api.GetIPAddress` reads `X-Proxy-Client-IP` first, then `X-Forwarded-For`, `X-Real-IP`,
  `RemoteAddr`, and takes the first entry of a comma-separated chain. Every consumer's audit log changes: it shows the
  client the proxy resolved instead of the proxy's own address. The proxy builds its upstream request under a default
  deny allowlist, so a client cannot set that header on the proxied path; a service reachable by another ingress could
  still be sent a forged one.
- Checked: tag message, exported-API diff against v1.112.1 (none), the diff of `GetIPAddress`.

## v1.112.1 (2026-08-03)

- Fixed: `vault.VaultGetData` returns an error instead of a nil dereference for a missing Vault path or an
  uninitialised client, so the Vault, env, default fallback is reachable. New: `DXHashicorpVault.SafePath`.
- No breaking change recorded (tag message: "Patch release: bug fix only"; exported-API diff: one addition).

## v1.112.0 (2026-07-30)

- Fixed: three reachable vulnerabilities (grpc GO-2026-6061, excelize GO-2026-5960, x/text GO-2026-5970) and four
  advisory-only bumps; `govulncheck` clean.
- No breaking change recorded (checked: tag message; the diff against v1.111.0 changes `go.mod` only; exported-API
  diff: none).

## v1.111.0 (2026-07-30)

- Changed: `vault` `Get*OrEnvOrDefault` logs which tier (VAULT, ENV, DEFAULT) supplied each configuration value, never
  the value, and reports environment variables that are set but unparseable (`strconv.ParseBool` rejects yes, no, on
  and off), which used to fall back to the default silently.
- No breaking change recorded (checked: tag message, `vault/vault.go` diff, exported-API diff: none). A value that
  fell back silently before is now logged, but is still read the same way.

## v1.110.0 (2026-07-15)

- Fixed: boot no longer fails on an unusable address of a database that is neither `must_connected` nor
  `is_connect_at_start`; it logs a warning and goes on without a connection string.
- No breaking change recorded (checked: tag message (a merge commit), `databases/database.go` diff, exported-API diff:
  none).

## v1.109.0 (2026-07-15)

- **BREAKING** (behaviour, MariaDB): the connection string gets `?parseTime=true`, so DATETIME and TIMESTAMP columns
  scan as `time.Time` (the driver default is `[]byte`, which serialised as base64 in every timestamp read); an explicit
  `parseTime` in `ConnectionOptions` wins, and options now follow `&` instead of `?`.
- Checked: tag message (a merge commit), `databases/database.go` diff, exported-API diff: none.

## v1.108.0 (2026-07-15)

- Fixed: Oracle runtime: named-bind handling (`OracleSafeBindNames`), select-list fields (`OracleSelectListField`),
  upsert, raw exec and query. New: `databases/utils.CreateOracleUser`, `DropOracleUser`.
- No breaking change recorded (checked: tag message (a merge commit), exported-API diff against v1.107.0: additions
  only).

## v1.107.0 (2026-07-14)

- **BREAKING** (behaviour, SQL Server): the connection string uses the keyword `database=` (it wrote `databases=`,
  which go-mssqldb ignored, so the login's default database, `master`, was used). A consumer that relied on landing in
  the login's default database must now name it. A nullable UNIQUE column gets a filtered unique index in generated
  DDL, and `FOR UPDATE` becomes the `UPDLOCK` table hint.
- Checked: tag message, `databases/database.go` and `databases/models/database_model_table.go` diffs, exported-API
  diff: none.

## v1.106.0 (2026-07-14)

- **BREAKING** (behaviour, MariaDB): executed SQL names a table of a schema as one backtick identifier `schema.table`
  in the current database, through `db.QualifyTableNameForExec` (new); the named parameters of SELECT, COUNT, UPDATE
  and DELETE are bound by the original field name, not the engine-formatted one (a case-folding engine failed with
  `could not find name`). PostgreSQL, SQL Server and Oracle names are unchanged.
- Checked: tag message, `databases/db/utils.go` diff, exported-API diff against v1.105.0 (one addition).

## v1.105.0 (2026-07-14)

- **BREAKING** (behaviour, generated DDL): `models` `CreateDDL` quotes identifiers per engine (backticks on MariaDB,
  brackets on SQL Server, double quotes on PostgreSQL and Oracle), creates the MariaDB virtual schema, uses
  per-engine defaults, and `types.DataTypeString8096` is `VARCHAR(MAX)` on SQL Server (its `VARCHAR` cap is 8000).
  DDL generated before differs from DDL generated now; compare before applying to an existing database.
- Checked: tag message, `databases/models` and `types/types.go` diffs, exported-API diff: none.

## v1.104.0 (2026-07-14)

- Fixed: `SelectPaging` and `RawCount` read the count by position (MariaDB failed with `count column COUNT(*) not
  found`).
- No breaking change recorded (checked: tag message, exported-API diff against v1.103.0: none).

## v1.103.0 (2026-07-14)

- Fixed: Oracle `:name` parameter handling in `QueryRows`, `TxQueryRows` and `RawCount` (every parameterised Oracle
  query failed with ORA-00936).
- No breaking change recorded (checked: tag message, exported-API diff against v1.102.0: none).

## v1.102.0 (2026-07-13)

- Added: `types.GenerateUID()`, an application-side UID (timestamp plus UUID) in the same form as the PostgreSQL
  default UID expression.
- No breaking change recorded (checked: tag message, no GitHub release, exported-API diff against v1.101.0).

## v1.101.0 (2026-07-13)

- Added: `types.DataTypeMoney` (`NUMERIC(23,4)` on PostgreSQL, `DECIMAL(23,4)` on SQL Server and MariaDB,
  `NUMBER(23,4)` on Oracle; `decimal.Decimal` from `github.com/shopspring/decimal` in Go, a JSON string on the wire),
  `APIParameterTypeMoney` (`"money"`), the `int32` family (`DataTypeInt32`, `Int32P`, `Int32ZP`,
  `NullableInt32` and their `APIParameterType*` constants), `GoTypeMoney`, `GoTypeInt32`, and a `Description` field
  on `types.DataType`.
- Deprecated: `types.DataTypeDecimal` (`NUMERIC(30,4)`, carried as a plain Go string); use `DataTypeMoney` for
  amounts. It still works.
- **BREAKING** (behaviour): `types.APIParameterTypeID` changes value from `"ID"` to `"id"`. Code that uses the
  constant is unaffected; an endpoint parameter declared with the literal string `"ID"` no longer matches the
  integer-identifier type.
- Checked: tag message, no GitHub release, exported-API diff against v1.100.1, `types/types.go`.

## v1.100.1 (2026-07-12)

- Fixed: `databases.DXDatabase.GetConnectionString` builds a MariaDB connection string
  (`user:password@tcp(host:port)/database?options`, the `go-sql-driver/mysql` form). In every earlier tag of this
  range it had no MariaDB case, so a database configured with type `mariadb` failed at configuration load with
  `database_type ... not supported`.
- No breaking change recorded (checked: tag message, exported API identical to v1.100.0).

## v1.100.0 (2026-07-12)

- Added: `types.DataTypeBigSerial` (64-bit auto-increment), `types.DataTypeString512`, `types.DataTypeID` and
  `types.APIParameterTypeID` (value `"ID"`, changed in v1.101.0).
- No breaking change recorded (checked: tag message, exported-API diff against v1.99.0).

## v1.99.0 (2026-07-05)

- Changed: the log-masking rules treat the field `key_v1_inner_deadline_date_time` as not sensitive, so its value
  is logged as is.
- No breaking change recorded (checked: tag message, exported API identical to v1.98.0, `utils/utils.go`).

## v1.98.0 (2026-07-05)

- **BREAKING** (behaviour): the decrypted request dump that `WriteResponseAndLogAsError` and its variants add to
  error logs (since v1.90.0) is off by default. `DecryptedRequestDumpAsString` returns a placeholder unless the
  process starts with `DXLIB_LOG_DECRYPTED_BODY=true` or calls `api.SetLogDecryptedBody(true)`.
- Added: partial masking of personal data in logs: `utils.SetMaskRules(map[string]utils.MaskRule)` (reveal `Front`
  leading and `Back` trailing characters of the named fields) and `utils.SetMaskStrict(true)` (mask those fields
  fully). With no rules set, nothing changes; credential fields stay fully masked.
- Checked: tag message, no GitHub release, exported-API diff against v1.97.0, `api/decrypted_dump_gate.go`,
  `utils/utils.go`.

## v1.97.0 (2026-07-04)

- Added: `api.OnBeforePreProcessRequest`, a hook that runs before a request is decrypted and its parameters are
  read (for transport authentication).
- No breaking change recorded (checked: tag message, exported-API diff against v1.96.1).

## v1.96.1 (2026-07-03)

Log text only (the Redis Sentinel connect message). No breaking change recorded (checked: tag message, exported API
identical to v1.96.0, `redis/redis.go`).

## v1.96.0 (2026-07-03)

- Added: Redis Sentinel support: `redis.DXRedis` gains `HasSentinel`, `SentinelAddresses`, `SentinelMasterName`
  and `SentinelPassword`, read from the Redis configuration.
- **BREAKING**: `redis.DXRedis.Connection` changes type from `*redis.Ring` to `redis.UniversalClient` (go-redis).
  The tag message calls the release backward compatible; that holds for configuration and for the `DXRedis`
  methods, not for code that reads `Connection` as a `*redis.Ring`.
- Checked: tag message, exported-API diff against v1.95.0.

## v1.95.0 (2026-06-27)

- Added: `vault.DXHashicorpVault.GetStringOrEnvOrDefault`, `GetIntOrEnvOrDefault`, `GetInt64OrEnvOrDefault` and
  `GetBoolOrEnvOrDefault`: the vault value, else the environment variable of the same name, else the default.
- The tag message says `Get*OrDefault` is now pure (vault, then default). That was already so in v1.94.0; the
  environment fallback existed only in commits between the two tags. No change for a consumer moving from v1.94.0.
- Added: `tables.DXRawTable.DoApplyRequestSearchFilter` and an optional `search_columns` request parameter that
  overrides the searched columns.
- No breaking change recorded (checked: tag message, exported-API diff against v1.94.0, `vault/vault.go` of both
  tags).

## v1.94.0 (2026-06-10)

- Tag message: "E2EE V4 API, JWKS proxy-JWT validator, LE-LVLE encoding, Trace Context, OpenTelemetry".
- Added: package `login_system`, more `utils/lv` encodings; in `api`, endpoint types
  `EndPointTypeHTTPEndToEndEncryptionV3` and `V4` with the hooks `OnE2EEV3Pack`, `OnE2EEV3Unpack`, `OnE2EEV4Pack`,
  `OnE2EEV4Unpack`, `DXAPI.RegisterRawHandler`, and a WebSocket client type.
- **BREAKING**: `Upsert` and `TxUpsert` on `tables.DXRawTable` and `tables.DXTable` return a fourth value, a `bool`;
  `databases/db.Upsert` and `TxUpsert` are added with the same result shape.
- **BREAKING**: `utils/crypto/x25519.GenerateKeyPair` returns `[]byte` slices instead of `[32]byte` arrays.
- **BREAKING** (build): `go.mod` declares `go 1.26.4` (was `go 1.26.1`).
- Checked: tag message, no GitHub release (none exists from v1.94.0 on), exported-API diff against v1.93.1.

## v1.93.1 (2026-03-18)

- **BREAKING**: removed `api.DXAPIEndPointRequest.WriteResponseAndLogAsErrorf` and the transaction forms
  `TxGetByIdNotDeletedAuto`, `TxShouldGetByIdNotDeletedAuto`, `TxGetByUidNotDeletedAuto`,
  `TxShouldGetByUidNotDeletedAuto`, `TxGetByNameIdNotDeletedAuto`, `TxShouldGetByNameIdNotDeletedAuto` of
  `tables.DXTable`.
- Added: `base.NormalizeDriverName`, `types.VARCHAR255`, `types.VARCHAR1024`.
- Checked: tag message (lightweight: commit subject), GitHub release empty, exported-API diff against v1.93.0.

## v1.93.0 (2026-03-17)

- Added: Telegram alerts for `WARN` and above in `log` (`SetTelegramBot`).
- No breaking change recorded (checked: commit subject, GitHub release empty, exported-API diff against v1.92.3).

## v1.92.3 (2026-03-14)

- Added: `tables.DXRawTable.ProcessFilterKeyValues` and the request parameter type `protected-non-empty-string`
  (`types.APIParameterTypeProtectedNonEmptyString`, `DataTypeProtectedNonEmptyString`); nothing removed.
- No breaking change recorded (checked: commit subject, GitHub release empty, exported-API diff against v1.92.2).

## v1.92.2 (2026-03-07)

- **BREAKING**: `utils/security.HashPassword` and `HashPasswordToHexString` are removed. They were an unsalted
  SHA-512; `HashSHA512([]byte(password))` gives the same bytes. Added: `HashArgon2id`, `HashArgon2idVerify`,
  `HashBcryptVerify`.
- Added: a `*WithBuilderAuto` family of methods on `tables.DXRawTable` and `tables.DXTable`.
- **BREAKING** (build): `go.mod` declares `go 1.26.1` (was `go 1.25.7`).
- Checked: commit subject, GitHub release empty, exported-API diff against v1.92.0, `utils/security/security.go`.

## v1.92.0 (2026-03-06)

- **BREAKING**: a `context.Context` first parameter is added to the data-access methods: `databases.DXDatabase`
  (`Select`, `SelectOne`, `ShouldSelectOne`, `SelectPaging`, `Insert`, `Update`, `Delete`, `SoftDelete`, `Count`,
  `Tx`, `TransactionBegin`) and the matching `DXDatabaseTx` methods; the `databases/db`, `databases/db/query`,
  `databases/db/query/base` and `databases/db/query/named` functions; `tables.DXRawTable`, `DXTable`,
  `DXTableAuditOnly` and `DXPropertyTable` methods that are not `Tx*` or `Request*`/`Do*`; `redis.DXRedis` (`Get`,
  `GetEx`, `MustGet`, `Set`, `Delete`, `Ping`); `object_storage.DXObjectStorage.UploadStream` and `DownloadStream`;
  `vault.DXHashicorpVault` (`GetString`, `Get*OrDefault`, `VaultGetData`, `VaultMapString`, `VaultMapping`);
  `auth/simple.Login` and `Authenticate`; `utils/http/client.HTTPClient` and `HTTPClientReadAll`; and
  `api.DXAuditLogHandler`.
- Added: package `otel` (OpenTelemetry).
- Checked: commit subject, GitHub release empty, exported-API diff against v1.91.0 (275 changed signatures, all of
  the form above).

## v1.91.0 (2026-02-23)

- **BREAKING**: `vault.DXVaultInterface` is removed. `app.DXApp.EncryptionVault` and `InitVault`, and the
  `secure_memory` `StoreFromVault`/`StoreEnclaveFromVault` parameters, take `*vault.DXHashicorpVault`. The
  `ResolveAs*` methods of `DXHashicorpVault` are removed.
- **BREAKING**: `databases/models`: joins and view columns take `*ModelDBEntity` instead of `*ModelDBTable`;
  `BuildGetSessionConfigExpr`, `BuildGetSessionConfigSQL` and `BuildSetSessionConfigSQL` also return an `error`.
- Added: `log.SetConsoleLogLevel`, `SetFormatSimple`, `utils.MaskSensitiveDataInJSON`, `utils.IsSensitiveField`,
  `utils.OverrideShowPasswordOnLog`, `tables.DXTable.HardDeleteAuto`.
- Checked: commit subject, GitHub release empty, exported-API diff against v1.90.0.

## v1.90.0 (2026-02-12)

- **BREAKING**: the data layer is replaced. Removed packages: `database`, `database/database_type`,
  `database/protected/db`, `database/protected/dbtx`, `database/protected/export`, `database/protected/sqlfile`,
  `database/protected/utils`, `database/sqlchecker`, `database2` and all its subpackages, `table`, `table2` and its
  subpackages, and `type`. New packages: `databases` (with `db`, `db/query`, `db/query/base`, `db/query/builder`,
  `db/query/named`, `db/query/utils`, `export`, `models`, `sqlfile`, `utils`), `tables` (with `query_builder`),
  `types`, `base`, `errors`, `language`, `secure_memory`, `assets`, `utils/string_template`.
- **BREAKING**: names that moved: `database.DXDatabase`/`Manager` to `databases.DXDatabase`/`Manager`;
  `database_type.PostgreSQL`, `SQLServer`, `Oracle`, `MariaDB` to `base.DXDatabaseTypePostgreSQL` and so on;
  `db.FieldTypeMapping`, `FieldsOrderBy`, `RowsInfo` to `databases/db.DXDatabaseTableFieldTypeMapping`,
  `DXDatabaseTableFieldsOrderBy`, `DXDatabaseTableRowsInfo`; `table.DXTable`, `DXRawTable`, `DXPropertyTable`,
  `Manager` to `tables.*`; `table.DXTableManager.NewTable` and the like to the functions `tables.NewDXTableSimple`,
  `NewDXRawTableSimple`, `NewDXPropertyTableSimple` (eight strings, then encryption keys, unique-field groups, search,
  order-by and filterable field lists) or `tables.NewDXTable` from a `databases/models.ModelDBTable`.
- **BREAKING**: `DXDatabase.Insert(table, values, returningFieldNames)` returns `(sql.Result, utils.JSON, error)`
  (was `Insert(table, fieldNameForRowId, values)` returning `(int64, error)`); `Update` and `Delete` take `returningFieldNames` and also
  return the returned rows; `Select` takes `groupBy []string` and `having utils.JSON` after the join part and
  `offset` before `forUpdatePart`; `Count` takes `(table, where, join)` and returns `(int64, error)`.
- **BREAKING**: `api.DXAPIEndPointRequest.WriteResponseAsErrorMessageNotLoggedAsError` is renamed
  `WriteResponseAsErrorMessageNotLogged` and returns nothing; `api.DXAPIEndPoint.ResponsePossibilities` and the
  `responsePossibilities` argument of `DXAPI.NewEndPoint` (the tenth, after `onWSLoop`) change from `map[string]*DXAPIEndPointResponsePossibility` to
  `*api.DXAPIEndPointResponsePossibilities` (a `map[string]DXAPIEndPointResponsePossibility`); `utils.RandomData`
  is removed (use `utils/crypto/rand`); `vault.DXHashicorpVault.ResolveAs*` and `VaultMapString` also return an
  `error`.
- **BREAKING** (behaviour): `tables.DXTable.DoCreate` (and `RequestCreate`) answers `200` again on success, but the
  body holds the new row's UID under the table's UID field name, not its id; `DoCreateReturnId` and
  `RequestCreateReturnId` answer with the id. A failed insert is returned as an error, not answered `409`.
- **BREAKING** (behaviour): error logs written by `WriteResponseAndLogAsError` and its variants include the
  decrypted request dump (headers and body of end-to-end encrypted requests). v1.98.0 turns this off by default.
- **BREAKING** (build): `go.mod` declares `go 1.25.7` (was `go 1.25.4`).
- Added: typed request-parameter types (`types.APIParameterType`; existing string literals still compile, since
  it is an alias of `string`), query builders, column encryption, translation (`language`), domain errors
  (`api.DXAPIDomainError`, `api.ErrUniqueFieldViolation`).
- Checked: commit subject (lightweight tag), GitHub release empty, exported-API diff against v1.82.0, the
  `tables` create path and `DXTable.Select` (still filters out soft-deleted rows, as in v1.82.0).

## v1.82.0 (2025-12-18)

- **BREAKING**: `api.OnE2EEPrekeyPack` and `api.OnE2EEPrekeyUnPack` take the request (`*DXAPIEndPointRequest`)
  first instead of the endpoint type; `OnE2EEPrekeyUnPack` also returns `preKeyData utils.JSON` before the error.
- **BREAKING**: `utils/http` constants `ContentTypeNone`, `ContentTypeApplicationJSON`,
  `ContentTypeApplicationOctetStream`, `ContentTypeApplicationXWwwFormUrlEncoded`, `ContentTypeMultiPartFormData`,
  `ContentTypeTextPlain` are renamed `RequestContentType*`.
- Added: `api.EndPointTypeHTTPDownloadStreamV2`. Many errors are returned as they are instead of wrapped in
  `error occured` (error text only).
- Checked: commit subjects, GitHub release (no body), exported-API diff against v1.81.0, `api/e2ee.go`.

## v1.81.0 (2025-12-02)

- Added: end-to-end encrypted endpoint types `api.EndPointTypeHTTPEndToEndEncryptionV1` and `V2`, the hooks
  `api.OnE2EEPrekeyPack` and `OnE2EEPrekeyUnPack` that a consumer sets to serve them,
  `DXAPIEndPointRequest.EffectiveRequestHeader` and `EncryptionParameters`, `DXAPIEndPointType.String`,
  `utils/http.HeaderToJSON`, `HeaderToMapStringString`, `utils.GetStringFromMapStringString`.
- `DXAPIEndPointRequest.LocalData` is typed `utils.JSON` (was `map[string]any`; the same underlying type, so
  assignments still compile).
- No breaking change recorded (checked: commit subjects, GitHub release (no body), exported-API diff against
  v1.80.2).

## v1.80.2 (2025-11-26)

`go.mod` only (one line removed). No breaking change recorded (checked: GitHub release (no body), diff against
v1.80.1).

## v1.80.1 (2025-11-26)

- Security: request dumps written to the log (`RequestDump`, `RequestDumpAsString`) leave out the `Authorization`,
  `Proxy-Authorization`, `Cookie`, `Set-Cookie`, `X-Api-Key` and `X-Auth-Token` headers. Before this tag they were
  logged in full. GitHub release note: "Security fix".
- No breaking change recorded (checked: release note, exported API identical to v1.80.0, `api/api_endpoint_request.go`).

## v1.80.0 (2025-11-26)

- **BREAKING**: `api.DXAPIEndPointRequest.WriteResponseAsErrorMessage(statusCode, errorMsg, reasonMsg)` is renamed
  `WriteResponseAsErrorMessageNotLoggedAsError` and returns an `error` (always `nil`).
- Added: `utils.GetBoolFromKV`, `GetBytesFromKV`, `GetFloat64FromKV`, `GetInt64FromKV`, `GetIntFromKV`,
  `GetStringFromKV`, `GetUint64FromKV`, `GetVFromKV`.
- Build: `go.mod` declares `go 1.25.4` (was `go 1.25.3`).
- Checked: commit subjects, GitHub release (no body), exported-API diff against v1.79.0.

## v1.79.0 (2025-11-13)

- **BREAKING** (behaviour): parameters sent in the `X-Var` header are checked like body and query parameters: a
  missing mandatory parameter is answered `422` `MANDATORY_PARAMETER_NOT_EXIST:<name>`, an invalid value `422`.
  Before, `X-Var` values were taken without these checks.
- Changed: `object_storage.DXObjectStorage.UploadStream` creates the bucket when it does not exist; the storage
  account then needs the right to create buckets, or the upload fails with `FAILED_TO_CREATE_BUCKET`.
- No API change (checked: commit subjects, GitHub release (no body), exported API identical to v1.78.0, diff of
  `api/` and `object_storage/`).

## v1.78.0 (2025-11-09)

- **BREAKING**: package `remote_process/manager` is removed.
- Checked: commit subjects, GitHub release (no body), exported-API diff against v1.77.7.

## v1.77.7 (2025-11-02)

- Added: package `utils/crypto/rand`. Float and integer request parameters also accept Go integer values.
- No breaking change recorded (checked: commit subjects, GitHub release (no body), exported-API diff against
  v1.77.6).

## v1.77.6 (2025-10-29)

Log text only. No breaking change recorded (checked: GitHub release (no body), exported API identical to v1.77.5).

## v1.77.5 (2025-10-29)

- **BREAKING**: `log.DXLog.LogText2` (added in v1.66.0) is removed.
- **BREAKING** (behaviour): `table.DXTable.DoCreate`, and so `DXTable.RequestCreate`, no longer writes the `200`
  JSON response with the new id on success; the client gets no body from dxlib. Still so in v1.82.0; v1.90.0 answers
  again.
- Checked: GitHub release (no body), exported-API diff against v1.77.4, `table/table.go`.

## v1.77.4 (2025-10-29)

Same commit as v1.77.3. No breaking change recorded (checked: GitHub release (no body)).

## v1.77.3 (2025-10-29)

Dependency update only (`go.mod`). No breaking change recorded (checked: GitHub release (no body), exported API
identical to v1.77.2).

## v1.77.2 (2025-10-28)

`go.sum` only. No breaking change recorded (checked: GitHub release (no body), diff against v1.77.1).

## v1.77.1 (2025-10-28)

Dependency update only (`go.mod`). No breaking change recorded (checked: GitHub release (no body), diff against
v1.77.0).

## v1.77.0 (2025-10-28)

- Changed: database errors are wrapped with `ERROR_EXECUTING_NAMED_QUERY:<query>` and `ROWS_SCAN_ERROR`, so the SQL
  text appears in error messages and logs.
- No breaking change recorded (checked: commit subjects, GitHub release (no body), exported-API diff against
  v1.76.1).

## v1.76.1 (2025-10-27)

Dependency update only. No breaking change recorded (checked: GitHub release (no body), exported API identical to
v1.76.0, no Go file changed).

## v1.76.0 (2025-10-24)

- Changed: errors made with `github.com/pkg/errors` are formatted with `%+v` instead of `%w` in some messages (text
  only).
- No breaking change recorded (checked: commit subjects, GitHub release (no body), exported-API diff against
  v1.75.1).

## v1.75.1 (2025-10-14)

Dependency update only. Build: `go.mod` declares `go 1.25.3` (was `go 1.25.1`). No breaking change recorded
(checked: GitHub release (no body), exported API identical to v1.75.0, no Go file changed).

## v1.75.0 (2025-10-12)

- **BREAKING**: `api.DXAPIEndPointRequest.WriteResponseAsErrorMessage` takes a third string, `reasonMsg`.
- **BREAKING** (behaviour): `WriteResponseAndNewErrorf` sends the formatted message to the client in
  `reason_message` (from v1.58.0 to v1.74.0 it went to the log only).
- **BREAKING**: `table.DXTable2`, `DXRawTable2` and `DXProperyTable2` are removed from package `table`; use package
  `table2` through `DXTableManager.NewTable2`, `NewRawTable2`, `NewPropertyTable2`.
- Changed: the app also loads `database2` databases from the `storage` configuration and connects them at start, so
  each configured database gets a second set of connections.
- Added: `database.DXDatabase.Count`, `log.DXLog.WarnAndCreateError`, `table.DXTable.ShouldGetByIdNotDeleted`.
- Checked: commit subjects, GitHub release (no body), exported-API diff against v1.74.0, `app/app.go`.

## v1.74.0 (2025-09-19)

- Changed: `api.DXAPIEndPointRequest.PreProcessRequest` returns its errors as they are (no `error occured` wrapper).
- **BREAKING** (build): `go.mod` declares `go 1.25.1` (was `go 1.24.5`).
- No API change (checked: commit subjects, GitHub release body (a compare link only), exported API identical to
  v1.73.0).

## v1.73.0 (2025-09-08)

- **BREAKING**: `database_type.MySQL` is renamed `MariaDB`; its `String()` is `"mariadb"` (was `"mysql"`); the driver
  name stays `mysql`, and configuration accepts both `mysql` and `mariadb`.
- **BREAKING**: `api.DXAPIEndPointRequest.GetParameterValueAsArrayOfInt64` and `GetParameterValueAsArrayOfString`
  are renamed `GetParameterValueAsInt64s` and `GetParameterValueAsStrings`.
- **BREAKING**: `table.DXPropertyTable.GetAsStringDefault` is renamed `GetAsStringOrDefault` (and
  `GetAsIntOrDefault` is added).
- **BREAKING**: `utils` renames: `ArrayFloat64ToJSON` to `Float64sToJSON`, `ArrayInt64ToArrayString` to
  `Int64sToStrings`, `ArrayInt64ToJSON` to `Int64sToJSON`, `ArrayIntToJSON` to `IntsToJSON`,
  `ArrayOfStringIsContains` to `StringsIsContain`, `ArrayStringToJSON` to `StringsToJSON`,
  `GetMapValueFromArrayOfJSON` to `GetMapValueFromJSONs`, `IfStringInSlice` to `StringIsInSlice`,
  `StringArrayHasCommonItem` to `StringsHasCommonItem`.
- Fixed: the packages that did not compile in v1.66.0 to v1.72.0 (see v1.66.0) parse again.
- Checked: commit subjects, GitHub release empty, exported-API diff against v1.72.0, `gofmt -e` of every Go file.

## v1.72.0 (2025-07-11)

- Changed: `table.DXRawTable.RequestEdit` and `RequestEditByUid` return the edit error again (it was dropped from
  v1.61.0 on).
- Added: `Upsert` and `TxUpsert` on the table types, `database_type.PostgresSQLV2`, `utils/json.DeepMerge2`.
- Still broken: `database/protected/utils` and `sso` do not compile (see v1.66.0).
- Build: `go.mod` declares `go 1.24.5`.
- No breaking change recorded (checked: commit subjects, GitHub release empty, exported-API diff against v1.71.0).

## v1.27.12 (2025-06-19)

Maintenance tag on the v1.27 line (see v1.27.2). Removes the log line that printed the full connection string.
Exported API identical to v1.27.0. Checked: commit subject, GitHub release empty, diff of `database/database.go`.

## v1.27.11 (2025-06-19)

Same commit as v1.27.9.

## v1.27.10 (2025-06-19)

Same commit as v1.27.9.

## v1.27.9 (2025-06-19)

**Security**: `DXDatabase.GetConnectionString` logs the full connection string, password included, at `Info`
(also v1.27.10 and v1.27.11). Checked: diff of `database/database.go` against v1.27.8.

## v1.27.8 (2025-06-19)

**Security**: the "Connecting to Database ... done" log line prints the full connection string, password included.
Checked: diff of `database/database.go` against v1.27.7.

## v1.27.7 (2025-06-19)

Same commit as v1.27.6.

## v1.27.6 (2025-06-19)

**Security**: `GetConnectionString` logs the full connection string, password included, at `Info` (also
v1.27.7). `GetNonSensitiveConnectionString` returns `type://address/database` again. Checked: diff of
`database/database.go` against v1.27.5.

## v1.27.5 (2025-06-19)

**Security**: `GetNonSensitiveConnectionString` returns the full connection string, password included, and every
connect, disconnect and error log line prints it. Checked: diff of `database/database.go` against v1.27.4.

## v1.27.4 (2025-06-19)

Same commit as v1.27.3.

## v1.27.3 (2025-06-19)

Fixes the SQL Server connection string of v1.27.2 (a stray `;` before the options). Checked: diff of
`database/database.go`.

## v1.27.2 (2025-06-19)

- Maintenance tag branched from v1.27.0 (not from the main line), made after v1.71.0. Its tags v1.27.2 to v1.27.12
  touch only `database/database.go`; the exported API is identical to v1.27.0.
- **BREAKING** (behaviour): the SQL Server connection string becomes a URL,
  `sqlserver://user:password@address?database=name&<connection options>`, instead of the
  `server=...;port=...;user id=...;password=...;database=...;encrypt=disable` form, so `encrypt=disable` is no longer
  added: a server without TLS needs it in the database's connection options.
- Checked: commit subjects, GitHub release empty, diff of `database/database.go` against v1.27.0.

## v1.71.0 (2025-05-26)

- Added: `table.DXRawTable.FieldMaxLengths`; when set, string values longer than the limit are cut before writing.
- Still broken: see v1.66.0.
- No breaking change recorded (checked: commit subjects, GitHub release empty, exported-API diff against v1.70.0).

## v1.70.0 (2025-05-26)

Changes in `database2` and `table2` only (both still fail to compile, see v1.66.0). Build: `go.mod` declares
`go 1.24.3`. No breaking change recorded (checked: GitHub release empty, exported-API diff against v1.69.0).

## v1.69.0 (2025-04-14)

Dependency updates and changes in `database2` and `table2` only. Build: `go.mod` declares `go 1.24.2`. No breaking
change recorded (checked: GitHub release empty, exported-API diff against v1.68.0).

## v1.68.0 (2025-03-30)

- **BREAKING**: `db.IsConnectionError` (package `database/protected/db`) is removed. Added in its place:
  `CheckDatabaseError`, `IsDuplicateKeyError`, `IsErrorType`, `ReplaceErrorMessage`, `StackTraceError`; and
  `api.DXAPIEndPointRequest.WriteResponseAndLogAsErrorf`.
- **BREAKING** (behaviour): when an insert fails, `table.DXTable.DoCreate`, `table.DXRawTable.RequestDoCreate` and
  `table.DXPropertyTable.DoInsert` answer `409` with the database error text in `reason` and `reason_message`, and
  return `nil` (`DoInsert` returns `(0, nil)`). Before: a failed `DXTable` create was answered by the framework with
  `200` and an empty body (`RequestCreate` dropped the error, nothing was written); `DXRawTable.RequestDoCreate`
  already answered `409`, without the database error text, and returned the error; `DXPropertyTable.DoInsert`
  wrote nothing and returned `(0, err)`. A caller of `DoInsert` that checks `err` now carries on with id `0` after a
  failed insert. Other errors of `RequestCreate` are returned again (they were dropped in v1.61.0 to v1.67.0).
- Still broken: see v1.66.0.
- Checked: commit subjects, GitHub release empty, exported-API diff against v1.67.0, `table/`.

## v1.67.0 (2025-03-26)

Same commit as v1.66.0.

## v1.66.0 (2025-03-26)

- **Does not compile** in part: a quote-style rewrite left syntax errors. From v1.66.0 to v1.71.0 these packages fail
  to build: `database/protected/utils`, `database2`, `database2/db`, `database2/db/raw`, `database2/db/utils`, `sso`,
  `table2` (and `database2/sqlchecker` in v1.66.0 and v1.67.0); in v1.72.0 `database/protected/utils` and `sso`
  still fail. A consumer that imports any of them, directly or through another dxlib package, cannot build on these
  tags. v1.73.0 parses cleanly again.
- Added: `api.DXAPIEndPointRequest.WriteResponseAndLogAsError`, `log.DXLog.LogText2` (removed in v1.77.5),
  `utils.ArrayInt64ToArrayString`.
- Checked: commit subjects, GitHub release empty, exported-API diff against v1.65.0, `gofmt -e` of every Go file of
  v1.66.0 to v1.73.0 (for example `git show v1.66.0:sso/sso.go | gofmt -e`).

## v1.65.0 (2025-03-24)

- **BREAKING**: `log.DXLog.Error(text, err error)`, `Errorf(err error, text, ...any)` and
  `LogText(err error, severity, location, text, ...any)` take the error; `log.OnError` gains a first parameter,
  `errPrev error`.
- **BREAKING**: package `table2` is reshaped (`DXProperyTable2` is spelled `DXPropertyTable2` there).
- Added: `api.DXAPIEndPointRequest.RequestDumpAsString`.
- Checked: commit subjects, GitHub release empty, exported-API diff against v1.64.0, `log/log.go`.

## v1.64.0 (2025-03-20)

- Added: `api.DXAPIEndPointRequestParameterValue.ArrayChildren` and `IsArrayChildren`.
- No breaking change recorded (checked: commit subject, GitHub release empty, exported-API diff against v1.63.0).

## v1.63.0 (2025-03-17)

Same commit as v1.61.0. No breaking change recorded (checked: release notes empty, tree identical to v1.61.0).

## v1.62.0 (2025-03-17)

Same commit as v1.61.0. No breaking change recorded (checked: release notes empty, tree identical to v1.61.0).

## v1.61.0 (2025-03-17)

- Added: request parameter types `int64p` (whole number above 0), `float64p` and `float32p` (above 0), `float64zp`
  and `float32zp` (0 or above) in `api.DXAPIEndPointRequestParameterValue.Validate`.
- **BREAKING** (behaviour): `table.DXTable.RequestCreate`, `table.DXRawTable.RequestCreate`,
  `table.DXRawTable.RequestEdit` and `table.DXRawTable.RequestEditByUid` return `nil` when the create or edit
  fails: the error is wrapped and dropped. Still so up to v1.67.0; from v1.68.0 `RequestCreate` returns its
  errors again (a failed insert is answered `409` instead, see v1.68.0), and from v1.72.0 `RequestEdit` and
  `RequestEditByUid` do.
- Checked: release notes empty; exported API unchanged against v1.60.0; diff of `api/` and `table/`.

## v1.60.0 (2025-03-16)

- **BREAKING**: `FieldTypeMapping`, `DeformatIdentifier` and `DeformatKeys` move from
  `database/protected/utils` to `database/protected/db`.
- **BREAKING**: `db.Select`, `database.DXDatabase.Select`, `table.DXRawTable.Select` and
  `table.DXPropertyTable.Select` take one more argument after `limit`: `forUpdatePart any`. `table.DXTable.Select`
  does not change; `DXDatabaseTx.Select` and `dbtx.TxSelect` have had `forUpdatePart` since v1.35.0.
- **BREAKING**: `DXTableManager.NewTable`, `NewRawTable` and `NewPropertyTable` take an eighth string,
  `responseEnvelopeObjectName`.
- Added: packages `database2` (with `database_type`, `db`, `db/raw`, `db/utils`, `sqlchecker`, `utils`,
  `utils/sql_expression`) and `table2`, and `DXBaseTable`, beside the existing `database` and `table`.
- Checked: release notes empty; exported-API diff against v1.59.0.

## v1.59.0 (2025-03-08)

Same commit as v1.58.0. No breaking change recorded (checked: release notes empty, no file differs from v1.58.0).

## v1.58.0 (2025-03-08)

- **BREAKING**: package `rate_limiter` (added in v1.57.0) is removed; `endpoint_rate_limiter` replaces it.
- **BREAKING**: `api.DXAPI.NewEndPoint` takes two more arguments at the end: `requestMaxContentLength int64` and
  `rateLimitGroupNameId string`.
- **BREAKING**: `api.DXAPIEndPointRequest.WriteResponseAndNewErrorf` takes a `responseMessage string` between the
  status code and the format string. Behaviour: the caller now gets `responseMessage` (or the upper-case HTTP status
  text when it is empty); the formatted message goes only to the log and the returned error. dxlib's own calls in
  `api/` and `table/` almost all pass `""`, so its built-in errors (wrong method, parameter validation, a body over
  the size limit, which is answered `413` `REQUEST ENTITY TOO LARGE`) reach API clients as the bare upper-case
  status text.
- **BREAKING**: `db.RowsInfo.ColumnTypes` is removed; `table.DXRawTable.SelectOne` gains a `fieldNames` argument;
  `vault.DXVaultInterface` gains `ResolveAsBool`, `GetStringOrDefault`, `GetIntOrDefault`, `GetInt64OrDefault` and
  `GetBoolOrDefault` (a consumer type that implements the interface must add them).
- Checked: release notes empty; exported-API diff against v1.57.0.

## v1.57.0 (2025-02-26)

- **BREAKING**: `DXTableManager.NewTable`, `NewRawTable` and `NewPropertyTable` take a seventh string,
  `tableFieldNameForRowUid`.
- **BREAKING**: `_type.TypeCompatibiliyMappingStruct` (package `_type`, directory `type`) is renamed
  `TypeCompatibilityMappingStruct`.
- **BREAKING**: `db.ShouldCountQuery` takes its arguments as `[]any` instead of `any`.
- **BREAKING**: `vault.DXVaultInterface` gains `ResolveAsInt` and `ResolveAsInt64`. In `DXHashicorpVault` both
  panic when the vault value is not a number.
- Added: package `rate_limiter` (removed again in v1.58.0).
- Checked: release notes empty; exported-API diff against v1.56.0; `vault/vault.go`.

## v1.56.0 (2025-02-14)

Same commit as v1.55.0. No breaking change recorded (checked: release notes empty).

## v1.55.0 (2025-02-14)

Dependency update only (`go.mod`, `go.sum`; for example `firebase.google.com/go/v4` v4.15.1 to v4.15.2). No breaking
change recorded (checked: release notes empty, no Go file changed).

## v1.54.0 (2025-02-13)

Same commit as v1.51.0. No breaking change recorded (checked: release notes empty).

## v1.53.0 (2025-02-13)

Same commit as v1.51.0. No breaking change recorded (checked: release notes empty).

## v1.52.0 (2025-02-13)

Same commit as v1.51.0. No breaking change recorded (checked: release notes empty).

## v1.51.0 (2025-02-13)

Dependency update only (`go.mod`, `go.sum`). No breaking change recorded (checked: release notes empty, no Go file
changed).

## v1.50.0 (2025-02-13)

- **BREAKING** (build): `go.mod` declares `go 1.24.0` (was `go 1.23.4`); a consumer needs Go 1.24 or a toolchain
  that fetches it.
- Dependency update; no Go file changed. Checked: release notes empty, `go.mod`.

## v1.49.0 (2025-02-07)

- **BREAKING**: `table.DXRawTable.SelectOne` gains a `joinSQLPart any` argument.
- Added: package `auth/simple`.
- Checked: release notes empty; exported-API diff against v1.48.0.

## v1.48.0 (2025-01-12)

- **BREAKING**: in `database/protected/db`, `SelectCount`, `CountSelectOne` and `ShouldSelectCount` are renamed
  `Count`, `CountOne` and `ShouldCount` (same arguments).
- Checked: release notes empty; exported-API diff against v1.47.0-dev.

## v1.47.0-dev (2025-01-05)

Pre-release.

- **BREAKING**: `object_storage.DXObjectStorage.UploadStream` takes two more arguments: `disableMultipart bool,
  objectSize int64`.
- Checked: release notes empty; exported-API diff against v1.46.0-dev.

## v1.46.0-dev (2025-01-03)

Pre-release, same commit as v1.44.0. No breaking change recorded (checked: release notes empty).

## v1.45.0-dev (2025-01-03)

Pre-release, same commit as v1.44.0. No breaking change recorded (checked: release notes empty).

## v1.44.0 (2025-01-03)

- **BREAKING**: `table.DXTable.SelectOne` gains a `fieldNames []string` argument (its `Tx` and `Should` forms do
  not); `table.DXPropertyTable.SelectOne`, `ShouldSelectOne`, `TxSelectOne` and `TxShouldSelectOne` gain it too.
- **BREAKING**: `DXPropertyTable.GetAsInteger`, `SetAsInteger` and `TxSetAsInteger` are renamed `GetAsInt`,
  `SetAsInt` and `TxSetAsInt`.
- Added: package `time`.
- Checked: release notes empty; exported-API diff against v1.43.0.

## v1.43.0 (2024-12-31)

Same commit as v1.42.0. No breaking change recorded (checked: release notes empty).

## v1.42.0 (2024-12-31)

No breaking change recorded. Changes in `object_storage` and `utils/os`. Checked: release notes empty; exported-API
diff against v1.41.0 (no removed or changed declaration).

## v1.41.0 (2024-12-30)

No breaking change recorded. Changes in `object_storage`. Checked: release notes empty; exported-API diff against
v1.40.0 (no removed or changed declaration).

## v1.40.0 (2024-12-29)

Same commit as v1.39.0. No breaking change recorded (checked: release notes empty).

## v1.39.0 (2024-12-29)

- **BREAKING**: a `fieldTypeMapping` argument (`FieldTypeMapping`, from `database/protected/utils`) is added to
  `db.Select` (after the `*sqlx.DB`), the `db` and `dbtx` `NamedQuery*` and `QueryRows` functions, and
  `database.DXDatabase.Select` (after the table name), `SelectOne`, `ShouldSelectOne` and their `Tx` forms.
  `QueryRows` takes its
  arguments as `[]any` instead of `any`. `DXDatabase.Select` also gains `joinSQLPart any`, and its order-by
  argument becomes `db.FieldsOrderBy`.
- **BREAKING**: removed `database.DXDatabase.PropertyValue`, `DXDatabase.ShouldSelectCount`, `db.SelectOne` and the
  old `QueryPaging`.
- **BREAKING**: `table.DXTable.SelectOne` and `ShouldSelectOne` gain `joinSQLPart`; `DXTable.Select` changes from
  `(log, fieldNames *[]string, where, orderBy map[string]string, limit)` to `(log, fieldNames []string, where,
  joinSQLPart any, orderBy db.FieldsOrderBy, limit)`; `DXTable.SelectCount` is removed.
- **BREAKING**: `db.ExcludeSQLExpression` returns an `error` as well.
- Added: package `_type`, in directory `type`.
- Checked: release notes empty; exported-API diff against v1.38.0.

## v1.38.0 (2024-12-19)

No breaking change recorded. Changes in `database/protected/db` and `database/sqlchecker`. Checked: release notes
empty; exported-API diff against v1.37.0 (no removed or changed declaration).

## v1.37.0 (2024-12-16)

Dependency update only (`go.mod`, `go.sum`). No breaking change recorded (checked: release notes empty, no Go file
changed).

## v1.36.0 (2024-12-16)

No breaking change recorded. Changes in `database/sqlchecker` and `utils/jwt`. Checked: release notes empty;
exported-API diff against v1.35.0 (no removed or changed declaration).

## v1.35.0 (2024-12-14)

- **BREAKING**: `table.DXTable.TxSelect` takes one more argument at the end, `limit any`; `dbtx.TxSelect` and
  `database.DXDatabaseTx.Select` take it before their last argument, `forUpdatePart`.
- Checked: release notes empty; exported-API diff against v1.34.0.

## v1.34.0 (2024-12-13)

No breaking change recorded. Added: package `captcha`. Checked: release notes empty; exported-API diff against
v1.33.0 (additions only).

## v1.33.0 (2024-12-05)

Same commit as v1.32.0. No breaking change recorded (checked: release notes empty).

## v1.32.0 (2024-12-05)

- **BREAKING**: `messaging/fcm.Message` is removed.
- Added: package `state_diagram`. Its `*StateDiagram` did not satisfy its own `StateDiagramInterface` from this
  release on (BUG-096 in BUG_HISTORY.md, fixed much later).
- Checked: release notes empty; exported-API diff against v1.31.0; BUG_HISTORY.md.

## v1.31.0 (2024-11-25)

No breaking change recorded. Changes in `utils/json`. Checked: release notes empty; exported-API diff against
v1.30.0 (no removed or changed declaration).

## v1.30.0 (2024-11-24)

- **BREAKING**: package `database/universal_db` (added in v1.28.0) is removed.
- **BREAKING** (behaviour): every query run through `database/protected/db` and `dbtx` is checked by the new
  `database/sqlchecker` first, its SQL text and its argument values. A query it refuses fails with an error starting
  `SQL_INJECTION_DETECTED:`. Setting `sqlchecker.AllowRisk = true` turns the check off.
- Checked: release notes empty; exported-API diff against v1.29.0; `database/protected/db/db.go`,
  `database/sqlchecker/sqlchecker.go`.

## v1.29.0 (2024-11-22)

- **BREAKING**: `api.DXAPIUser.Name` is replaced by `FullName`, `LoginId` and `Uid`. Its JSON keys change from
  `id`, `name` to `id`, `uid`, `loginid`, `fullname`.
- **BREAKING** (behaviour): the `table` request handlers write `CurrentUser.LoginId` (before: `CurrentUser.Name`)
  into `created_by_user_nameid` and `last_modified_by_user_nameid`; left empty, those columns get `''`.
- **BREAKING**: `api.DXAPIAuditLogEntry`'s `UserID` and `UserName` are replaced by `UserId`, `UserUid`,
  `UserLoginId` and `UserFullName`.
- Added: package `database/protected/export`.
- Checked: release notes empty; exported-API diff against v1.28.0.

## v1.28.0 (2024-11-20)

- **BREAKING**: the request handlers of `table.DXTable` and `table.DXRawTable` are renamed with a `Request` prefix:
  `Create`, `Edit`, `List`, `Read`, `ReadByNameId`, `ReadByUtag`, `HardDelete`, `SoftDelete` become
  `RequestCreate`, `RequestEdit`, `RequestList`, `RequestRead`, `RequestReadByNameId`, `RequestReadByUtag`,
  `RequestHardDelete`, `RequestSoftDelete`.
- **BREAKING**: package `database/protected/sqlfile/sqlparser` is removed.
- **BREAKING**: `api.DXAPIAuditLogEntry` loses `Duration` and `RequestID`; `utils.DiffJsonFieldValues` becomes generic.
- Added: package `database/universal_db` (removed again in v1.30.0).
- Checked: release notes empty; exported-API diff against v1.27.0.

## v1.27.0 (2024-11-08)

- **BREAKING**: `database/protected/sqlfile` goes back to the v1.22.0 API (`SqlFile`, `New`, `Exec`,
  `Directory`). It drops `SQLFile`, `NewSQLFile`, `Execute`, `GetQueries`, `GetFiles`, `Clear` and the function
  `ExecuteSQL(db, sqlContent)`. The `sqlfile/sqlparser` package still has `SQLFile` with `NewSQLFile`, `File`,
  `Execute`, `GetQueries`, `GetFiles` and `Clear` (until v1.28.0), but no `ExecuteSQL`: nothing replaces running
  SQL given as a string.
- Checked: release notes empty; exported-API diff against v1.26.0.

## v1.26.0 (2024-11-03)

No breaking change recorded (checked: release notes empty, no file differs from v1.25.0).

## v1.25.0 (2024-11-03)

- **BREAKING**: the function `dbtx.TxUpdateOne` (`database/protected/dbtx`) and the method
  `database.DXDatabaseTx.UpdateOne` are removed.
- Checked: release notes empty; exported-API diff against v1.24.0.

## v1.24.0 (2024-11-03)

- **BREAKING**: `SQLPartOrderByFieldNameDirections` returns `(string, error)` instead of `string`.
- Checked: release notes empty; exported-API diff against v1.23.0.

## v1.23.0 (2024-11-01)

- **BREAKING**: `database/protected/sqlfile`: `SqlFile` becomes `SQLFile`, `New` becomes `NewSQLFile`,
  `Exec(db) ([]sql.Result, error)` becomes `Execute(db) error`, and `Directory` is removed (reverted in v1.27.0).
- Added: package `database/protected/sqlfile/sqlparser` (removed in v1.28.0).
- Checked: release notes empty; exported-API diff against v1.22.0.

## v1.22.0 (2024-10-28)

- **BREAKING**: `api.DXAPIEndPointRequestParameterValue.Validate` returns `error` instead of `bool`; its field
  `ErrValidate` is removed.
- Checked: release notes empty; exported-API diff against v1.21.0.

## v1.21.0 (2024-10-25)

- **BREAKING**: `api.DXAPIEndPointRequestParameterValue.SetRawValue` takes a second argument, `variablePath string`.
- Checked: release notes empty; exported-API diff against v1.20.0.

## v1.20.0 (2024-10-21)

No breaking change recorded. Changes in `object_storage` and `redis`. Checked: release notes empty; exported-API diff
against v1.19.0 (no removed or changed declaration).

## v1.19.0 (2024-10-17)

- **BREAKING**: `db.DeleteWhereKeyValues` and `db.UpdateWhereKeyValues` are renamed `Delete` and `Update` (same
  arguments); likewise `TxDeleteWhereKeyValues` and `TxUpdateWhereKeyValues` in `dbtx`.
- **BREAKING**: `dbtx.TxUpdateOne` and `database.DXDatabaseTx.UpdateOne` return `sql.Result` instead of a JSON row
  (`utils.JSON`).
- Checked: release notes empty; exported-API diff against v1.18.0.

## v1.18.0 (2024-10-15)

No breaking change recorded. Changes in `database/protected/sqlfile`. Checked: release notes empty; exported-API diff
against v1.17.0 (no removed or changed declaration).

## v1.17.0 (2024-10-14)

- **BREAKING**: `dbtx.TxSelectWhereKeyValuesRows` is renamed `TxSelect`; `table.DXTable.TShouldSelectOne` is
  renamed `TxShouldSelectOne`.
- **BREAKING**: `utils.JSONToMapStringString` returns only the map (no `error`); the checking form is the new
  `ShouldStrictJSONToMapStringString`.
- Added: package `messaging/fcm`.
- Checked: release notes empty; exported-API diff against v1.16.0.

## v1.16.0 (2024-10-02)

- **BREAKING**: `api.DXAPI.NewEndPoint` takes one more argument at the end: `privileges []string`.
- **BREAKING** (behaviour): `database.DXDatabase.ExecuteFile` runs a SQL file statement by statement, and only for
  the `sqlserver` and `postgres` drivers; any other driver, or a statement that fails, stops the program with a
  fatal log.
- Added: package `database/protected/sqlfile`.
- Checked: release notes empty; exported-API diff against v1.15.0.

## v1.15.0 (2024-09-30)

- **BREAKING**: the database and table `Must*` functions are renamed `Should*` (same arguments, same body):
  `DXDatabase.MustSelectOne`, `DXDatabaseTx.MustSelectOne`, and in `db` `MustNamedQueryRow`, `MustNamedQueryId`,
  `MustSelectWhereId`, `MustSelectOne`, and `DXTable.MustGetById`, `MustGetByNameId`, `MustSelectOne`. The `Tx`
  forms too: `dbtx.TxMustNamedQueryIdBig`, `TxMustNamedQueryRow`, `TxMustSelectOne` become `TxShould...`;
  `DXTable.TxMustGetById`, `TxMustGetByNameId` become `TxShouldGetById`, `TxShouldGetByNameId`; and
  `DXTable.TxMustSelectOne` becomes `TShouldSelectOne` (no `x`; v1.17.0 renames it `TxShouldSelectOne`).
  `redis.DXRedis.MustGet` and the `utils` helpers `MustGetInt64` and `MustConvertToInterfaceStringFromAny` keep
  their names.
- Behaviour: a time request parameter is also accepted with a space instead of the `T` between date and time.
- Checked: release notes empty; exported-API diff against v1.14.0; `api/api_endpoint_request_parameter_value.go`.

## v1.14.0 (2024-09-25)

- **BREAKING** (behaviour): a request whose HTTP method differs from the endpoint's is answered `405` with
  `METHOD_NOT_ALLOWED:<got>!=<want>` (an `OPTIONS` request gets `200` with an empty body, as the CORS middleware
  already answered it).
- Checked: release notes empty; `api/api.go`, `api/api_endpoint_request.go`.

## v1.13.0 (2024-09-23)

- **BREAKING**: `FormatIdentifier`, `DeformatIdentifier`, `DeformatKeys` and `PrepareArrayArgs` move from
  `database/protected/db` to the new package `database/protected/utils`.
- Checked: release notes empty; exported-API diff against v1.12.0.

## v1.12.0 (2024-09-23)

No breaking change recorded. Changes in `database` and `database/protected/dbtx`. Checked: release notes empty;
exported-API diff against v1.11.0 (no removed or changed declaration).

## v1.11.0 (2024-09-23)

Release notes: "Bug fix wrong http status code when edit and deleting record".

- **BREAKING**: `table.DXTable.MustGetByNameId` takes the name id as a `string` (was `id int64`);
  `DXTable.TxMustGetById` takes the id as an `int64` (was `code string`).
- Checked: release notes; exported-API diff against v1.10.0.

## v1.10.0 (2024-09-23)

- **BREAKING**: `MergeMapExcludeSQLExpression` and `SQLPartInsertFieldNamesFieldValues` take a `driverName string`.
- Checked: release notes empty; exported-API diff against v1.9.0.

## v1.9.0 (2024-09-23)

Release notes: "Fix Oracle select".

- **BREAKING**: `db.ExcludeSQLExpression` and the `SQLPart*` builders take a `driverName string`.
- Added: `database.DXDatabase.TransactionBegin`.
- Checked: release notes; exported-API diff against v1.8.0.

## v1.8.0 (2024-09-20)

No breaking change recorded. Changes in `api`. Checked: release notes empty; exported-API diff against v1.7.0 (no
removed or changed declaration).

## v1.7.0 (2024-09-19)

No breaking change recorded. Changes in `log`. Checked: release notes empty; exported-API diff against v1.6.0 (no
removed or changed declaration).

## v1.6.0 (2024-09-19)

Release notes: "Update Oracle Insert support".

- **BREAKING**: `api.DXAPIUser.ID` is renamed `Id`.
- **BREAKING** (behaviour): the column names in every query result are unquoted and lower-cased
  (`db.DeformatKeys`), for every driver.
- Behaviour: an Oracle insert upper-cases the table name and the returned id column.
- Checked: release notes; exported-API diff against v1.5.0; `database/protected/db/db.go`.

## v1.5.0 (2024-09-11)

No breaking change recorded. Changes in `api`, `app`, `configuration`, `object_storage`, `redis`. Checked: release
notes empty; exported-API diff against v1.4.0 (no removed or changed declaration).

## v1.4.0 (2024-09-11)

- **BREAKING**: the module path changes from `dxlib/v3` to `github.com/donnyhardyanto/dxlib`; every import changes.
- Checked: release notes empty; `go.mod` of v1.3.0 and v1.4.0.

## v1.3.0 (2024-09-11)

The first tag. Module path `dxlib/v3`. No GitHub release; nothing earlier to compare with.
