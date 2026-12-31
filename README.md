# dxlib

dxlib is a Go library for building backend services. It provides an HTTP API server with typed endpoint
parameters, OpenAPI reading and writing and end-to-end encryption; connections to PostgreSQL, MySQL and
MariaDB, Oracle and SQL Server behind one table abstraction; structured logging; configuration files with
sensitive-value masking; Redis with rate limiting, sessions and single sign-on; an OpenID Connect sign-in
client (authorization code with PKCE, for web and native apps, package `auth/oidc`); a TLS policy for servers and
clients; a streaming writer and a hardened reader of `.xlsx` files; OpenTelemetry metrics; object storage;
and the small utilities those share. [LIBRARY.md](LIBRARY.md) lists every package and exported identifier,
and <https://pkg.go.dev/github.com/donnyhardyanto/dxlib> renders the reference documentation. Consumers
import it by module path and pin a release tag in their `go.mod`.

Released under the MIT License; see [LICENSE](LICENSE). Third-party credits are in [NOTICE](NOTICE).

- [CHANGELOG.md](CHANGELOG.md): every release, newest first, with each breaking change marked **BREAKING**.
- [MIGRATION.md](MIGRATION.md): how to move a consumer from any old version to the latest, one breaking release at a
  time, with how to detect each change, the before and after code, and the data steps.

[]: # with the following snippet from README.md:
[]: # # dxlib

## Behaviour changes

Every change a consumer can notice, newest release first: what it did before, what it does now, who is
affected and what to do. The `BUG-NNN` entries in [BUG_HISTORY.md](BUG_HISTORY.md) hold the detail. For the steps
to follow when you upgrade, by version, see [MIGRATION.md](MIGRATION.md); [CHANGELOG.md](CHANGELOG.md) lists every
release.

### Next release after v1.141.0

- **BUG-158: a WebSocket endpoint of `api` checks which website opens it. Breaking for a service with a list that
  misses one of its websites.** Before: a page of any website could open it. Now: with `cors-allowed-origins` set to a
  list, a page of a website that is not in the list and not of the same host as the service gets 403 before any
  middleware, and the log names the website (`WEBSOCKET_ORIGIN_REFUSED`). Affected: a service that has a list and opens
  a WebSocket from a website that is not in it, its own page included when a proxy changes `Host`. Do: add that website
  to `cors-allowed-origins`. Details: MIGRATION.md, "Unreleased".
- **BUG-159: a `cors-allowed-origins` that is not a text stops the start of an `api`. Breaking for a service that has
  one.** Before: a JSON array, a number or `null` was dropped without a message, and with no list set in the program
  every website was allowed. Now: the process stops with `CORS_CONFIG_ERROR`, which names the key and the type.
  Affected: a service with such a value, also one without a WebSocket endpoint. Do: write the websites as one text with
  commas, or remove the key. Details: MIGRATION.md, "Unreleased".
- **BUG-161: a setting of an `api` that cannot be read stops the start. Breaking for a service that has one.** Before:
  for `enable-browser-security-headers`, `problem-details`, `omit-server-error-cause`, `echo-raw-request`,
  `writetimeout-sec`, `readtimeout-sec` and `problem-type-base-uri`, a value of the wrong type gave the default without
  a message. Now: the process stops with `API_CONFIG_ERROR`, which names the key and the type. Affected: a service with
  such a value, for example a timeout written as the text `"30"`, or `null`. Do: correct the value or remove the key.
  Details: MIGRATION.md, "Unreleased".
- **BUG-160: `secure_memory` `Get` returns an error for a secret that memguard has purged. Breaking for a program that
  goes on after a purge.** Before: for a secret stored with `Store` or `StoreFromVault`, `Get` and `MustGet` returned
  empty data and no error after `memguard.Purge` or a recovered panic of memguard. Now: `Get` returns
  `SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED` and `MustGet` ends the process. Affected: a program that reads such a
  secret after a purge. Do: store the secret again first. Details: MIGRATION.md, "Unreleased".
- **BUG-162: `secure_memory` gives an error, not empty data, when memguard purges during a read.** Before: `Get` of a
  secret stored with `StoreEnclave`, `StoreEnclaveFromVault` or `Secure`, and `SecureValue.Resolve`, could return empty
  data and no error at that moment. Now: they return `SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED`. Affected: a program
  that purges while it reads a secret. Do: handle the error of the read. Details: MIGRATION.md, "Unreleased".
- **BUG-163: the same for `Get` of a secret stored with `Store` or `StoreFromVault`.** Before: a purge during the read
  could give a secret of which a part was zero bytes, and no error. Now: the same error. Affected and Do: as BUG-162.
- **BUG-164: a purge of memguard while `secure_memory` decrypts a secret gives an error.** Before: a panic of memguard,
  or `fatal error: fault`, which ends the program. Now: `Get`, `Use` and `SecureValue.Resolve` return
  `SECURE_MEMORY_ENCLAVE_OPEN_ERROR`. Affected: a program that purges while it reads a secret stored with
  `StoreEnclave`, `StoreEnclaveFromVault` or `Secure`, or that recovers a panic of memguard. Do: handle the error of the
  read and store the secrets again. Details: MIGRATION.md, "Unreleased".
- **BUG-171: `secure_memory` returns an error when the process has too little locked memory. Breaking for a service very
  near its limit (`ulimit -l`).** Before: a read or a store of a secret in an Enclave could wait for ever, and
  `app.Stop()` with it, or every secret was lost. Now: `Get`, `Use`, `SecureValue.Resolve` and `StoreEnclave` return
  `SECURE_MEMORY_NOT_ENOUGH_LOCKED_MEMORY`, the secrets stay, and `MustGet` and `Secure` end the process. Affected: a
  service with less than 4 free pages and the pages of the data. Do: raise the limit. Details: MIGRATION.md,
  "Unreleased".
- **BUG-165: the span of a failed `redis` call does not have the key. Breaking for an alert that reads the status
  text.** Before: with OpenTelemetry on, the status was the text of the returned error, with the key of the session or
  token in it. Now: `redis <operation>: <reason>`, without the key and the value. The returned error does not change.
  Affected: an alert or a search on the old text; stored traces, which can have keys of sessions. Do: change the rule, and
  delete the old spans or end the sessions. Details: MIGRATION.md, "Unreleased".
- **BUG-166: the span of a database call has no value of a row or of the SQL text. Breaking for an alert that reads the
  status text or `db.statement`.** Before: with OpenTelemetry on, the status of a failed call was the text of the
  returned error, with the SQL text and the value that the server quotes, and `db.statement` was the SQL text as it was.
  Now: the status is `database <operation>: <reason>` with the error code, and `db.statement` has `?` in place of each
  text and number and of the value of a setting, also for a call that succeeds, and it ends before the arguments of a
  procedure on SQL Server. The returned error does not change. Affected: an alert or a search on the old texts; code
  that calls `db.DbOtelStart` with a `$1` in the query; stored traces, which can have values. Do: change the rule, call
  `db.DbOtelStartForDriver`, and delete the old spans. Details: MIGRATION.md, "Unreleased".
- **BUG-167: the span of a failed upload or download has no path of the object. Breaking for an alert that reads the
  status text.** Before: with OpenTelemetry on, the status was the text of the error, with the bucket and the path in it.
  Now: `object_storage <operation>: <reason>`, with the HTTP status and the error code of the S3 server. The returned
  error does not change. Affected: an alert or a search on the old text; stored traces, which can have private paths. Do:
  change the rule, and delete the old spans. Details: MIGRATION.md, "Unreleased".
- **BUG-168: the spans and the metrics of a database call name the real engine. Breaking for a dashboard that filters on
  `postgresql`.** Before: with OpenTelemetry on, `db.system` and `peer.service` were `postgresql` for each engine. Now:
  `postgresql`, `mariadb`, `mssql` or `oracle`, and `other_sql` for `db.DbOtelStart`, which does not know the engine.
  Affected: a rule or a dashboard for a service on MariaDB, SQL Server or Oracle, or for a program that calls
  `db.DbOtelStart`. Do: change the rule. Details: MIGRATION.md, "Unreleased".
- **BUG-169: no span of a request or of an outbound HTTP call has the path of the URL. Breaking for a rule that reads
  `http.url`, `url.path`, the route of a `CONNECT` request or the status text of an outbound call.** Before: with
  OpenTelemetry on, an object name or an id in a path was in the trace. Now: `http.url` of an endpoint is its registered
  URI, `url.path` is `[the path is left out]`, the span around the server has no route for `CONNECT`, `http.url` of an
  outbound call is the scheme and the host, and its status is `http client <method>: <reason>`.
  The returned error does not change. Affected: an alert or a search on the old values; stored traces, which can have
  private paths. Do: use `http.route` or the span name in the rule, and delete the old spans. Details: MIGRATION.md,
  "Unreleased".
- **BUG-170: the span of a failed Vault read has no text of the server. Breaking for an alert that reads the status
  text.** Before: with OpenTelemetry on, the status was the text of the error, with the URL and what the server wrote.
  Now: `vault READ: <reason>`, with the HTTP status. The returned error does not change. Affected: an alert or a search on
  the old text. Do: change the rule. Details: MIGRATION.md, "Unreleased".
- **BUG-172: an encrypted answer of `api` that cannot be encrypted ends the request.** Before: on an endpoint with end to
  end encryption, the handler ran for a caller that a middleware had refused, when that refusal could not be encrypted,
  and the audit log got the status 0 or 200. Now: the handler does not run, and the audit log gets 400 or 422. The caller
  gets the same status as before. Affected: a service with an endpoint of type `EndToEndEncryptionV2`, `V3` or `V4`. Do:
  look for `ERROR_PACK` in the old logs, and check what those requests changed. Details: MIGRATION.md, "Unreleased".
- **BUG-173: `api` masks passwords and tokens in every refusal, in the log of outbound calls and in request dumps.
  Breaking for a rule that reads those texts.** Before: a refusal of a parameter such as `password` could have its value,
  in the log and in the answer, and the Debug lines of an outbound call had its query and its bodies as they were. Now:
  a credential is `***REDACTED***`, also in the user part of a URL, and an outbound body that is not JSON or a form is
  written as its size and type. The error of an outbound URL that does not parse has other words. Not masked: a password
  or a token with a `/`, `?` or `#` that is not escaped, when the URL still parses and has a host, with a part of it there.
  Affected: a test, an alert or a search on the old texts; stored logs, which can have secrets. Do: delete the old logs or
  limit who reads them, and change a token that was logged. Details: MIGRATION.md, "Unreleased".
- **BUG-174: a WebSocket endpoint of `api` answers and logs a refusal. Breaking for a client that takes an empty 200 as a
  refusal.** Before: an error of a middleware or of `OnExecute` gave an empty 200 and no log line, the middlewares found
  no headers in `EffectiveRequestHeader`, and the audit log got the status 0. Now: the caller gets 400 or 500 with the
  cause, the error is in the log, the headers are there, and the audit log gets 101 or the real status. Affected: a
  service with a WebSocket endpoint. Do: check the clients and the reports on the audit log. Details: MIGRATION.md,
  "Unreleased".
- **BUG-175: `api` closes a WebSocket connection after a panic in its handler.** Before: the connection stayed open and
  nobody read it. Now: the client gets the end of the connection and can connect again. Affected: a service with a
  WebSocket endpoint whose handler panics. Do: nothing, when the client connects again. Details: MIGRATION.md,
  "Unreleased".
- **BUG-176: a broadcast reaches the WebSocket clients from each copy of the endpoint.** Before: `WSBroadcast` on the
  endpoint that `NewWSEndPoint` or `FindEndPoint` returned reached nobody. Now: it reaches the connected clients.
  Affected: a service that calls `WSBroadcast` or `WSClients` outside a handler. Do: remove a way around the fault, if
  there is one. Details: MIGRATION.md, "Unreleased".
- **BUG-177: `api` getters return the error of a missing mandatory parameter.** Before: the caller got 422 and the handler
  got no error, so it went on. Now: the handler gets the error. Affected: only a service that makes entries in
  `ParameterValues` itself. Do: declare a parameter that has a default as optional. Details: MIGRATION.md, "Unreleased".
- **BUG-178: `api` answers 500 when JSON cannot hold the answer.** Before: NaN or an infinity in an answer gave an empty
  200, and a refusal of that kind let the handler run. Now: 500 with the reason, and an error in the log. Affected: a
  service whose answers can hold such a value. Do: search the log for `ERROR_AT_MARSHAL_JSON` and correct the value.
  Details: MIGRATION.md, "Unreleased".
- **BUG-179: `api` traces and counts a panicked request with status 500.** Before: the log line `route_end`, the trace and
  the request metric had status 0. Now: they have the 500 that the caller got, and the line has the text of the panic.
  Affected: a service whose monitor counts requests by status. Do: check the limits of the alarms. Details:
  MIGRATION.md, "Unreleased".
- **BUG-180: `api` logs the errors of the audit hooks and of a shutdown.** Before: these errors left no line in the log.
  Now: `AUDIT_LOG_START_ERROR`, `AUDIT_LOG_USER_IDENTIFIED_ERROR`, `AUDIT_LOG_END_ERROR` and
  `API_SHUTDOWN_NOT_COMPLETE` name the reason. Affected: a service with audit hooks. Do: search the log for these names
  after the upgrade. Details: MIGRATION.md, "Unreleased".
- **BUG-181: `api` deletes the temporary files of an upload.** Before: with OpenTelemetry, New Relic or an
  `OuterMiddleware` that copies the request, each upload of more than 10 MiB left its files on the disk. Now: they are
  deleted when the request ends. Affected: a service that takes such uploads. Do: delete the old `multipart-*` files in
  the temp folder one time. Details: MIGRATION.md, "Unreleased".
- **BUG-182: `api` keeps the digits of a number in a `map-string-string` parameter.** Before: 12345678 became
  `1.2345678e+07`. Now: it becomes `12345678`. Affected: a service with such a parameter whose clients send numbers. Do:
  correct saved texts with an exponent. Details: MIGRATION.md, "Unreleased".
- **BUG-183: `api` can wait for running requests at a stop.** Before: a stop signal cut each request that still ran. Now:
  an API with the new setting `shutdown-timeout-sec` waits this number of seconds at most. Affected: only a service that
  sets it. Do: set it below the kill time of the host, for example 8 with Podman, or 4 when OpenTelemetry is on, since
  its stop can take 5 seconds more. Details: MIGRATION.md, "Unreleased".
- **BUG-184: `databases/models` reads each value under its own name.** Before: `SelectOne` and `SelectMany` of a
  `ModelDBTable` could mix the names of fields with the same `Order`. Now: each value is under its own name. Affected: a
  service that calls them with such fields. Do: check data saved from such a read. Details: MIGRATION.md, "Unreleased".
- **BUG-185: the error of a failed SELECT hides the searched values.** Before: the log and the 500 answer held each value
  of the WHERE, for example a session token or an email. Now: the log masks the values of sensitive names, and the answer
  shows no value. Affected: a service that reads the text of this error. Do: search your log rules for `failed to execute
  SELECT`. Details: MIGRATION.md, "Unreleased".
- **BUG-186: a delete builder with no condition is refused. Breaking.** Before: it deleted every row of the table. Now: an
  error with the name of the table, and nothing is sent. Affected: a service that uses the delete builder and can leave
  the condition out. Do: to empty a table on purpose, add `And("1=1")`. Details: MIGRATION.md, "Unreleased".
- **BUG-187: `VaultMapString` refuses a key that is not in Vault. Breaking.** Before: the placeholder itself, or the value of a
  shorter key, was used with no error. Now: an error with the name of the key and the path. Affected: a service with a
  wrong name in its configuration. Do: compare the names with the keys in Vault, above all a name with `-` or `.` in it:
  such a missing key can still give the value of a shorter key. Details: MIGRATION.md, "Unreleased".
- **OpenTelemetry v1.48.0: the scheme of the OTLP endpoint decides on TLS. Breaking, security.** Before:
  `OTEL_EXPORTER_OTLP_INSECURE` won over the scheme of `OTEL_EXPORTER_OTLP_ENDPOINT`. Now: the scheme wins, so `http://`
  with `false` goes from TLS to plain text, with no error, and `https://` with `true` goes from plain text to TLS. The
  `TRACES` and `METRICS` forms work in the same way. Affected: a service with OpenTelemetry on that sets both variables
  to opposite values. Do: write the scheme that you want, and remove the `_INSECURE` variable. Details: MIGRATION.md,
  "Unreleased".
- **OpenTelemetry v1.48.0: a stop waits for a trace collector that does not answer. Breaking.** Before: a stop with the
  collector down ended at once. Now: it takes up to 5 seconds more. Affected: a service with OpenTelemetry on that stops
  while nothing listens at the address of the collector. Do: give the service 5 seconds more before the host kills it, or
  set `OTEL_EXPORTER_OTLP_TRACES_TIMEOUT` to 2000. Details: MIGRATION.md, "Unreleased".
- **BUG-231: a stop sends the last metrics also when the trace collector does not answer.** Before: the traces came first
  and could use the whole 5 seconds of the stop. Now: both are sent at the same time, in the same 5 seconds. Affected: a
  service with OpenTelemetry on. Do: nothing. Details: MIGRATION.md, "Unreleased".
- **OpenTelemetry v1.48.0: `OTEL_GO_X_CARDINALITY_LIMIT` has no effect. Breaking.** Before: it set the number of attribute
  sets that each instrument keeps. Now: the limit is always 2000, and the sets above it are counted together. Affected:
  a service with OpenTelemetry on that sets it. Do: remove the variable, and check the metrics with more sets. Details:
  MIGRATION.md, "Unreleased".
- **BUG-233: `api.RedactErrorText` masks the whole password of a URL. Breaking for a rule that reads those texts.** Before:
  an error answer of `api` could have a part of a URL password with a `/` or an `@` in it, or the whole of it, also for
  `redis://:password@host`. Now: it is `***REDACTED***`, except in the few kinds of text that
  BUG_HISTORY.md names under "What stays" of BUG-233. A URL with a port loses the port and the path when an `@` comes
  before the next white space or before its closing quote, or when it does not parse. Affected: a test, an alert or a
  client that reads a URL in an error answer. Do: change a password that such an answer showed. Details: MIGRATION.md,
  "Unreleased".
- **BUG-234: an update with validation reads `is_deleted` as a bool or a number. Breaking for a table with another type.**
  Before: in `DXTable.DoUpdateWithValidation`, `RequestEditWithValidation` and `RequestEditByUidWithValidation`, a value
  that is not a Go `bool` counted as not deleted, also the number that MariaDB and Oracle give. Now: each number but 0 is
  a deleted row and gives 404, and a text or bytes stop the update with an error. The statement that reads the row
  left out a deleted row before too. Affected: a table whose `is_deleted` is a text, a `DECIMAL` of MariaDB or SQL
  Server, or a `BIT(1)` of MariaDB. Do: change the type of the column. Details: MIGRATION.md, "Unreleased".
- **BUG-235: `NotDeleted` of the query builders works on an Oracle version without a SQL boolean type.** Before: it wrote
  `is_deleted = false`, which Oracle 21c refuses with `ORA-00904`. Now: `is_deleted = 0`, as on SQL Server. Affected: a
  service on Oracle that calls `NotDeleted`. Do: nothing. Details: MIGRATION.md, "Unreleased".
- **BUG-188: every filter operator refuses a column that no list of the table names. Breaking.** Before: on a table with no
  filter list, `gt`, `between`, `is_null` and seven more were accepted on every column, also a hidden one. Now: an error, as
  for `eq`. Affected: a table with no `FilterableFieldNames`. Do: name the columns that callers filter on. Details:
  MIGRATION.md, "Unreleased".
- **BUG-189: the start-up log masks a password in every type of map and list. Breaking.** Before: a password in a
  `map[string]string`, a `[]map[string]any` or a YAML map with number keys was readable. Now: it is masked. Affected: a service
  with a secret in such a map. Do: change a secret that an old log holds. Details: MIGRATION.md, "Unreleased".
- **BUG-190: the sensitive names of each `NewIfNotExistConfiguration` caller count.** Before: those of a second caller had no
  effect, and the start-up log showed the values. Now: they are masked. Affected: two callers with one configuration. Do:
  change a secret that an old log holds. Details: MIGRATION.md, "Unreleased".
- **BUG-191: a lost database connection leaves one pool, not many. Breaking.** Before: each caller that saw the lost connection
  opened a pool, and the old ones stayed open. Now: one attempt at a time, and the replaced pool is closed. Affected: code
  that keeps `Connection` or `PgxPool` in its own variable. Do: read the field at each use. Details: MIGRATION.md,
  "Unreleased".
- **BUG-192: OpenTelemetry on without its setup does not panic.** Before: a program with `OTEL_EXPORTER_OTLP_ENDPOINT` set
  that does not call `SetupOpenTelemetry` stopped at its first query or HTTP call. Now: it works, with no metrics. Affected:
  tools that do not use `app`. Do: nothing. Details: MIGRATION.md, "Unreleased".
- **BUG-193: an empty list of allowed values gives no rows. Breaking.** Before: `InInt64`, `InStrings`, `ArrayContainsAnyInt64`,
  the same of `ConditionGroup` and the filter operator `in` gave every row for an empty list. Now: none. Affected: a call with
  a list that can be empty. Do: to mean "all", leave the call out. Details: MIGRATION.md, "Unreleased".
- **BUG-194: the filter `not_in` works for a request.** Before: every list of a request gave an error. Now: a list that `in`
  accepts works, and the error for another list names the wrong value (BUG-230). Affected: callers that send `not_in`. Do: nothing. Details: MIGRATION.md, "Unreleased".
- **BUG-195: a filter list with a value that cannot be asked for is refused. Breaking.** Before: a fraction was cut, a value of
  another kind was left out, and a null became text. Now: an error that names the column and the position. Affected: callers
  that send such a list. Do: send only texts, or only whole numbers. Details: MIGRATION.md, "Unreleased".
- **BUG-196: an edit with validation answers the row of the view. Breaking.** Before: every column of the table, also one that
  the view hides. Now: the columns that a read answers. Affected: `DoUpdateWithValidation` and its request handlers of `DXTable`
  on a table with a view. Do: add a column that a page needs to the view. Details: MIGRATION.md, "Unreleased".
- **BUG-197: a select with encrypted columns refuses a join text that it cannot read in full. Breaking.** Before: a part such
  as `AND b.owner_id = 5` was left out with no error, so more rows came back. Now: an error. Affected: selects on a table with
  encrypted columns with such a join text. Do: move the condition to a view. Details: MIGRATION.md, "Unreleased".
- **BUG-198: a create, and an edit with validation, encrypt the declared columns. Breaking.** Before: `DoInsert`, the `DoCreate`
  functions and `DoUpdateWithValidation` sent a value of `EncryptionColumnDefs` as plain text. Now: they encrypt it, as `DoUpdate`
  does. Affected: tables with `EncryptionColumnDefs`. Do: look for stored plain values and encrypt them. Details: MIGRATION.md,
  "Unreleased".
- **BUG-199: the masking walks structs, pointers and raw JSON. Breaking.** Before: `MaskForLog` and `MaskForAnswer` left a
  password in such a value as it was. Now: it is masked, and the value comes back as a map. `PrettyPrint` prints no data, and
  the error of `GetBool` holds no value. Affected: services that give such values to them. Do: read the result as a map.
  Details: MIGRATION.md, "Unreleased".
- **BUG-200: an empty encryption key or hash salt is refused. Breaking.** Before: a warning in the log, and the statement ran with
  an empty key. Now: the error `TX_SET_SESSION_KEY_VALUE_IS_EMPTY`. Affected: services whose key or salt is empty. Do: look for
  the warning `resolved value is EMPTY` in the old logs, and encrypt such rows again. Details: MIGRATION.md, "Unreleased".
- **BUG-201: an envelope with a time in the future is refused. Breaking.** Before: `UnpackLVPayload` accepted any time in the
  future. Now: a time more than `PayloadUnpackTTL` (5 minutes) ahead is the error `TIME_IN_THE_FUTURE`. Affected: devices whose
  clock is ahead. Do: tell such a user to correct the clock. Details: MIGRATION.md, "Unreleased".
- **BUG-202: a select with the text `FOR UPDATE` locks the rows. Breaking.** Before: only `true` locked; the text was left out with
  no error. Now: the text locks too, and another text is the error `FOR_UPDATE_NOT_SUPPORTED`. Affected: services that give a
  text as `forUpdatePart`. Do: check `TxSelect` calls with a lock on a view. Details: MIGRATION.md, "Unreleased".
- **BUG-203: two selects no longer panic.** Before: `TxSelectWithBuilderAuto` as the first call on a table with encrypted columns,
  and a select with a join that is not a string, ended in a panic. Now: the first one works, and the second one is the error
  `JOIN_TYPE_NOT_SUPPORTED`. Affected: services that use them. Do: nothing.
- **BUG-204: a write that the database refuses for a value of the client answers 409 or 422. Breaking.** Before: an insert, a create
  with validation, an edit and a hard delete answered 500 for a duplicate key or a broken constraint. Now: the same answers as
  `DoCreate`. Affected: clients that expect 500 there. Do: read 409 and 422. Details: MIGRATION.md, "Unreleased".
- **BUG-205: an edit or a hard delete of a missing row answers 404. Breaking.** Before: `DXRawTable` and `DXTableAuditOnly` answered
  500. Now: 404 with `RECORD_NOT_FOUND`, as a read and `DXTable` do. Affected: clients that expect 500 there. Do: read 404.
  Details: MIGRATION.md, "Unreleased".
- **BUG-206: a list request with a wrong filter, search column or sort order answers 422. Breaking.** Before: 500. Now: 422 with
  `LIST_REQUEST_NOT_ACCEPTED`, the parameter and the cause. Affected: clients that expect 500 there. Do: read 422. Details:
  MIGRATION.md, "Unreleased".
- **BUG-228: the unique check finds the value of an encrypted column by its hash. Breaking.** Before: it accepted a duplicate, or
  failed when the plain column was not there. Now: 409 for a duplicate, and an error for a column with no `HashFieldName`.
  Affected: tables with an encrypted column in `ValidationUniqueFieldNameGroups`. Do: declare the hash column, and fill it for old
  rows. Details: MIGRATION.md, "Unreleased".
- **BUG-229: a salted hash works on PostgreSQL in `tables` and `databases`.** Before: each such write failed. Affected: columns with
  `HashFieldName` and a hash salt. Do: nothing.

### Next release after v1.139.0

- **BUG-154: the encrypted selects of `databases` return lower-case row keys on Oracle. Breaking for Oracle code that
  reads upper-case keys.** Before: `DXDatabaseTx.SelectWithEncryption` and `SelectOneWithEncryption` returned
  Oracle's upper-case names (`ID`, `NAME`), so `row["name"]` was nil. Now: the keys are lower case, as in the
  queries of `databases/db`; other engines keep the driver's keys. Affected: Oracle code that reads `row["NAME"]`;
  read `row["name"]`. Details: MIGRATION.md, "Unreleased".
- **BUG-155: the same selects write a limit in the engine's own form.** Before: ` LIMIT n` for every engine, so
  `SelectOneWithEncryption`, and `SelectWithEncryption` with a limit, failed on Oracle with `ORA-03049` and could not
  run on SQL Server. Now: `offset 0 rows fetch next n rows only` on Oracle and SQL Server (after `order by (select
  null)` on SQL Server when the caller gives no order), ` limit n offset 0` on PostgreSQL and MariaDB. Nothing to do.
- **BUG-156: encrypted insert and update with RETURNING fields are refused on Oracle.** Before:
  `DXDatabaseTx.InsertWithEncryption` and `UpdateWithEncryption` with RETURNING field names sent
  `... RETURNING <fields>` and failed in the driver with `incorrect array type`. Now: on Oracle both refuse
  RETURNING fields before anything is sent, with an error that names the table and the engine. Oracle returns DML
  values only into typed out binds, one row per statement. Affected: Oracle callers that pass RETURNING fields;
  those calls never worked. Do: pass `nil` and read the row with `SelectWithEncryption` in the same transaction.
  Details: MIGRATION.md, "Unreleased".

### Next release after v1.138.0

- **BUG-002: five switches refuse a value they do not handle.** Before: `login_system.LoginSystem.Start` with an
  unknown `Storage` returned nil and started nothing; `LoginSystemManager.GetOrCreate` with an unknown
  `DefaultStorage` panicked (a nil pointer in `Start`) and stored nothing; a register with an unknown `Type` stored the session and
  kicked no older one; a `tables` filter on an array-of-int64 column with a value that is not a number was dropped,
  so every row was answered; a `redis` `sentinel_addresses` that is not a string or a list of strings gave a
  single-node client. Now: each returns an error that names the value and the allowed values (`GetOrCreate` logs it
  and returns nil). Details: MIGRATION.md, "Unreleased".
- **BUG-151: encrypted columns of `databases` and `databases/db` on Oracle hold real ciphertext. Breaking for
  stored data on Oracle.** Before: `InsertWithEncryption` and `UpdateWithEncryption` stored
  `UTL_RAW.CAST_TO_RAW(value)`, the plain value's bytes, and `SelectWithEncryption` and `db.DecryptExpression` read
  them with `UTL_RAW.CAST_TO_VARCHAR2`; the key was never read. Now: they call `DXLIB_CRYPTO.ENCRYPT` and
  `DECRYPT`, the package and format of `databases/models` (BUG-144 below), with the key from the session, so the
  model's views and these statements read each other's rows. Affected: every Oracle table these statements write.
  Do, once: the setup of step 1 of BUG-144; stop the writers; in a transaction, `dtx.TxEncryptOraclePlainRows(table,
  defs)` and commit (safe to repeat; a wrong key stops it before anything changes); start the upgraded writers.
  Until then a read over an old row fails with `ORA-20145`. The column must be a BLOB, as in the model.
- **BUG-153: encrypted columns of `tables` on Oracle hold real ciphertext. Breaking for stored data on Oracle.**
  Before: the encrypted inserts and updates of `tables` stored `UTL_RAW.CAST_TO_RAW(value)`, the plain value's
  bytes. Now: they call `DXLIB_CRYPTO.ENCRYPT` with the key from the session, and the encrypted selects decrypt
  through `db.DecryptExpression` (BUG-151). Affected: every Oracle table that `tables` writes with an
  `EncryptionColumn`. Do, once: the same steps as BUG-151 above, with the table's columns as
  `databases.EncryptionColumnDef` values for `dtx.TxEncryptOraclePlainRows(table, defs)`.
- **BUG-150: `databases.DXDatabaseTx.TxSetSessionKey` sets a key on Oracle.** Before: it ran
  `DBMS_SESSION.SET_CONTEXT` from an anonymous block, which Oracle refuses (`ORA-01031`), so
  `TxSetSessionKey`, `TxSetSessionKeyFromSecureMemory` and every encrypted statement of `databases` and `tables`
  that sets a key failed on Oracle. Now: it calls `DXLIB_CRYPTO.SET_CONTEXT_VALUE`, as `WithSessionConfig` does
  since BUG-144, so it needs the package, its context and the `EXECUTE` grant of step 1 of BUG-144 below. For key
  source Raw, its log lines no longer print the source value, which is the key. Nothing stored changes.
- **BUG-144: encrypted columns of `databases/models` on Oracle hold real ciphertext. Breaking for stored data
  on Oracle, and for its setup (a PL/SQL package and grants).** Before: `Insert` and `Update` stored
  `UTL_RAW.CAST_TO_RAW(value)`, the plain value's bytes, and never read the key. The model's views called
  `DBMS_CRYPTO.DECRYPT` with the package's constants, which SQL cannot read (`ORA-06553: PLS-221`), so no view
  ran. Key source Config read `SYS_CONTEXT('USERENV', '<name>')`, which holds no application setting.
  `WithSessionConfig`, `SetSessionConfig` and `BuildSetSessionConfigSQL` called `DBMS_SESSION.SET_CONTEXT` from
  an anonymous block, which Oracle refuses (`ORA-01031`), so no key reached a view. Now: the model encrypts and
  decrypts through the PL/SQL package `DXLIB_CRYPTO`, which `models.OracleCryptoSetupStatements`,
  `OracleCryptoSetupDDL` and `InstallOracleCrypto` create. It uses AES-256-CBC with PKCS#5 padding, a random IV
  for each value and an HMAC-SHA256 tag, with the AES and HMAC keys derived from the passphrase. The BLOB column
  holds `FF 44 58 45 31 | IV (16) | ciphertext | tag (32)`. `Insert` and `Update` bind the key; Config is
  resolved and bound, as on SQL Server, so on Oracle it is one more positional argument after the value it
  encrypts (a caller that numbers its WHERE placeholders after the SET values of `Update` counts it). The
  model's views read the key with `SYS_CONTEXT('<NAMESPACE>_CTX', '<attribute>', 4000)`; `WithSessionConfig`
  sets it on the held connection through `DXLIB_CRYPTO.SET_CONTEXT_VALUE`. The context is created `USING
  DXLIB_CRYPTO` and is local to each session. A wrong key fails with `ORA-20144`, a plain row with `ORA-20145`,
  and a view with no key on its connection with `ORA-20146`. Size: with a hash column, the salt and the value
  together are at most 2000 bytes, because the hash's `UTL_RAW.CAST_TO_RAW` in the statement makes a SQL RAW
  (`ORA-06502: ... raw variable length too long` past it); the package alone takes a 4000-byte value.
  Affected: every Oracle table with an encrypted column of `databases/models`. Until step 4 below has run on
  it, a model view over it fails with `ORA-20145`. Do, once, in this order:
  1. As a DBA, create the package's owner with `CREATE SESSION`, `CREATE PROCEDURE`, `CREATE ANY CONTEXT` and
     a direct `GRANT EXECUTE ON SYS.DBMS_CRYPTO` (a grant through a role is not seen by a package). As that
     owner, run `models.OracleCryptoSetupDDL()` in SQL*Plus, or call `models.InstallOracleCrypto`, which also
     reports compile errors. Then grant `EXECUTE ON <owner>.DXLIB_CRYPTO` to each application user, the same
     `WITH GRANT OPTION` to each schema that owns a model view, and create the public synonym `DXLIB_CRYPTO`
     when the callers are not the owner. Each user that writes a model table keeps `EXECUTE ON SYS.DBMS_CRYPTO`
     for the hash. An existing `APP_CTX` context is bound to `DXLIB_CRYPTO` by the `CREATE OR REPLACE`.
  2. Stop the writers.
  3. With a hash salt from Env or SecureMemory, run the guarded Oracle rehash of BUG-133 given after this list
     (it replaces the one in "Next release after v1.137.0"). The column held the plain value's bytes until now,
     so the hash is recomputed from them; it runs before step 4, and it skips a row already encrypted (the
     five-byte marker `FF 44 58 45 31`).
  4. Run `table.EncryptOraclePlainRows(ctx, db)` for each table, with the upgraded library (pass the
     `*sql.Conn` that holds the key for key source `DbSessionCurrentSetting`). In one transaction it encrypts
     each plain value with the column's configured key and returns how many it encrypted. It is safe to run
     again: a value counts as encrypted only when it has the marker and the length and its tag verifies with
     the configured key, so a second run encrypts 0. When a value has the marker but does not verify (a wrong
     key configured), it refuses with `MODEL_ORACLE_ENCRYPTED_ROWS_DO_NOT_VERIFY`, naming the table, the column
     and the count, and changes nothing.
  5. Re-create the model's views (`ModelDBView.CreateOrReplaceDDL`).
  6. Start the upgraded writers.

  On Oracle Free 23.26, `TestModelEncryptionOracleOnLive` runs steps 1, 4 and 5 and the model's writes and
  reads as an application user with only the grants above, and `TestModelReencryptOnLiveOracle` runs step 3.

The guarded rehash of step 3:

```sql
UPDATE sales.customers
SET name_hash = DBMS_CRYPTO.HASH(UTL_RAW.CAST_TO_RAW('SALT_VALUE' || UTL_RAW.CAST_TO_VARCHAR2(name_encrypted)), 4)
WHERE name_encrypted IS NOT NULL
  AND DBMS_LOB.SUBSTR(name_encrypted, 5, 1) <> HEXTORAW('FF44584531');
```

### Next release after v1.137.0

- **BUG-145, key source Raw in `databases/models` (`ModelDBTable.Insert`, `Update`). Breaking for stored data
  on SQL Server, only for a Raw key or salt with a character outside the database's code page.** Before:
  a `ModelDBKeySourceRaw` key or salt was written between quotes into the statement text, on every engine, so
  it showed in statement logs and query stores, and a quote in it broke the statement. Now: it is bound like
  the Env, Config and SecureMemory values. On SQL Server the old literal had no `N` prefix, so a character
  outside the code page became `?`; the bound value keeps it. Affected: SQL Server rows written with such a
  Raw key (the model's views decrypt them to NULL) or such a Raw salt (the hash no longer matches a lookup).
  An ASCII key or salt, and every other engine, are not affected. On Oracle a Raw salt is now one more
  positional argument in the SET clause of `Update`: a caller that numbers its WHERE placeholders after the
  SET values counts it. Do: on SQL Server, once, right after upgrading, run the step below in one transaction
  for each encrypted column with such a key or salt. Replace `sales.customers`, `name_encrypted` and
  `name_hash` with the table and its columns, `RAW_KEY_VALUE` with the Raw key and `RAW_SALT_VALUE` with the
  Raw salt (write a `'` in either as `''`). A NULL column, and a row the old key does not decrypt (a row the
  upgraded model wrote with such a key), are left as they are. `databases/models/testdata/rehash/sqlserver-raw.sql` holds it, and
  `TestModelReencryptRawKeyOnLiveSQLServer` runs it on SQL Server 2022.

```sql
DECLARE @dxlib_old_key VARCHAR(8000) = 'RAW_KEY_VALUE';
DECLARE @dxlib_new_key NVARCHAR(MAX) = N'RAW_KEY_VALUE';
DECLARE @dxlib_new_salt NVARCHAR(MAX) = N'RAW_SALT_VALUE';
UPDATE sales.customers
SET name_encrypted = ENCRYPTBYPASSPHRASE(@dxlib_new_key,
        CAST(DECRYPTBYPASSPHRASE(@dxlib_old_key, name_encrypted) AS NVARCHAR(MAX))),
    name_hash = HASHBYTES('SHA2_256', CONCAT(@dxlib_new_salt,
        CAST(DECRYPTBYPASSPHRASE(@dxlib_old_key, name_encrypted) AS NVARCHAR(MAX))))
WHERE DECRYPTBYPASSPHRASE(@dxlib_old_key, name_encrypted) IS NOT NULL;
```

- **BUG-146: session settings of `databases/models` are made on a held connection. Breaking at compile
  time.** Before: `SetSessionConfig(db *sql.DB, ...)` set the value on whichever pooled connection
  `database/sql` handed out, and `GetSessionConfig(db *sql.DB, ...)` read on whichever came next. On SQL
  Server go-mssqldb resets the session each time the pool hands a connection out again, so the model's views
  read `SESSION_CONTEXT(...)` as NULL and decrypted every row to NULL; on any engine with more than one open
  connection the setting could land on a connection the next statement did not use. Now:
  `models.WithSessionConfig(ctx, db, dbType, settings, func(conn *sql.Conn) error {...})` takes one
  connection, sets every setting on it, runs the function, and sets them back to NULL before the connection
  returns to the pool (a connection it cannot clear is closed instead). `SetSessionConfig` and
  `GetSessionConfig` take `(ctx context.Context, conn *sql.Conn, dbType, ...)`. `ModelDBTable.Insert`,
  `Update`, `Delete`, `SelectOne` and `SelectMany` take a `models.SQLExecutor`, which `*sql.DB`, `*sql.Conn`
  and `*sql.Tx` satisfy, so existing calls compile as they are. Affected: code that calls `SetSessionConfig`
  or `GetSessionConfig` (`not enough arguments in call to models.SetSessionConfig`, `have (*sql.DB, ...)
  want (context.Context, *sql.Conn, ...)`), and code that reads a model view or uses key source
  `ModelDBKeySourceDbSessionCurrentSetting` through the pool. `DXDatabaseTx.TxSetSessionKey` held already and
  does not change. Do: run the statements that read the setting inside `WithSessionConfig`, on its `conn`:
  `models.WithSessionConfig(ctx, db, dbType, map[string]string{"app.encryption_key": key}, func(conn
  *sql.Conn) error { return table.Insert(conn, dbType, row) })`, or set it inside a transaction with
  `TxSetSessionKey`. On PostgreSQL a setting set back to NULL reads as an empty string afterwards, not as an
  unknown parameter.
- **BUG-143: on PostgreSQL a salted hash column can be written.** Before: an encrypted column with a hash
  salt wrote `digest(CONCAT(<salt>, $n), 'sha256')`, and PostgreSQL refused every INSERT and UPDATE of it
  with `could not determine data type of parameter $n (SQLSTATE 42P18)`, with every key source. Now: both
  operands are cast to text, `digest(CONCAT(<salt>::text, $n::text), 'sha256')`, and the hash is SHA-256 of
  the salt followed by the value. MariaDB, SQL Server, Oracle and an unsalted hash are unchanged. Affected:
  PostgreSQL models with `HashSaltKeyValue` set; no stored row changes, since none could be written. Do:
  nothing.
- **BUG-136: on MariaDB a view or materialized view of a schema is named `` `schema.name` `` in the current
  database. Breaking for MariaDB databases that hold such a view under its old name.** Before: CREATE VIEW,
  DROP, refresh, the materialized view's table and index, a join to a view and a `ModelDBViewRef` wrote
  `sales.orders_v`, which MariaDB reads as view `orders_v` of database `sales`; with the virtual schema that
  database does not exist, so CREATE VIEW failed with `Error 1049 (42000): Unknown database 'sales'`. Now:
  every statement the model writes names it `` `sales.orders_v` ``, one identifier in the current database,
  as its tables have been named since BUG-126. That is the name `databases/db` already looks up when a list
  view is read by its logical name (`ListViewNameId` `sales.orders_v`), so list views need no change.
  `FullViewName`, `FullMaterializedViewName` and `ModelDBViewRef.FullName` still return the logical
  `schema.name`. PostgreSQL, SQL Server and Oracle are unchanged, and so is a view without a schema.
  Affected: MariaDB models with a schema; a server where a database named after the schema was created so
  the old DDL would run (the old views and materialized views are in that database); raw SQL on MariaDB
  that writes a view's `FullViewName`, or `ModelDBViewRef.RefName()` without an alias, into a statement. Do: run the model's DDL for the views and materialized views (create, then refresh), and drop the
  old ones from the database named after the schema; in raw SQL on MariaDB write the view as
  `` `schema.name` `` or give the reference an alias.
- **BUG-096: `state_diagram.StateDiagramInterface` matches `*StateDiagram`, which gains `ActionTo`. Breaking at
  compile time for a type of your own that implements the interface.** Before: the interface declared
  `SetState` and `Action` with no return value, and `ActionTo`; `*StateDiagram` returned `error` from both and
  had no `ActionTo`, so a diagram could not be held through the interface. Now: the interface declares
  `SetState(stateNameId string) error`, `Action(actionNameId, actorNameId string) error` and
  `ActionTo(actionNameId, actorNameId, toStateNameId string) error`, and `*StateDiagram` implements it (a
  compile-time assertion in the package keeps it so). `ActionTo` takes the connection that leaves the current
  state with that action and leads to `toStateNameId`, for an action with more than one target (`Action` takes
  the first one listed); it runs the same hooks and records the same history. It fails with
  `CURRENT_STATE_NOT_SET`, `STATE_NAME_ID_NOT_FOUND` (the target is not a state) or `ACTION_NOT_FOUND`, and
  then changes nothing. Affected: a type of your own that implements `StateDiagramInterface` (`missing method
  ActionTo` or `wrong type for method Action`). Code that uses `*StateDiagram` directly does not change. Do:
  give your type's `SetState` and `Action` an `error` return and add `ActionTo`.
- **`object_storage` without minio-go. Breaking at compile time for code that used the MinIO types.** Before: the
  package was built on minio-go, which brought an MD5 implementation (minio/md5-simd) into every consumer's build.
  Now: a small S3 client of its own (SigV4 with SHA-256 payload hashes, no `Content-MD5`), working with any
  S3-compatible server. Affected, and what to do:
  - `DXObjectStorage.Client` is `*object_storage.S3Client` (was `*minio.Client`): build one with
    `object_storage.NewS3Client(address, object_storage.S3ClientOptions{AccessKey, SecretKey, Secure, Region})`.
  - `UploadStream` returns `*object_storage.UploadInfo` (was `*minio.UploadInfo`); `Size` is still there.
  - `DownloadStream` returns `*object_storage.Object` (was `*minio.Object`): read and close it as before;
    `Stat()` gives `ObjectInfo`. A missing object is now an error from `DownloadStream` itself
    (`*object_storage.ErrorResponse`, `Code` `NoSuchKey`); `SendStreamObject` still answers 404 `OBJECT_NOT_FOUND`.
  - Error strings: `MINIO_CLIENT_CONNECT_ERROR`, `MINIO_ERROR` and `MINIO_OBJECT_STAT_ERROR` are
    `OBJECT_STORAGE_CLIENT_CONNECT_ERROR`, `OBJECT_STORAGE_ERROR` and `OBJECT_STORAGE_OBJECT_STAT_ERROR`. Change any
    log alert or test that matches the old text.
  - Traces and metrics are named `dxlib.object_storage` / `object_storage.*` (were `dxlib.minio` / `minio.*`), with
    `peer.service` `s3` (was `minio`); there is no option to keep the old names. Move dashboards and alerts.
  - The storage type const `object_storage.Minio` is removed (code that names it no longer compiles): use `S3`,
    which has the same value, 1. `DXObjectStorageType.String()` gives `"s3"` (was `"minio"`), and
    `StringToDXObjectStorageType("minio")` returns `UnknownObjectStorageType` (was `Minio`, 1).
  - Configuration is unchanged; `type` (`"s3"`) and `region` are new optional keys. A `type` of `"minio"` is
    not known: it is logged as `OBJECT_STORAGE_TYPE_UNKNOWN` and the storage is used as S3. See
    [Deprecations and migrations](#deprecations-and-migrations).

- **BUG-024 follow-up: `SQLBuildWhereInClauseStrings` and `SQLBuildWhereInClauseInt64` removed
  (`databases/db/query/utils`). Breaking at compile time.** Before: both were still exported, deprecated since
  v1.137.0: the first wrote string values into the statement (injectable on MariaDB and MySQL), the second
  returned an empty string for an empty list, which drops the filter. Now: both are gone, so no new caller can
  pick them. Affected: code that still calls either (undefined: `utils.SQLBuildWhereInClauseStrings`). No
  consumer we know of still calls them. Do: call `SQLBuildWhereInClauseStringsFor(dbType, field, values,
  argPrefix)` or `SQLBuildWhereInClauseInt64For(...)` and add the returned arguments to the statement's (a
  builder's `Args`, or a where map value `db.SQLExpression{Expression: clause, Arguments: args}`); an empty
  list now gives `1=0`, which matches no row. `SelectQueryBuilder.BuildInClause` and
  `TableSelectQueryBuilder.In` bind the same way.
- **BUG-134: `models.BuildSetSessionConfigSQL` and `models.BuildGetSessionConfigSQL` check the key and return
  an error (`databases/models`). Breaking at compile time.** Before: both returned `(string, []any)` and did
  not check the key. On MariaDB the key is written into the statement as the user variable name, so a key with
  a space or `;` became SQL (`SET @app_key; DROP TABLE t = ?`). An unknown database type gave a statement that
  was only an SQL comment. Now: both return `(string, []any, error)`. A key that `ValidateSessionConfigKey`
  refuses (empty, starting with a digit, anything but letters, digits, `.` and `_`) gives an error and no
  statement on every engine, and so does an unknown database type (`postgres_v2` included). A valid key gives
  the same statement as before. Affected: code that calls either function (`assignment mismatch: 2 variables
  but models.BuildSetSessionConfigSQL returns 3 values`). No consumer we know of calls them. Do: take the
  third value and stop on its error, for example `s, args, err := models.BuildSetSessionConfigSQL(dbType,
  key, value); if err != nil { return err }`. `SetSessionConfig`, `GetSessionConfig` and `TxSetSessionKey`
  already checked the key and do not change.
- **BUG-132, MariaDB encrypted columns of `databases/models` (`ModelDBTable.Insert`, `Update`). Breaking for
  stored data.** Before: with key source `ModelDBKeySourceDbSessionCurrentSetting` or `ModelDBKeySourceConfig`
  the model's insert and update read the key from `@app.encryption_key`, while `SetSessionConfig`,
  `BuildSetSessionConfigSQL` and `TxSetSessionKey` set `@app_encryption_key`. MariaDB keeps them as two
  variables, so the key was NULL and `AES_ENCRYPT` stored NULL; a salt from those sources was NULL too, and the
  hash column got NULL. Now: one rule names the variable everywhere, `db.MariaDBSessionVariable`
  (`app.encryption_key` is `@app_encryption_key`), so the row is encrypted with the key the session holds and
  the model's views decrypt it. Affected: consumers on MariaDB with those key sources. Rows written before the
  fix hold NULL; the value is not in the database and cannot be recovered from it. Do: after upgrading,
  re-enter those values from their source through `Insert` or `Update`. PostgreSQL, SQL Server and Oracle are
  not affected.
- **BUG-133, encrypted columns of `databases/models` with key source Env, Config or SecureMemory
  (`ModelDBTable.Insert`, `Update`). Breaking for stored data.** Before: the model used the setting's name as
  the passphrase and the hash salt, written into the statement: key source `ModelDBKeySourceEnv` on MariaDB,
  SQL Server and Oracle, `ModelDBKeySourceConfig` on SQL Server, `ModelDBKeySourceSecureMemory` on every
  engine. Those rows are protected only by a name anyone can read in the code. Now: the value the source
  names (the environment variable's, the configuration entry's, the secure memory entry's) is resolved the way
  `TxSetSessionKey` resolves it and bound as an argument, never written into the statement; on PostgreSQL
  and SQL Server it comes after the WHERE arguments of `Update`, so a caller still numbers its WHERE
  placeholders after the SET values. A source that
  resolves to nothing (variable unset or empty, entry missing) refuses the insert or update with
  `MODEL_ENCRYPTION_KEY_NOT_RESOLVED`, naming the table, the field and the setting. Affected: consumers using
  those sources. Rows written before the fix cannot be read with the configured key (the model's views give
  NULL; PostgreSQL refuses with `Wrong key or corrupt data`), and their salted hash no longer matches a lookup.
  On SQL Server the model's views now decrypt with `CONVERT(NVARCHAR(MAX), ...)` instead of `VARCHAR(MAX)`:
  the value was always encrypted as an NVARCHAR, and `VARCHAR` read it back with a NUL after each
  character. Re-create the model's views on SQL Server after upgrading.
  Do: once, right after upgrading and before the upgraded application writes to the table, run the step for
  the engine below, in one transaction, for each encrypted column. Replace `sales.customers`, `name_encrypted`
  and `name_hash` with the table and its columns; `KEY_SETTING_NAME` with the name the field's
  `EncryptionKeyValue` holds (the environment variable, `config.key` or secure memory entry: it was the
  passphrase); `KEY_VALUE` and `SALT_VALUE` with the values the key's and the salt's settings hold now. Do not
  save the filled-in script. On SQL Server a NULL column, or one the old passphrase does not decrypt, is left
  as it is (`DECRYPTBYPASSPHRASE` checks its header and gives NULL); on PostgreSQL one such row makes the
  statement fail and nothing changes. On MariaDB the step is not safe to repeat, nor to run after the upgraded
  application has written to the table: `AES_DECRYPT` has no integrity check, so about 1 row in 256 read with
  the wrong passphrase passes its padding check and decrypts to bytes that are not the value instead of NULL,
  and the step encrypts those bytes over the row, which loses its value for good. On MariaDB run it exactly
  once per table, after a backup, before the upgraded application writes to it. The files are in
  `databases/models/testdata/reencrypt/`, and `TestModelReencryptOnLiveEngines` and
  `TestModelReencryptOnLiveOracle` run them on live engines.

MariaDB, key source Env or SecureMemory (the hash is set first: MariaDB's `SET` reads a column already
assigned in it):

```sql
SET @dxlib_old_key = 'KEY_SETTING_NAME';
SET @dxlib_new_key = 'KEY_VALUE';
SET @dxlib_new_salt = 'SALT_VALUE';
UPDATE `sales.customers`
SET name_hash = SHA2(CONCAT(@dxlib_new_salt, AES_DECRYPT(name_encrypted, @dxlib_old_key)), 256),
    name_encrypted = AES_ENCRYPT(AES_DECRYPT(name_encrypted, @dxlib_old_key), @dxlib_new_key)
WHERE AES_DECRYPT(name_encrypted, @dxlib_old_key) IS NOT NULL;
```

SQL Server, key source Config, Env or SecureMemory (the old passphrase was a `VARCHAR`, the new one is an
`NVARCHAR`, and they derive different keys):

```sql
DECLARE @dxlib_old_key VARCHAR(8000) = 'KEY_SETTING_NAME';
DECLARE @dxlib_new_key NVARCHAR(MAX) = N'KEY_VALUE';
DECLARE @dxlib_new_salt NVARCHAR(MAX) = N'SALT_VALUE';
UPDATE sales.customers
SET name_encrypted = ENCRYPTBYPASSPHRASE(@dxlib_new_key,
        CAST(DECRYPTBYPASSPHRASE(@dxlib_old_key, name_encrypted) AS NVARCHAR(MAX))),
    name_hash = HASHBYTES('SHA2_256', CONCAT(@dxlib_new_salt,
        CAST(DECRYPTBYPASSPHRASE(@dxlib_old_key, name_encrypted) AS NVARCHAR(MAX))))
WHERE DECRYPTBYPASSPHRASE(@dxlib_old_key, name_encrypted) IS NOT NULL;
```

PostgreSQL, key source SecureMemory only (Env and Config read `current_setting` there and are not affected; a
salted hash could not be written before BUG-143's fix, so the hash is left as it is):

```sql
UPDATE sales.customers
SET name_encrypted = pgp_sym_encrypt(pgp_sym_decrypt(name_encrypted, 'KEY_SETTING_NAME'), 'KEY_VALUE')
WHERE name_encrypted IS NOT NULL;
```

Oracle, a hash salt from Env or SecureMemory only: the column itself was never encrypted on Oracle (BUG-144),
so only the hash is recomputed:

```sql
UPDATE sales.customers
SET name_hash = DBMS_CRYPTO.HASH(UTL_RAW.CAST_TO_RAW('SALT_VALUE' || UTL_RAW.CAST_TO_VARCHAR2(name_encrypted)), 4)
WHERE name_encrypted IS NOT NULL;
```

### Next release after v1.136.0

- **BUG-142, `db.Count` HAVING (`databases/db`). Breaking at compile time.** Before: `db.Count` took
  `havingClause string` and ignored it, so a grouped count counted every group. Now: it takes
  `havingClause utils.JSON` and binds it as `db.TxCount` does; with a GROUP BY the count is the number of
  groups that pass. Affected: direct callers of `db.Count` (`DXDatabase.Count` is unchanged). Do: pass `nil`
  where you passed `""`, or the HAVING condition as a map.
- **BUG-141, update with an empty WHERE (`databases`, `tables`). Breaking.** Before: `db.Update`,
  `db.TxUpdate`, the query builder's `UpdateWithUpdateQueryBuilder2` and its Tx twin, and every `tables`
  update built on them changed every row of the table when the WHERE was nil or empty;
  `ModelDBTable.Update` sent `UPDATE ... WHERE ` for the database to refuse. Now: each refuses it before
  anything is sent, with `UPDATE without WHERE clause is not allowed` and the table's name, as `db.Delete`
  does. Affected: code that updated a whole table through these calls on purpose. Do: pass an explicit
  condition, or run that statement yourself.
- **BUG-140, `db.Update` returning fields on SQL Server (`databases/db`). Breaking.** Before: `db.Update` and
  `db.TxUpdate` wrote `OUTPUT DELETED.<column>` and returned each row as it was before the update. Now:
  `OUTPUT INSERTED.<column>`, the values after the update, as PostgreSQL's `RETURNING` and the query
  builder's SQL Server path return. Affected: SQL Server callers that read the old values from the result.
  Do: read the old values before the update if you need them.
- **BUG-044, built-in security fields (`base`, `api`, `tables`). Breaking, for a security reason.** The
  columns the library writes itself (`is_deleted`, `created_at`, `last_modified_at`, `created_by_user_id`,
  `created_by_user_nameid`, `last_modified_by_user_id`, `last_modified_by_user_nameid`, listed in
  `base.BuiltInSecurityFields`) can no longer come from a request.
  - Before: an endpoint could declare them as parameters. Now: registering one that does (`NewEndPoint`,
    `NewParameter`, `BindOpenAPI`, `StartAndWait`) fails at startup with
    `BUILT_IN_SECURITY_FIELD_DECLARED_AS_PARAMETER`, naming the endpoint and the parameter; only inside
    `filter_key_values` or `order_by` may they be named. Affected, and what to do:
    - a write endpoint that declared one: remove the parameter; the library writes the field;
    - a list or read endpoint with a top-level filter parameter named like one (`is_deleted` to show
      deleted rows, `created_by_user_id` for the rows of one creator): move the filter under
      `filter_key_values` (or the sort under `order_by`), or give the parameter another name and map it in
      the handler;
    - an OpenAPI document whose shared row schema marks the audit columns `readOnly: true` and is reused in a
      `requestBody`: `BindOpenAPI` still turns a `readOnly` property into a request parameter (`readOnly` is
      an annotation only), so the document is refused; give the request body its own schema without those
      properties.
  - Before: a value for them in a write's data (a parameter, a request body copied into the row, a value the
    handler set itself) could reach the row: the identity on an open endpoint of a `DXTable`, `is_deleted` on
    an update, every field through `DXRawTable`'s request paths. Now: on every table write with a request the
    value is dropped, with a warning naming the table, the field and the endpoint, and the request still
    succeeds. Affected, and what to do:
    - handlers that copy request data into the row: nothing to do; the library writes the fields;
    - a soft delete written as an edit: `{"is_deleted": true}` through a `DXTable`'s `DoUpdate`, `DoEdit` or
      `RequestEdit`, or `SetUpdateAuditFields(aepr, data)` with `is_deleted` already in `data` followed by
      `UpdateById`, answered 200 and deleted the row; it now answers 200 and leaves the row as it was. Call
      `DoSoftDelete` (or `RequestSoftDelete`) instead, or set `is_deleted` in `data` after
      `SetUpdateAuditFields(aepr, data)` and then write through `UpdateById`, as `DoSoftDelete` does;
    - a restore written as an edit: `{"is_deleted": false}` is dropped the same way. A `DXTable`'s own
      request edits never restored a row (they refuse a deleted row with 404), so this concerns a
      `DXRawTable` request edit, or the setter followed by `UpdateById` as above; set `is_deleted` after
      the setter in the same way;
    - a `DXRawTable` handler that set the audit columns itself and called `DoInsert`, `DoCreate`, `DoUpdate`
      or a `Request*` method: those values are now dropped, so the row keeps the column defaults, and an
      insert into a table whose audit columns are `NOT NULL` without a default fails. Use `DXTable` or
      `DXTableAuditOnly`, which write the audit columns themselves, or write through the raw table's
      `Insert` and `UpdateById` (no request) with values taken from the signed-in user, never from the
      request body;
    - a job, migration or seed that must record its own identity: write with no request, as before.
  - Before: rows written by an endpoint open to anyone recorded `0`/`SYSTEM`. Now: `-1`/`ANONYMOUS`, or `-1`
    and `SERVICE:<certificate identity>` when the caller has a client certificate the server verified; only
    internal code (no request) writes `0`/`SYSTEM`. Rows already stored are not changed. Affected: reports
    or checks that read `SYSTEM` as "written by an open endpoint", and identity columns of an unsigned
    integer type, which cannot hold `-1`. Do: read `ANONYMOUS` and `SERVICE:` too; make such a column signed
    or text.
  - New: `DXTable` and `DXTableAuditOnly` `UpsertWithAudit` and `TxUpsertWithAudit` record the request's
    identity; `DXTableAuditOnly`'s `*WithValidation` create and edit now write the audit fields (before, they
    wrote none).
- **BUG-043, `tables` `DXPropertyTable` integer reads.** Before: an integer past 2^53 came back changed and
  `1.5` was read as `1`. Now: every digit is kept; a fraction or a value out of range is an error. Affected:
  callers of `GetAsInt`, `GetAsIntOrDefault`, `GetAsInt64`. Do: handle the new error.
- **BUG-042, `tables` `DXTableAuditOnly` internal writes.** Before: `Insert`, `TxInsert`, `Upsert` and
  `TxUpsert` wrote `SYSTEM` over an identity the caller had set. Now: the caller's identity is kept. Affected:
  handlers that set the identity and then called those. Do: nothing.
- **BUG-041, `tables` `DoUpdate` with no data.** Before: a panic. Now: the update writes the audit fields
  only. Do: nothing.
- **BUG-040, `tables` inserts that return the new id.** Before: an id that could not be read came back as 0
  with no error. Now: the read error is returned, and inside a transaction the insert is rolled back.
  Affected: callers that took id 0 as success. Do: handle the error.
- **BUG-025 and BUG-039, encrypted insert, update and select (`databases`, `tables`).** Before: table, column
  and key names went into the statement unchecked; an update with an empty WHERE was sent; a column with no
  key definition panicked. Now: a name that is not an identifier, an ORDER BY other than
  `<column> [ASC|DESC]`, an update without WHERE and a column without its key are refused with the name.
  Affected: callers that passed such names or an empty WHERE. Do: pass plain column names and a WHERE.
- **BUG-038, `tables` encrypted paging with `row_per_page` 0.** Before: a divide-by-zero panic. Now: every row,
  total pages 0, as the plain paging does. Do: nothing.
- **BUG-034, `tables` `filter_key_values` keys.** Before: a key went into the statement as a bind name. Now: a
  key that is not an identifier is refused with `INVALID_FILTER_FIELD_NAME`. Affected: clients that sent
  such keys. Do: send column names.
- **BUG-028 and BUG-035, a second condition on the same field (`databases` builders, `tables` builders).**
  Before: `Where("id", 1).Where("id", 2)`, or a list's own `Eq("owner_id", mine)` followed by a request's
  filter on `owner_id`, bound the last value to both, so the first condition was lost. Now: each value is
  bound under its own name (`owner_id`, then `owner_id_2`...). Affected: queries that set two conditions on
  one field; their results change to what the conditions say. Do: check any query that relied on the
  overwrite.
- **BUG-023 and BUG-036, `In`, `NotIn`, `InStrings`, `OrAnyLocationCode`, `EqOrIn` string lists.** Before:
  string values were written into the statement, open to injection on MariaDB. Now: they are bound as
  arguments. Affected: code that read the statement text or its arguments. Do: nothing.
- **BUG-022 and BUG-037, LIKE searches.** Before: `SearchLike` escaped with a backslash and named no
  `ESCAPE`; the table builders named `ESCAPE '\'` (an unclosed literal on MariaDB) and used `ILIKE` on every
  engine. Now: every LIKE names `ESCAPE '!'`, and the case-insensitive match is `ILIKE` on PostgreSQL and
  `LOWER(field) LIKE LOWER(:value)` elsewhere. Affected: searches on SQL Server, Oracle and MariaDB, which
  failed or matched wrongly. Do: nothing; a `!` in search text is now matched as itself.
- **BUG-033, `databases` retried statements.** Before: after four failed tries with a successful last
  reconnect, `SelectPaging`, `Update` and `Delete` returned a nil error. Now: the statement's last error.
  Affected: callers that took that for success. Do: handle the error.
- **BUG-032, Oracle session key context (`databases`, `databases/models`).** Before: the key was written to
  `APP_CTX` and read from `CLIENTCONTEXT`, so salted hashes were computed without the salt. Now: written and
  read in `APP_CTX`. Affected: Oracle consumers with salted hash columns. Do: recompute every salted hash
  column from the decrypted value in a transaction where `TxSetSessionKey` set the salt, and re-apply the
  DDL generated from `models`. Other engines: nothing.
- **BUG-031, Oracle `CreateDatabase`.** Before: the user got a fixed password published in this repository.
  Now: a random password that is never shown, and the account is locked. Affected: anyone who signed in with
  the old password. Do: an administrator sets a password and unlocks the user, or call `CreateOracleUser`
  instead when a known password is needed.
- **BUG-030, `databases` `KillConnections` on MariaDB.** Before: success with sessions still connected. Now:
  each `KILL` that failed is named in the error. Do: handle the error.
- **BUG-029, insert, update and delete builders' `Returning`.** Before: any text. Now: a name that is not an
  identifier sets the builder's `Error`. Do: pass column names.
- **BUG-027, a builder's `WithCTE`.** Before: never written, so the query ran against a table of that name or
  failed. Now: the WITH clause is written. Do: nothing.
- **BUG-019, BUG-020 and BUG-026, `Count` and `TxCount`.** Before: a subquery source was refused; GROUP BY was
  refused on PostgreSQL, SQL Server and Oracle; `CountWithSelectQueryBuilder2` with GROUP BY returned the
  first group's size. Now: a subquery is accepted, and with GROUP BY the count is the number of groups.
  Affected: callers that counted grouped queries. Do: check code that used the group size.
- **BUG-018, `databases` HAVING.** Before: HAVING values were never bound (the statement failed, or ran with
  WHERE's value) and keys were unchecked. Now: bound as `having__<col>` and checked. Do: nothing.
- **BUG-017, `databases` `Upsert`.** Before: insert, update and where values were one map, so the update half
  took the insert's value. Now: each is bound apart. Affected: direct callers that passed different insert
  and update values. Do: nothing; the update now writes what was asked.
- **BUG-016, Oracle `Delete` and `Insert` without RETURNING with a `SQLExpression`.** Before: refused by the
  driver. Now: written as SQL. Do: nothing.
- **BUG-014 and BUG-015, `databases` `Update`.** Before: a column in both SET and WHERE was set to the WHERE
  value, and a SET key whose value was a `SQLExpression` went unchecked. Now: the SET value is kept apart,
  and every SET key is checked. Affected: compare-and-set updates, which changed nothing before. Do: nothing.
- **BUG-013, `databases` `CheckIdentifier`.** Before: a quoted name with one doubled quote let a lone quote
  end it early, and SQL Server's `[col[name]` was refused. Now: every closing quote inside must be doubled,
  NUL is refused, and `[col[name]` is accepted. Do: nothing.
- **BUG-012, `databases` result sets.** Before: a result set that broke mid-stream was returned as a short,
  complete result. Now: it is an error. Affected: callers on unstable connections. Do: handle the error.
- **BUG-011, `databases` `SelectPaging`.** Before: a failed commit panicked. Now: it returns
  `SELECT_PAGING_COMMIT_ERROR` with no rows. Do: handle the error.
- **BUG-021, `databases` statement logs.** Before: arguments were logged in clear, and only top-level JSON
  keys were masked. Now: a named argument is masked by its name, a positional one is logged as its type
  only, and nested maps are masked at every level. Affected: log readers. Do: rotate any secret that was
  logged.
- **`vault` AppRole client settings.** Before: `NewAppRoleClient` also read the `VAULT_*` environment, so
  `VAULT_SKIP_VERIFY`, `VAULT_AGENT_ADDR`, `VAULT_ADDR`, `VAULT_NAMESPACE`, `VAULT_HEADERS`, `VAULT_CACERT`,
  `VAULT_CAPATH`, `VAULT_CLIENT_CERT`, `VAULT_WRAP_TTL`, `VAULT_MAX_RETRIES` and the rest changed where it
  logged in and how. Now: it takes its settings from `AppRoleConfig` alone (the standard proxy variables
  still apply) and ignores every `VAULT_*` variable. Affected: deployments that configured the client through
  the environment. Do: put those settings in `AppRoleConfig`.
- **`vault` AppRole client after `Stop`.** Before: `Start` after `Stop` returned nil with no renewal, and the
  token ran out silently. Now: it returns an error naming the address. Do: make a new client.
- **`databases` and `redis` credential providers.** New: `DXDatabase.CredentialProvider` (PostgreSQL) and
  `DXRedis.CredentialProvider` (single node) take the credential from a provider on every new connection,
  so a credential renewed with its lease is used without failing requests in flight: `DXDatabase.RotateCredentials`
  retires the connections opened with the old one, and Redis replaces a connection the server drops when the
  old user is removed and retries the command. Other engines and Redis Sentinel refuse a provider. Affected: nothing unless a provider is set.
- **`messaging/fcm` cached client.** New: `StoreApplicationVersion` takes the credential's version and client
  options; the cached client is replaced when the version changes. `StoreApplication` keeps its behaviour.
  Do: call `StoreApplicationVersion` when the service account is rotated.
- **BUG-045, `api` int64 and id parameters.** Before: a JSON number past 2^53 - 1 was rounded and reached the
  handler as another id. Now: it is refused with 422 `INT64_NOT_EXACT_AS_JSON_NUMBER`; a decimal string
  keeps every digit, also for `array-int64` items and multipart values. Affected: clients that send ids past
  2^53 - 1 as JSON numbers (JavaScript cannot hold them exactly anyway). Do: send such ids as strings.
- **BUG-046, `api` `ProxyHTTPAPIClient`.** Before: every 2xx answer from the downstream was turned into a 500.
  Now: a 2xx answer reaches the handler with its body. Affected: handlers that call it. Do: drop any
  workaround that expected the 500.
- **BUG-047, `api` `npwp` field format.** Before: any text holding 15 or 16 digits passed. Now: a value
  without `.` or `-` must be the digits alone. Affected: clients that sent spaces or other characters around
  the number. Do: send the bare digits or the dotted form.
- **BUG-049, `api` `DXAPIManager.StopAll`.** Before: it did not stop the servers and waited until the group's
  context was cancelled another way. Now: it shuts every server down, then waits for the error group it was
  started with, so it returns once everything else in that group has ended too. Affected: services that call
  it and relied on it blocking. Do: nothing, unless shutdown order depended on the old wait. `DXApp.Stop`
  stops the tasks first, and `task.DXTaskManager.StopAll` still does not stop them, so in an app with tasks
  `Stop` still blocks there (open, not yet fixed).
- **BUG-050, `api` `GetIPAddress`.** Before: a bare IPv6 address in `X-Proxy-Client-IP`, `X-Forwarded-For` or
  `X-Real-IP` came back as `""`. Now: the address itself, without brackets. Affected: audit logs and rate
  limits keyed on the client address, which saw every such IPv6 client as one empty address. Do: nothing.
- **BUG-051, `log` `LogText`.** Before: an error logged with a location was recorded under the log's prefix.
  Now: the caller's location is kept; the prefix stands in only for an empty one. Affected: log searches
  keyed on the prefix for those lines. Do: search on the location too.
- **BUG-052, `log` Telegram alerts.** Before: cut at byte 4096, no timeout. Now: cut at 4096 characters on a
  character boundary, sent with a 10 s deadline; a failed send is logged through `slog`. Affected: services
  that set a Telegram bot. Do: nothing.
- **BUG-053, `configuration` dumps (`ShowToLog`, `AsNonSensitiveString`).** Before: a credential inside an
  array of objects, or a `*SecureValue` in an array, was written out in clear. Now: it is masked like one in
  a nested object, and the configuration itself is left unchanged. Affected: log readers who found those
  values in start-up dumps. Do: rotate any secret that was logged that way.
- **BUG-054, `configuration` `GetInt` and `GetInt64`.** Before: a number from a JSON file (and, for
  `GetInt64`, a YAML file) was refused with `CONFIGURATION_GET_INT*_TYPE_ERROR`. Now: whole numbers of any of
  those decodings are read; a fraction, a value out of range or a float past 2^53 is refused with the reason.
  Affected: code that worked around the refusal. Do: the workaround can go.
- **BUG-055, `endpoint_rate_limiter` `ResetAll`.** Before: it also deleted the keys of limiters whose prefix
  starts with this one's, and of groups its name matched as a glob. Now: only this limiter's own group keys.
  Affected: code that relied on the wider reset. Do: reset each limiter on its own.
- **BUG-056, `auth/simple` `Authenticate`.** Before: any Redis key holding JSON was accepted as a session, and
  any key named got the session TTL. Now: only a 64-character lowercase hex value, the form `Login` makes,
  is looked up; anything else is an unknown session. Affected: callers that passed other keys. Do: pass the
  key `Login` returned.
- **BUG-057, `sso` `DXOrganization.ApplyData`.** Before: a missing or mistyped field panicked. Now: it returns
  `SSO_ORGANIZATION_FIELD_INVALID:<field>`. Affected: code that recovered from the panic. Do: check the error.
- **BUG-060, `login_system` session numbers.** Before: a whole number past 2^53 stored in a session (a user
  id) came back rounded, as another value, and an update wrote the rounded value back. Now: every digit is
  kept; whole top-level numbers are still `int64` and every other number `float64`, as before. Affected:
  sessions of users whose id is past 2^53. Do: nothing.
- **BUG-062, `login_system` negative tenant ids.** Before: a tenant id below zero shared tenant 0's session
  keys. Now: every tenant id other than 0 has its own prefix (`t-5:`). Affected: deployments with negative
  tenant ids. Do: nothing; those tenants' users sign in again once.
- **BUG-063, `login_system` RedisWithDB `InstanceUpdateSessionData`.** Before: a failed Redis or database
  write was logged and `nil` returned. Now: the failure is returned. Affected: callers that ignored the
  error. Do: handle it.
- **BUG-064, `api` `HTTPClientDo` GET parameters** (also `HTTPClient`, `HTTPClient2`, `ProxyHTTPAPIClient`).
  Before: keys and values went into the query string unescaped, so `&`, `=` or `#` in a value added or cut
  parameters. Now: each is escaped, and the keys go out sorted. Affected: callers that escaped their values
  themselves. Do: pass the values raw, or they are escaped twice.
- **BUG-065, `sso` `DatabaseTableUserFieldUserId`.** Before: it was read from
  `database_table_user_field_user_login`, so it always named the login column. Now: it is read from
  `database_table_user_field_user_id`, falling back to the login column when that key is missing; a value
  that is not a string is refused. Affected: `db_password` organizations. Do: nothing for existing
  configurations; add the key to name a separate id column.
- **BUG-066, `login_system` DBOnly and RedisWithDB session lookups.** Before: a session was found in the
  session table by its key alone, whatever the instance's tenant. Now: also by
  `appmanagement_appinstance_id` = the instance's `TenantId`, the value it was registered with. Affected:
  deployments that read, update or remove a session through an instance with another tenant id than the one
  that registered it. Do: use the registering tenant's instance, or `LoginSystemManager`, which finds it.
- **BUG-067, `api` OpenAPI binder.** Before: a POST or PUT with an `application/x-www-form-urlencoded` or
  `text/plain` request body bound, and every call to it was answered 422. Now: the document is refused at
  load with `OPENAPI_UNSUPPORTED_MEDIA_TYPE`, naming the operation. Affected: services whose document
  declares such a body; they now stop at startup instead. Do: declare the body as `application/json`,
  `multipart/form-data` or `application/octet-stream`.
- **BUG-068, `databases` `DXDatabaseTx.TxDelete`** (also `tables` `TxHardDelete`, `TxDeleteById`). Before: a
  delete that succeeded returned a nil result, and one that failed returned no error; `login_system` panicked
  on every logout, kick and expiry in DBOnly and RedisWithDB mode. Now: the result and the error are
  returned. Affected: callers of these in a transaction, and DB-mode session stores. Do: handle the error a
  failed delete now returns.
- **BUG-069, `api` `HTTPClientDo` GET url** (also `HTTPClient`, `HTTPClient2`, `ProxyHTTPAPIClient`). Before:
  the parameters were joined to the url with a bare `?`, so a url that already held a query went out as
  `?a=1?b=2` (the downstream read `a` as `1?b=2` and no `b`), and no parameters left a trailing `?`. Now: the
  url's own query is kept as written and the parameters follow it after `&`; with none, the url goes out
  unchanged. Affected: callers that put a query in the url, or that worked around the stray `?`. Do: drop
  any such workaround.
- **BUG-070, `task` a task that succeeds.** Before: the process panicked after every successful `OnExecute`.
  Now: the task carries on. Affected: every service with tasks. Do: nothing.
- **BUG-071, `task` `DXTaskManager.StopAll`** (and `app` `DXApp.Stop`). Before: it stopped no task and waited
  for the whole error group, so `DXApp.Stop` in an app with tasks and an API never returned, and a task
  slept out its `after_delay_sec` before seeing a cancel. Now: it cancels every task, a sleeping task wakes
  at once, and it returns when its own tasks have ended, with the first error one of them ended with.
  Affected: services with tasks that stop through `DXApp.Stop` or `StopAll`. Do: nothing, unless shutdown
  relied on the old wait; a task's `OnExecute` should watch `task.Context` to end a long run early.
- **BUG-072, `task` configuration without `after_delay_sec`.** Before: `StartAll` failed and no task started.
  Now: the task keeps the delay `NewTask` was given; a value that is not a whole number is refused with
  `TASK_CONFIGURATION_AFTER_DELAY_SEC_INVALID:<task>`. Affected: configurations that left the key out. Do:
  nothing.
- **BUG-073, `utils/json` getter errors** (`GetString`, `GetNumber`, `GetInt64`, `GetInt`, `GetFloat*`,
  `GetTime`). Before: the error text held the whole map, `can not get k as int64 from map[...]`. Now:
  `can not get "k" as int64: the value is a string` or `: key not found`, with no value. Affected: log
  readers, and anything that matched the old text. Do: rotate any secret a log may hold from such an error.
- **BUG-074, `utils/json` `GetNumber` and the integer getters.** Before: `1.5` read as an integer came back as
  `1`, an out-of-range value wrapped, NaN and infinities passed, an `int` asked as `int64` was refused, and
  `GetNumberWithDefault` gave the default for anything but a float64. Now: a value the type cannot hold
  exactly is refused with the reason (a float64 past 2^53 included: send such ids as text); every Go
  integer and float type is read with a range check; `GetNumberWithDefault` gives the default only where
  `GetNumber` errs. Affected: callers that fed fractions or huge numbers into integer getters. Do: handle
  the error, or read the value as a float.
- **BUG-075, `utils/json` `DeepMerge`.** Before: a nil target panicked. Now: a new map is returned. Affected:
  none that worked. Do: nothing.
- **BUG-076, `utils` `MaskForLog` and `MaskForAnswer`.** Before: a `map[string]string`, `map[string][]string`
  or `[]string` was logged as one value, so a credential inside it went out in clear. Now: typed maps with
  string keys and typed slices are walked like `map[string]any` and `[]any`, each field and element masked
  under its own key; in the output they are `map[string]any` and `[]any`. Affected: log readers, and code
  that type-asserts the masked copy. Do: rotate any secret a log may hold; assert the generic types.
- **BUG-077, `utils` `IsValuesMatch`** (and `tables`' unique-field check on insert and update). Before: two
  different ids past 2^53 matched, so a duplicate unique value was taken for the caller's own row;
  `[]byte` pairs panicked. Now: integers are compared exactly, `[]byte` by content. Affected: tables with
  large ids. Do: nothing.
- **BUG-078, `utils` `ConvertToInterface*FromAny`.** Before: nil was refused by the bool, int, int64, float64
  and map forms, and the array form refused every `[]any`. Now: nil gives nil there, and `[]any` is
  accepted. Affected: callers that relied on the refusal. Do: check for a nil result.
- **BUG-079, `utils` `ConvertToInt64`, `ConvertToInt`, `ConvertToInterfaceIntFromAny`,
  `ConvertToInterfaceInt64FromAny`.** Before: `1.5` became `1`, and out-of-range floats came back as
  whatever the platform gave. Now: refused with `FLOAT_NUMBER_IS_NOT_INTEGER`, `FLOAT_NUMBER_OUT_OF_RANGE` or
  `INTEGER_OUT_OF_RANGE_FOR_INT`. Affected: callers passing fractional floats. Do: round on purpose before
  the call.
- **BUG-080, `utils` `GetAllActualBindingAddress`, `TimeSubToString`.** Before: an address without a port, or a
  value that is not a `time.Time`, panicked. Now: nil and `""`. Affected: none that worked. Do: nothing.
- **BUG-081, `utils/crypto/datablock` Ed25519 key length.** Before: a key of the wrong length panicked. Now:
  `ED25519_PRIVATE_KEY_LENGTH_INVALID` or `ED25519_PUBLIC_KEY_LENGTH_INVALID`. Affected: none that worked. Do:
  nothing.
- **BUG-082, `utils/crypto/rand` `Float64` and `RandomString`.** Before: `Float64` could return 1.0, and
  `RandomString` cut characters past ASCII into bytes. Now: `Float64` is in `[0, 1)` in steps of 2^-53, and
  `RandomString` returns `n` whole characters (`len` in bytes is more than `n` for such a charset), `""` for
  `n < 1`. Affected: callers with a non-ASCII charset. Do: count characters, not bytes.
- **BUG-083, `language` `ParseDictionary`.** Before: entries after a line past 64 KiB were dropped. Now: all
  lines are read. Affected: dictionaries with such a line. Do: nothing.
- **BUG-084, `secure_memory` empty secrets.** Before: `Secure("")` could not be resolved. Now: it resolves to
  `""`. Affected: configurations with a blank secret. Do: nothing.
- **BUG-085, `testing` Style0, Style1, `DoHTTPClientTest`, `THTTPClient`.** Before: a negative test with an
  error body always failed, a chunked body was not checked, a failed request panicked on a nil dump. Now:
  the body is read whatever the status and framing, and a failed request fails the test with its error.
  Affected: test suites using these helpers; a positive test with a chunked body is now really checked and
  may newly fail. Do: fix what the newly checked tests report.
- **BUG-086, `utils/jwt` `Validate`.** Before: with an empty key, a token signed with an empty key was valid.
  Now: an empty key is refused with `JWT_VALIDATION_KEY_IS_EMPTY`; only HS256, HS384 and HS512 are accepted.
  Affected: callers whose key could be blank. Do: configure the key.
- **BUG-087, `utils/lv` readers.** Before: a length field past the data was allocated first (four bytes could
  ask for 8 GiB), then failed with `EOF`. Now: refused before any allocation with `LV_LENGTH_EXCEEDS_DATA`
  (`LVLE_...`), wrapping `io.ErrUnexpectedEOF`. Affected: callers matching `io.EOF` on a short value. Do: match
  `io.ErrUnexpectedEOF`, or just the error.
- **BUG-088, `utils/http` `RequestContentType.String()`.** Before: the form encoding was spelled
  `application/x-public-form-urlencoded`. Now: `application/x-www-form-urlencoded`. Affected: code or
  generated docs that compared the old text. Do: use the registered name.
- **BUG-089, `utils/http/client` `HTTPClient`, `HTTPClientReadAll`.** Before: a nil body was refused, and an
  unsupported body's value was written into the error. Now: a nil body sends none; an unsupported body is
  refused with `HTTP_CLIENT_BODY_TYPE_NOT_SUPPORTED:<type>:...`. Affected: code that matched the old
  `SHOULD_NOT_HAPPEN:TYPE_CANT_BE_CONVERTED_TO_BYTES` text. Do: match the new code.
- **BUG-090, `utils/os` `LoadEnvFile`.** Before: a comment line holding `=` was set as a variable named after
  the text before the `=`. Now: blank and `#` lines set nothing. Affected: anything that read such a
  variable (unlikely on purpose). Do: nothing.
- **BUG-091, `utils/os` `GetEnvDefaultValueAsInt`.** Before: a bad value panicked with strconv's message,
  holding the value but not the variable's name. Now: it panics with `ENV_VALUE_IS_NOT_AN_INTEGER:<name>:<reason>`.
  Affected: nothing that recovers the panic by its text. Do: nothing.
- **BUG-092, `utils/xlsx` `OpenReader`.** Before: `MaxFileSize` set to `math.MaxInt64` read nothing and refused
  every workbook. Now: the workbook is read up to that size. Affected: callers that set that value. Do: nothing.
- **BUG-093, `utils/tls` server deny-file and CA reload.** Before: two handshakes that saw different reloads
  could leave the older deny-file's suites and curves in force. Now: the newest reload always wins.
  Affected: servers with a `deny-file` or `ca-files` that change at run time. Do: nothing.
- **BUG-094, `utils/tls/tlstest` serials.** Before: issuing certificates from parallel tests raced and could
  repeat a serial. Now: it is safe from parallel tests. Affected: tests that use `tlstest` in parallel.
  Do: nothing.
- **BUG-095, `utils` `ConvertToInterfaceStringFromAny` and its `Must` form.** Before: a float64 became text with
  six decimals (`1.5` -> `"1.500000"`, `1e-7` -> `"0.000000"`). Now: the shortest exact text (`"1.5"`,
  `"0.0000001"`). Affected: code that compares, stores or keys on that text. Do: expect the new form;
  stored values written before keep their old text.
- **BUG-097, `utils/http/client` handshake warning and trace.** Before: the full URL, query values and any
  password in it, went into the warning and the span. Now: query values read `REDACTED` and a password is
  masked; the returned error is unchanged. Affected: log searches or dashboards that read query values from
  these lines. Do: search by host and path.
- **BUG-098, `redis` `Set`, `Get`, `GetEx`, `MustGet` errors.** Before: the error and the trace span held the
  value (or its bytes). Now: they name the Redis and the key only. Affected: log searches on the value. Do:
  search by key.
- **BUG-100, `redis` operations before `Connect`.** Before: a nil pointer panic. Now: an error
  `REDIS_NOT_CONNECTED:<NameId>`. Affected: none that worked before. Do: nothing.
- **BUG-101, `vault` `VaultMapString`, `VaultMapping`.** Before: a nil pointer panic when `Start` had not run
  or the path did not exist. Now: an error naming the path. Affected: none that worked before. Do: nothing.
- **BUG-102, `vault` `VaultMapString`.** Before: keys were replaced one by one in random order, so where one key
  starts another (`DB`, `DB_PASS`) the result changed from run to run, and a value holding a placeholder was
  replaced again. Now: the longest placeholder wins and each value is put in as it is. Affected: texts with
  such keys, or secrets that hold `<prefix>KEY`. Do: nothing, unless a secret relied on the second pass.
- **BUG-103, `vault` reads.** Before: the context was ignored; a cancelled caller waited up to the client's
  timeout. Now: the read ends with the context. Affected: callers that pass a short-lived context. Do:
  nothing.
- **BUG-112, `vault` `DXAppRoleClient.Stop`.** Before: with a renewal or login in flight it waited up to
  `Timeout`, then reported the request to `OnAuthError`. Now: the request ends at once and nothing is
  reported. Affected: services that stop the client at shutdown. Do: nothing.
- **BUG-104, `object_storage` uploads of unknown length.** Before: each took about 537 MiB of memory, and a
  chunked body was not held to the endpoint's `RequestMaxContentLength`. Now: a 16 MiB part
  (`UnknownSizePartSizeBytes`), so one such upload stores at most about 156 GiB; `ReceiveStreamObject`
  answers 413 `REQUEST_MAX_CONTENT_LENGTH_EXCEEDED` past the endpoint's limit. Affected: endpoints that take
  chunked uploads. Do: raise `UnknownSizePartSizeBytes` if objects of unknown length can pass 156 GiB.
- **BUG-105, `object_storage` `SendStreamObject` Content-Disposition.** Before: the name went in unescaped.
  Now: quoted and escaped (RFC 2231 outside ASCII). Affected: clients that parsed the header by hand. Do:
  parse it as a media type.
- **BUG-106, `object_storage` `SendStreamObject` file name.** Before: always the object's name. Now: the
  object's `x-amz-meta-filename` metadata when it has one. Affected: downloads of objects stored with that
  metadata by another client. Do: nothing.
- **BUG-107, `object_storage` `ConnectAll`, `ConnectAllAtStart`.** Before: a configuration error came back as
  "Cannot configure to databases <name> to connect". Now: `OBJECT_STORAGE_CONFIGURATION_ERROR:<name>` with
  the cause. Affected: log searches on the old text. Do: search on the new code.
- **BUG-108, `app` `SetupNewRelicApplication`.** Before: it used `app.App`'s `NameId` whatever the receiver.
  Now: the receiver's. Affected: only code that calls it on a `DXApp` other than `app.App`. Do: nothing.
- **BUG-109, `app` OpenAPI dump.** Before: an API `NameId` such as `../x` wrote outside the dump directory.
  Now: the dump is refused with `OPENAPI_DUMP_API_NAME_NOT_A_FILE_NAME` before anything is written.
  Affected: services with such a `NameId`. Do: rename the API.
- **BUG-110, `websocket/gorillaws` dial through a proxy.** Before: a proxy reply such as `HTTP/1.1 407` (no
  reason phrase) panicked. Now: an error naming the status. Affected: none that worked before. Do: nothing.
- **BUG-111, `examples/db_testing`.** Before: the example deferred `dtx.Finish(&log.Log, err)`, which commits a
  failed transaction. Now: `defer func() { dtx.Finish(&log.Log, err) }()`. Affected: code copied from the
  example. Do: make the same change there.
- **BUG-099, `redis` pool settings.** Before: `pool_size`, `min_idle_conns`, `max_conn_age_minutes` and
  `idle_timeout_minutes` from a configuration file were ignored and go-redis's defaults applied. Now: they are
  used; a value that is not a whole number from 0 up is logged as a warning and the default applies.
  Affected: services whose configuration sets them; the pool now has the size the file asks for. Do: check
  those values before upgrading.
- **BUG-113 and BUG-114, `databases/sqlfile` (`SqlFile`, `DXDatabase.ExecuteFile`).** Before: every non-ASCII
  character of a script was executed as two to four wrong characters (`'café'` became `'cafÃ©'`), and a
  PostgreSQL function body that starts right after its dollar-quote tag (`$$BEGIN`) was split at its first
  `;`. Now: the text is executed as written, and such a body stays one statement. Affected: scripts with
  non-ASCII text, which stored it wrong, and scripts with such bodies, which failed. Do: check data loaded
  from such scripts before the upgrade.
- **BUG-115, `databases` `CheckDatabaseError` / `ReplaceErrorMessage`.** Before: a relabelled driver error
  (`ERROR_DB_DUPLICATE_KEY`, `ERROR_DB_NOT_CONNECTED`) no longer held the driver error, so `errors.Is` and
  `errors.As` on it failed. Now: the driver error is its cause. Affected: code that tests those errors with
  `errors.Is` / `errors.As`, which now matches. Do: nothing.
- **BUG-116, `databases` `IsConnectionError` on Oracle.** Before: an Oracle error whose text held "timeout",
  "socket" and the like (a table named `SESSION_TIMEOUT`) counted as a lost connection and was retried. Now:
  Oracle errors are judged by their ORA code. Affected: Oracle services. Do: nothing.
- **BUG-117, `databases` `IsErrorType`.** Before: a target error with an empty message matched every error.
  Now: it matches only itself. Affected: callers passing such a target. Do: nothing.
- **BUG-119, `databases` `DXDatabaseManager`.** Before: `ConnectAll` and `ConnectAllAtStart` failed with
  "Cannot configure to databases X to connect" and no reason; `LoadFromConfiguration` panicked on a name
  that is not loaded. Now: "cannot configure database X to connect: <reason>", and an error for the missing
  configuration. Affected: log searches on the old text. Do: search on the new text.
- **BUG-120, `databases` configuration.** Before: `pool_max_open_conns`, `pool_max_idle_conns`,
  `pool_conn_max_lifetime_minutes`, `pool_conn_max_idle_time_minutes` and `create_script_files` from a
  configuration file were ignored and the defaults (5, 3, 60, 30, none) used. Now: the configured values
  apply; one that cannot be used is logged as a warning and the default kept. Affected: services with these
  keys in their configuration, whose pools now take the configured sizes. Do: check the values are the ones
  wanted.
- **BUG-121, `databases` `Connect`.** Before: after a failed first ping `Connection` (and `PgxPool`) stayed
  set to an open pool. Now: both are closed and nil after the error. Affected: code that read `Connection`
  after a failed `Connect`. Do: check `Connected` or the error instead.
- **BUG-122, `databases` `CheckIsErrorBecauseDbNotExist`.** Before: always false on PostgreSQL, and a nil
  error panicked. Now: true for SQLSTATE 3D000, false for nil. Affected: callers that create the database
  when it is missing, which now runs. Do: nothing.
- **BUG-123, `databases` connection strings.** Before: the PostgreSQL and SQL Server connection strings
  held the user name, password and database name unquoted, so a space, quote or `;` broke them. Now: each
  value is quoted for its driver. Affected: code that compares `ConnectionString` text. Do: compare the
  parsed values instead.
- **BUG-124, `databases/export` CSV to a file.** Before: a write or close failure (a full disk) returned nil
  and left an empty or cut file. Now: the error is returned, naming the file, and the file is removed.
  Affected: callers of `ExportQueryResults` with `CSV`. Do: nothing.
- **BUG-125, `databases/export` `Timezone`.** Before: an unknown zone was ignored and timestamps kept their
  own zone. Now: `ExportQueryResults` and `ExportToStream` fail with "unknown export timezone". Affected:
  callers passing a zone name the Go time database does not know. Do: pass an IANA name such as
  `Asia/Jakarta`, or "" for the timestamps' own zone.
- **BUG-126, `databases/models` views, materialized views and triggers.** Before: a table of a schema was
  named `schema.table` (database `schema`) in view, materialized view and trigger DDL on MariaDB, and a
  joined table (the JOIN target and its columns) was named by its model name on every engine, without
  `UseTableSuffix` or `PhysicalTableName`. Now: every table a view, materialized view or trigger reads is
  named as CREATE TABLE made it (`` `schema.table` `` on MariaDB, the suffix or physical name everywhere); a
  joined view keeps its own name. Affected: MariaDB models with a schema; on any engine, views joining a
  table that has a suffix or a physical name. Do: re-create those triggers, views and materialized views;
  on MariaDB the views' own names were still wrong until BUG-136 (next release after v1.137.0).
- **BUG-127, `databases/models` generated columns.** Before: the column name was unquoted. Now: quoted like
  every other column, except a PostgreSQL name with capitals (unchanged). Affected: none for plain lower-case
  names. Do: nothing.
- **BUG-128, `databases/models` PostgreSQL constraint triggers.** Before: `CREATE TRIGGER ... DEFERRABLE`
  (refused by PostgreSQL). Now: `CREATE CONSTRAINT TRIGGER`. Affected: models with `IsConstraint`. Do: nothing.
- **BUG-129, `databases/models` MariaDB triggers.** Before: a trigger with several events was created for the
  first one only. Now: `CreateDDL` returns an error. Affected: MariaDB models with such triggers. Do: define
  one trigger per event.
- **BUG-130, `databases/models` `SelectOne` on Oracle.** Before: `LIMIT 1` (ORA-00933). Now:
  `FETCH FIRST 1 ROWS ONLY`. Affected: Oracle users of `SelectOne`. Do: nothing.
- **BUG-131, `databases/models` database and schema DDL.** Before: an unknown engine panicked; PostgreSQL
  extensions were unquoted. Now: an error, and `CREATE EXTENSION IF NOT EXISTS "name"`. Affected: code that
  recovered the panic. Do: check the error.
- **BUG-135, `databases/models` `ModelDBTable` query helpers.** Before: `SelectOne`, `SelectMany`, `Insert`,
  `Update` and `Delete` named a MariaDB table of a schema `schema.table` (table of database `schema`). Now:
  `` `schema.table` ``, the table CREATE TABLE made; `Delete` takes the engine:
  `Delete(db, dbType, where, args...)`. Affected: every caller of `ModelDBTable.Delete` (compile error), and
  MariaDB models with a schema. Do: pass the engine to `Delete`, as the other four helpers take it.
- **BUG-137, `databases/models` MariaDB index method.** Before: `CREATE INDEX i ON t USING HASH (c)`
  (refused by MariaDB). Now: `CREATE INDEX i USING HASH ON t (c)`. Affected: MariaDB models with an index
  method other than BTREE. Do: nothing.
- **BUG-138, `databases/models` index INCLUDE columns.** Before: written bare. Now: quoted like the indexed
  columns. Affected: PostgreSQL and SQL Server indexes with INCLUDE; a column with capitals now names the
  column CREATE TABLE made. Do: nothing.
- **BUG-139, `databases/models` foreign keys.** Before: `References: "sales.customers.id"` was written as
  `REFERENCES sales.customers` even when that model table is created as `customers_t` (`UseTableSuffix`)
  or under a `PhysicalTableName`. Now: the physical name. Affected: models whose foreign keys point at such
  tables (their CREATE TABLE was refused before). Do: nothing.
- **BUG-024, `databases/db/query/utils` IN clauses and `db.SQLExpression`.** Before:
  `SQLBuildWhereInClauseStrings` wrote string values inline (injectable on MariaDB and MySQL), and a
  `db.SQLExpression` in a where map could not carry bound values. Now: `SQLBuildWhereInClauseStringsFor` and
  `SQLBuildWhereInClauseInt64For` take the engine and return the clause with its values bound, `1=0` for an
  empty list, and an error past the engine's parameter limit; `db.SQLExpression` has an `Arguments` field that
  every where map, set map and builder binds with the statement (the encrypted update refuses an expression
  with `Arguments`, since it binds by position). The old helpers are unchanged and marked `Deprecated`. Since
  `SQLExpression` now holds a map, it is no longer comparable: `a == b` on two of them does not compile, and
  comparing two through `any` panics. Its second field also breaks two other uses at compile time: an
  unkeyed literal such as `db.SQLExpression{"NOW()"}` (too few values in struct literal), and a map keyed by
  `SQLExpression` or any other use that needs a comparable type (invalid map key type). The encrypted select
  (`SelectWithEncryption` and the calls built on it) now writes its where conditions in key order and binds
  every expression's `Arguments` before naming a plain entry, so the statement is the same on every run.
  Affected: callers of the old helpers (deprecation warnings from linters), code that compares
  `SQLExpression` values, writes it unkeyed or uses it as a map key. Do: move to the `For` helpers, or to
  `SelectQueryBuilder.BuildInClause` / `TableSelectQueryBuilder.In`; compare `.Expression` instead of the
  whole value; write the keyed form `db.SQLExpression{Expression: "NOW()"}`; key a map by `.Expression`.

## Reporting bugs and contributing

GitHub issues and discussions are off on this repository, and pull requests from outside contributors are
not accepted: public issues are used as a lead-in to malicious pull requests that claim to fix them, so bugs
are tracked in files instead.

- **Bug reports and enhancement requests**: email <hardyanto.donny@gmail.com> with `dxlib` in the subject,
  the version tag, what you ran and what happened. Every report is acknowledged; a confirmed bug gets a
  `BUG-NNN` entry in [BUG_OUTSTANDING.md](BUG_OUTSTANDING.md), moves to [BUG_HISTORY.md](BUG_HISTORY.md)
  when fixed, and the fixing commit says `Fixes BUG-NNN`. Those two files and the git history are the public
  archive of reports and their outcome.
- **Security weaknesses**: never by email or in public; follow [SECURITY.md](SECURITY.md).
- **Changes**: the maintainer makes them from the reports. Every change meets the same bar before it is
  committed: `gofmt`, `go vet` and `go test -race ./...` clean (the CI workflow runs the same on every
  push), a test for each new behaviour and for each bug fixed, and the dependency scan and licence check
  below for any dependency change.

## Dependencies

Every new or upgraded dependency is scanned and its licence checked before the change is committed.
From the repo root, after `go get` and `go mod tidy`:

    syft dir:. -q -o cyclonedx-json=/tmp/dxlib-sbom.cdx.json
    grype sbom:/tmp/dxlib-sbom.cdx.json
    osv-scanner scan source -r .
    govulncheck ./...
    trivy fs --scanners vuln .

The databases disagree at times, so all five run and the union counts. Every dependency must be open
source under an OSI-approved licence; syft lists the licences from the module cache after
`go mod download`:

    SYFT_GOLANG_SEARCH_LOCAL_MOD_CACHE_LICENSES=true syft dir:. -q -o json \
      | jq -r '.artifacts[] | [.type, .name, .version, ([.licenses[]?.value] | join(" | "))] | @tsv'

An empty licence column means syft could not name it: read the package's licence file. The commit
message records the scan result and the licences.

### Accepted findings: `.dependency-allowlist.json`

A finding that no version change can clear is recorded in `.dependency-allowlist.json` at the repo
root. The pre-commit dependency scan reads it, so an entry can arrive in the same commit as the
dependency it covers:

    {"licences":           {"<name>[@<version glob>]": "<SPDX licence, checked by hand>"},
     "licence_exceptions": {"<name>[@<version glob>]": "<why the owner accepted it>"},
     "vulnerabilities":    {"<GO-, GHSA- or CVE- id>": "<why the owner accepted it>"}}

A vulnerability is accepted only on the owner's word, and only with proof from govulncheck that no
dxlib code calls the vulnerable package: its report must say the code is affected by 0
vulnerabilities, with the finding listed under modules that are required but not called. The entry
says why, when it was accepted and when to look at it again. It is removed once a fixed release
exists.

Current entries:

- `GHSA-fjhj-hvgg-j937` in `go.opentelemetry.io/otel/exporters/otlp/otlptrace` v1.48.0, accepted
  2026-12-30. A false alarm: the OSV entry has no fixed version for this module, but the advisory on
  GitHub limits it to versions below 1.3.0, and v1.48.0 of the module has no retry code. This is an
  exception to the rule above: govulncheck does not report the advisory, so the proof is the range on
  GitHub and the source. The entry holds for each version, so it also hides the real fault of the
  exporters `otlptracehttp` and `otlpmetrichttp` below v1.48.0: do not go back to one. Review by
  2027-03-30, or sooner if the OSV entry gets the limit.

A project that depends on dxlib inherits this finding through dxlib's `go.mod`. It can accept it the
same way, citing this entry, when its own `go.mod` has v1.48.0 or newer of the exporters.

`GO-2026-5932` (`golang.org/x/crypto/openpgp`), accepted
2026-10-05, was removed once dxlib required `golang.org/x/crypto` v0.60.0, which no longer holds that
package. A project on dxlib v1.141.0 or older still inherits the finding through dxlib's `go.mod`; a
newer dxlib, or its own requirement of `golang.org/x/crypto` v0.60.0, clears it.

Trivy has no reachability filter and does not read the allowlist, so an accepted finding is also
listed in `.trivyignore` with its review date as the expiry (`<id> exp:<date>`). When the
entry expires Trivy reports the finding again, which is the prompt to review it.

## Deprecations and migrations

Upgrading across several releases: follow [MIGRATION.md](MIGRATION.md), which has one section per breaking
release and an upgrade checklist. The notes below are the deprecations in progress.

### `object_storage`: from MinIO to any S3-compatible server

- `object_storage` works with any S3-compatible server: SeaweedFS is what we run, and the last MinIO Community
  Edition release is expected to work (it is no longer tested here: it publishes no image any more). It sends no `Content-MD5` and has no MD5 code in its build.
- `dxlib.object_storage` is the universal name: tracer `dxlib.object_storage`, spans `object_storage.<operation>`,
  attributes `object_storage.operation` and `object_storage.bucket`, error strings `OBJECT_STORAGE_*`, storage
  type `S3` and configuration value `"s3"`.
- MINIO_* error strings: last in v1.137.0; from the release after v1.137.0 they are OBJECT_STORAGE_*:
  `MINIO_CLIENT_CONNECT_ERROR` -> `OBJECT_STORAGE_CLIENT_CONNECT_ERROR`, `MINIO_ERROR` -> `OBJECT_STORAGE_ERROR`,
  `MINIO_OBJECT_STAT_ERROR` -> `OBJECT_STORAGE_OBJECT_STAT_ERROR`. There is no alias.
- Done in the release after v1.137.0, with no deprecation period: the `Minio` const, the `"minio"` storage type
  name and the `dxlib.minio` tracing names (tracer `dxlib.minio`, spans `minio.<operation>`, attributes
  `minio.operation` and `minio.bucket`, `peer.service` `minio`) are gone. Use `S3`, `"s3"` and the
  `dxlib.object_storage` names.
- The API: [LIBRARY.md, `object_storage`](LIBRARY.md#object_storage).

## Releasing

A release is a tag, one draft release on GitHub, the SBOMs on that draft, and then the publish. GitHub makes a
published release immutable, so nothing is published until both SBOMs are on the draft. The order:

1. `git tag -a vX.Y.Z <commit>` on the reviewed commit. The tag message is the release's hand-written notes:
   its first line is the headline, the body carries what consumers must know.
2. `git push origin vX.Y.Z`. This starts the Release workflow (`.github/workflows/release.yml`), which runs the
   build, vet and tests before it reaches GitHub, about two minutes.
3. Straight after the push, before the workflow finishes:
   `gh release create vX.Y.Z --verify-tag --draft --title vX.Y.Z --notes-from-tag`.
   The title must be the tag itself, nothing more. GoReleaser (`use_existing_draft` in `.goreleaser.yaml`)
   reuses a draft only when its title equals its `name_template`, which is the tag; it does not look at the
   draft's tag. A draft titled anything else is passed over and GoReleaser makes a second draft beside it, as
   happened on v1.133.0. GitHub's REST API cannot look up a draft by its tag, which is why GoReleaser matches on the
   title. Put the headline in the tag message, not in the title.
4. Wait for the workflow to finish (`gh run watch`). GoReleaser finds the draft, appends its changelog under the
   notes (`mode: append`) and uploads the source archive and checksums. Check there is one draft for the tag:
   `gh api repos/donnyhardyanto/dxlib/releases --jq '[.[] | select(.draft and .tag_name == "vX.Y.Z")] | length'`
   must print `1`.
5. `agentq sbom dxlib vX.Y.Z`: it scans the tag's tree, commits `sbom/<tag>/`, uploads both SBOMs to the draft,
   adds the scan summary to its notes, publishes it and checks both files are on it.

If step 3 came too late and the workflow has already made its own draft (titled with the tag), do not create
another: change that one with `gh release edit vX.Y.Z --notes-file <file>`.

Edit a draft only with `gh release edit`, never with a bare `PATCH` of `repos/.../releases/<id>`. GitHub drops a
draft's tag when an update leaves out `tag_name`, and the draft becomes `untagged-<hash>`; `gh release edit`
finds a draft by its tag and always sends `tag_name` back. A script that must use the API sends `tag_name` and
`draft: true` with every update.

Never publish a draft by hand: a release without its SBOMs claims what it does not carry.

## Compliance and Security

Every release's software bill of materials is committed in `sbom/<tag>/` at the root of this repository, in two
formats from the same syft run: CycloneDX JSON (`<name>-<version>.cdx.json`) and SPDX JSON
(`<name>-<version>.spdx.json`). Beside them are the report of each scanner that ran on the release's tree (grype
on the SBOM, osv-scanner on the source, govulncheck for each Go module, and the repository's own scanners when
it names any), `tools.json` with the scanners' versions and exit statuses, `allowlist-applied.json` with the
accepted findings that applied, and a README.md naming the tag, the commit scanned, the date and the result.
Both SBOMs are also attached to the GitHub release, uploaded while it is still a draft, and the release's notes
carry the scan summary; a release is published only once both files are on it.

The records go back to v1.128.0. Four releases carry no asset: v1.129.0, v1.130.0, v1.131.0 and v1.132.0 were
published by the release workflow within minutes of their tag push, GitHub makes a published release immutable,
and the upload that followed was refused, although their notes claimed the file (BUG-001 in
[BUG_HISTORY.md](BUG_HISTORY.md)). For those four, `sbom/<tag>/` is the SBOM; the records were made on
2026-10-28 from each tag's tree, and the scan found what the tree had then (`golang.org/x/net` 0.61.0 and
`go-jose/v4` 4.1.5, fixed in v1.132.1), so each README says `Result: findings`. The two files attached to
v1.132.1 were scanned on 2026-10-28 03:06 UTC and name one component the scan picked up outside the tree; the
committed `sbom/v1.132.1/` is a later scan of the same commit without it, and is the record to use.

To verify a release against its record: the commit in `sbom/<tag>/README.md` must be the tag's
(`git rev-parse <tag>^{commit}`), and where the release has the assets, `shasum -a 256` of the downloaded file
and of the committed one must agree. To run the scan again for a tag: `sbom-record <tag>` from the repository's
root scans the tag's tree, writes `sbom/<tag>/` and commits it. The scanners it runs are named in
`.agentq-release.json`; since the commit that added that file, trivy runs beside the four above, and its report
is `reports/scanner-0.txt`.

Accepted findings and licences, each with its reason, are in `.dependency-allowlist.json` (`vulnerabilities`,
`licences`, `licence_exceptions`); a scanner's own ignore file (`osv-scanner.toml`, `.grype.yaml`,
`.trivyignore`) holds its entries where one exists. Each `sbom/<tag>/` holds its own `osv-scanner.toml`,
because osv-scanner reads the committed SBOMs as inputs when it scans the whole repository (OpenSSF Scorecard
does so): the copy repeats the root's accepted finding and, for a record whose release had findings, names
those findings as that release's, so a scan of the current tree does not report a past release's dependencies
as the current ones. The record's own reports are untouched by it.
