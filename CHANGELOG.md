# Changelog

Every dxlib release, newest first, one section per tag. A change that breaks a consumer's build or changes what a
running consumer does is marked **BREAKING**. How to move a consumer across those changes is in
[MIGRATION.md](MIGRATION.md).

## Coverage and sources

- **Covered so far: v1.3.0 to v1.102.0** (the oldest 120 tags by date, including the v1.27.2 to v1.27.12
  maintenance tags). Releases after v1.102.0 (v1.103.0 onwards) are not written up here yet.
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
  2. The GitHub release notes (`gh release view <tag> -R donnyhardyanto/dxlib`). Only v1.6.0, v1.9.0, v1.11.0,
     v1.74.0 (a compare link) and v1.80.1 ("Security fix") have a body. v1.3.0 has no release, and no release exists
     from v1.94.0 on.
  3. README.md, "Behaviour changes" and "Deprecations and migrations": they start at v1.136.0, so they say nothing
     about this range.
  4. BUG_HISTORY.md: one entry reaches back into this range (BUG-096, from v1.32.0); none names a version from
     v1.64.0 to v1.102.0.
  5. The exported API of each tag, read from the tag's own tree and compared with the tag before it (functions and
     methods with their parameter and result types, struct fields, interface methods, constants, variables,
     packages), plus the code of each behaviour change named below. For v1.66.0 to v1.73.0, `gofmt -e` of every Go
     file, since some packages of those tags do not parse.
- A section that says "no breaking change recorded" lists what was checked. "Same commit as vX" means the two tags
  point at one commit, so nothing changed.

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
