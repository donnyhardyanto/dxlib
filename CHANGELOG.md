# Changelog

Every dxlib release, newest first, one section per tag. A change that breaks a consumer's build or changes what a
running consumer does is marked **BREAKING**. How to move a consumer across those changes is in
[MIGRATION.md](MIGRATION.md).

## Coverage and sources

- **Covered so far: v1.3.0 to v1.63.0** (the oldest 61 tags). Releases after v1.63.0 (v1.64.0 onwards, and the
  v1.27.2 to v1.27.12 maintenance tags) are not written up here yet.
- **Order**: tags are ordered by the date of the commit they point to (every tag in this range is lightweight, so
  that is the only date a tag carries), and tags on the same commit or the same day by version number. Every tag
  name in the repository has the form `vMAJOR.MINOR.PATCH`, with `-dev` on three pre-releases (v1.45.0-dev,
  v1.46.0-dev, v1.47.0-dev); no tag named `1.1.0` or `v.1.77.0` exists, locally or on GitHub. The v1.27.2 to
  v1.27.12 tags branch from v1.27.0 but were made in June 2025, after v1.71.0, so they belong to a later part.
- **Sources, for every tag**, in this order:
  1. The tag message. All tags in this range are lightweight, so the message is the commit subject; those were read,
     and none states a consumer-facing warning.
  2. The GitHub release notes (`gh release view <tag> -R donnyhardyanto/dxlib`). Only v1.6.0, v1.9.0 and v1.11.0
     have a body; it is quoted in their sections. v1.3.0 has no release.
  3. README.md, "Behaviour changes" and "Deprecations and migrations": they start at v1.136.0, so they say nothing
     about this range.
  4. BUG_HISTORY.md: one entry reaches back into this range (BUG-096, from v1.32.0).
  5. The exported API of each tag, read from the tag's own tree and compared with the tag before it (functions and
     methods with their parameter and result types, struct fields, interface methods, constants, variables,
     packages), plus the code of each behaviour change named below.
- A section that says "no breaking change recorded" lists what was checked. "Same commit as vX" means the two tags
  point at one commit, so nothing changed.

## v1.63.0 (2025-03-17)

Same commit as v1.61.0. No breaking change recorded (checked: release notes empty, tree identical to v1.61.0).

## v1.62.0 (2025-03-17)

Same commit as v1.61.0. No breaking change recorded (checked: release notes empty, tree identical to v1.61.0).

## v1.61.0 (2025-03-17)

- Added: request parameter types `int64p` (whole number above 0), `float64p` and `float32p` (above 0), `float64zp`
  and `float32zp` (0 or above) in `api.DXAPIEndPointRequestParameterValue.Validate`.
- **BREAKING** (behaviour): `table.DXTable.RequestCreate`, `table.DXRawTable.RequestCreate`,
  `table.DXRawTable.RequestEdit` and `table.DXRawTable.RequestEditByUid` return `nil` when the create or edit
  fails: the error is wrapped and dropped. Still so in v1.64.0; current code returns it again.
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
