# Migration guide

How to move a consumer of dxlib from an old version to a newer one, one release at a time. Each section below is a
release that changed the exported API or what a running consumer does. Releases not listed changed neither (see
[CHANGELOG.md](CHANGELOG.md), which also names the sources and how tags are ordered).

**Covered so far: v1.3.0 to v1.102.0**, including the v1.27.2 to v1.27.12 maintenance tags. Sections for
v1.103.0 and later are not written yet; past v1.102.0, follow README.md ("Behaviour changes", "Deprecations and
migrations") and the tag messages until they are.

Every section has the same parts, so it can be followed mechanically:

- **What changed**: one line.
- **Who is affected**: the code that must change.
- **How to detect it**: the compile error, a `grep` over the consumer, or the runtime symptom.
- **Before** and **After**: code or config.
- **Data or deployment steps**: SQL, re-encryption, config keys; "none" when there are none.

Signatures below are copied from the tags' own source; `...` stands for arguments that did not change.

## Index

| From version | To version | Section |
| --- | --- | --- |
| v1.3.0 | v1.4.0 | [v1.4.0](#v140) |
| v1.4.0 to v1.5.0 | v1.6.0 | [v1.6.0](#v160) |
| v1.6.0 to v1.8.0 | v1.9.0 | [v1.9.0](#v190) |
| v1.9.0 | v1.10.0 | [v1.10.0](#v1100) |
| v1.10.0 | v1.11.0 | [v1.11.0](#v1110) |
| v1.11.0 to v1.12.0 | v1.13.0 | [v1.13.0](#v1130) |
| v1.13.0 | v1.14.0 | [v1.14.0](#v1140) |
| v1.14.0 | v1.15.0 | [v1.15.0](#v1150) |
| v1.15.0 | v1.16.0 | [v1.16.0](#v1160) |
| v1.16.0 | v1.17.0 | [v1.17.0](#v1170) |
| v1.17.0 to v1.18.0 | v1.19.0 | [v1.19.0](#v1190) |
| v1.19.0 to v1.20.0 | v1.21.0 | [v1.21.0](#v1210) |
| v1.21.0 | v1.22.0 | [v1.22.0](#v1220) |
| v1.22.0 | v1.23.0 | [v1.23.0](#v1230) |
| v1.23.0 | v1.24.0 | [v1.24.0](#v1240) |
| v1.24.0 | v1.25.0 | [v1.25.0](#v1250) |
| v1.25.0 to v1.26.0 | v1.27.0 | [v1.27.0](#v1270) |
| v1.27.0 | v1.28.0 | [v1.28.0](#v1280) |
| v1.27.0 | v1.27.2 to v1.27.12 | [v1.27.2](#v1272) |
| v1.27.2 to v1.27.12 | v1.28.0 | [v1.28.0](#v1280), then onward from there |
| v1.28.0 | v1.29.0 | [v1.29.0](#v1290) |
| v1.29.0 | v1.30.0 | [v1.30.0](#v1300) |
| v1.30.0 to v1.31.0 | v1.32.0 | [v1.32.0](#v1320) |
| v1.32.0 to v1.34.0 | v1.35.0 | [v1.35.0](#v1350) |
| v1.35.0 to v1.38.0 | v1.39.0 | [v1.39.0](#v1390) |
| v1.39.0 to v1.43.0 | v1.44.0 | [v1.44.0](#v1440) |
| v1.44.0 to v1.46.0-dev | v1.47.0-dev | [v1.47.0-dev](#v1470-dev) |
| v1.47.0-dev | v1.48.0 | [v1.48.0](#v1480) |
| v1.48.0 | v1.49.0 | [v1.49.0](#v1490) |
| v1.49.0 | v1.50.0 | [v1.50.0](#v1500) |
| v1.50.0 to v1.56.0 | v1.57.0 | [v1.57.0](#v1570) |
| v1.57.0 | v1.58.0 | [v1.58.0](#v1580) |
| v1.58.0 to v1.59.0 | v1.60.0 | [v1.60.0](#v1600) |
| v1.60.0 | v1.61.0 | [v1.61.0](#v1610) |
| v1.61.0 to v1.64.0 | v1.65.0 | [v1.65.0](#v1650) |
| v1.65.0 | v1.66.0 to v1.72.0: do not stop there if the consumer imports `database/protected/utils`, `database2*`, `sso` or `table2`; go to v1.73.0 directly | [v1.66.0](#v1660), then [v1.68.0](#v1680), [v1.72.0](#v1720), [v1.73.0](#v1730) together |
| v1.65.0 to v1.67.0 | v1.68.0 | [v1.68.0](#v1680) |
| v1.68.0 to v1.71.0 | v1.72.0 | [v1.72.0](#v1720) |
| v1.72.0 | v1.73.0 | [v1.73.0](#v1730) |
| v1.73.0 | v1.74.0 | [v1.74.0](#v1740) |
| v1.74.0 | v1.75.0 | [v1.75.0](#v1750) |
| v1.75.0 to v1.77.4 | v1.77.5 | [v1.77.5](#v1775) |
| v1.77.5 to v1.77.7 | v1.78.0 | [v1.78.0](#v1780) |
| v1.78.0 | v1.79.0 | [v1.79.0](#v1790) |
| v1.79.0 | v1.80.0 | [v1.80.0](#v1800) |
| v1.80.0 to v1.81.0 | v1.82.0 | [v1.82.0](#v1820) |
| v1.82.0 | v1.90.0 | [v1.90.0](#v1900) |
| v1.90.0 | v1.91.0 | [v1.91.0](#v1910) |
| v1.91.0 | v1.92.0 | [v1.92.0](#v1920) |
| v1.92.0 | v1.92.2 | [v1.92.2](#v1922) |
| v1.92.2 to v1.93.0 | v1.93.1 | [v1.93.1](#v1931) |
| v1.93.1 | v1.94.0 | [v1.94.0](#v1940) |
| v1.94.0 to v1.95.0 | v1.96.0 | [v1.96.0](#v1960) |
| v1.96.0 to v1.97.0 | v1.98.0 | [v1.98.0](#v1980) |
| v1.98.0 to v1.100.1 | v1.101.0 | [v1.101.0](#v11010) |
| v1.101.0 | v1.102.0 | none: no breaking change recorded |

The pre-releases v1.45.0-dev to v1.47.0-dev sit on the path from v1.44.0 to v1.48.0; a consumer on v1.44.0 can go
straight to v1.48.0 by applying the v1.47.0-dev and v1.48.0 sections together.

## v1.4.0

- **What changed**: the module path changes from `dxlib/v3` to `github.com/donnyhardyanto/dxlib`.
- **Who is affected**: every consumer; every import of dxlib.
- **How to detect it**: `grep -rn '"dxlib/v3' --include=*.go .`; with the new version in `go.mod`, every
  `dxlib/v3/...` import fails to resolve.
- **Before**: `require dxlib/v3 v1.3.0` and `import "dxlib/v3/api"`.
- **After**: `require github.com/donnyhardyanto/dxlib v1.4.0` and `import "github.com/donnyhardyanto/dxlib/api"`.
- **Data or deployment steps**: drop any `replace dxlib/v3 => ...` line from `go.mod`, then `go mod tidy`.

## v1.6.0

- **What changed**: `api.DXAPIUser.ID` becomes `Id`, and the column names of every query result come back unquoted
  and lower-cased, for every driver.
- **Who is affected**: code that reads `DXAPIUser.ID`; code that reads a result row by an upper-case or quoted key
  (common with Oracle, which reports column names in upper case).
- **How to detect it**: compile error `DXAPIUser has no field or method ID`; at run time a row lookup such as
  `row["NAME"]` returns `nil`. `grep -rnE 'row\["[A-Z_]+"\]|\["\\"' --include=*.go .` finds the candidates.
- **Before**: `user.ID`, `row["USER_NAME"]`.
- **After**: `user.Id`, `row["user_name"]`.
- **Data or deployment steps**: none. An Oracle insert now upper-cases the table name and the returned id column
  itself.

## v1.9.0

- **What changed**: `db.ExcludeSQLExpression` and the `db.SQLPart*` builders take a `driverName string`.
- **Who is affected**: code that calls these builders directly (most consumers go through `database` and `table`
  and are not affected).
- **How to detect it**: compile error `not enough arguments in call to db.SQLPart...` or `db.ExcludeSQLExpression`.
- **Before**: `db.ExcludeSQLExpression(kv)`.
- **After**: `db.ExcludeSQLExpression(kv, dbConn.DriverName())`, the driver name of the connection the SQL runs on.
- **Data or deployment steps**: none.

## v1.10.0

- **What changed**: `db.MergeMapExcludeSQLExpression` and `db.SQLPartInsertFieldNamesFieldValues` take a
  `driverName string`.
- **Who is affected**: direct callers of those two functions.
- **How to detect it**: compile error `not enough arguments in call to db.MergeMapExcludeSQLExpression` (or
  `SQLPartInsertFieldNamesFieldValues`).
- **Before**: `db.MergeMapExcludeSQLExpression(m1, m2)`.
- **After**: `db.MergeMapExcludeSQLExpression(m1, m2, dbConn.DriverName())`.
- **Data or deployment steps**: none.

## v1.11.0

- **What changed**: `table.DXTable.MustGetByNameId` takes the name id as a `string`; `DXTable.TxMustGetById` takes
  the id as an `int64`. (v1.10.0 had them the wrong way round.)
- **Who is affected**: callers of those two methods.
- **How to detect it**: compile error `cannot use ... (variable of type int64) as string value in argument to
  t.MustGetByNameId`, or the reverse for `TxMustGetById`.
- **Before**: `t.MustGetByNameId(log, id int64)`, `t.TxMustGetById(tx, code string)`.
- **After**: `t.MustGetByNameId(log, nameid string)`, `t.TxMustGetById(tx, id int64)`.
- **Data or deployment steps**: none.

## v1.13.0

- **What changed**: `FormatIdentifier`, `DeformatIdentifier`, `DeformatKeys` and `PrepareArrayArgs` move from
  `database/protected/db` to the new package `database/protected/utils`.
- **Who is affected**: direct callers of those functions.
- **How to detect it**: compile error `undefined: db.DeformatKeys` (and the others).
- **Before**: `import "github.com/donnyhardyanto/dxlib/database/protected/db"`, `db.DeformatKeys(kv, driverName)`.
- **After**: `import "github.com/donnyhardyanto/dxlib/database/protected/utils"`, `utils.DeformatKeys(kv,
  driverName)` (alias the import if it clashes with the top-level `utils`). They move again in v1.60.0.
- **Data or deployment steps**: none.

## v1.14.0

- **What changed**: a request whose HTTP method differs from the endpoint's is answered `405 Method Not Allowed`.
- **Who is affected**: clients that called an endpoint with another method than the one it was declared with;
  monitoring that expects the earlier status.
- **How to detect it**: at run time, responses `405` with the message `METHOD_NOT_ALLOWED:<got>!=<want>`.
- **Before**: the request was parsed by the endpoint's declared method whatever method it came with.
- **After**: call each endpoint with the method passed to `NewEndPoint`. CORS pre-flight `OPTIONS` requests are
  answered `200` as before.
- **Data or deployment steps**: none.

## v1.15.0

- **What changed**: the database and table `Must*` functions are renamed `Should*`, same arguments.
- **Who is affected**: callers of `DXDatabase.MustSelectOne`, `DXDatabaseTx.MustSelectOne`, `db.MustNamedQueryRow`,
  `db.MustNamedQueryId`, `db.MustSelectWhereId`, `db.MustSelectOne`, `DXTable.MustGetById`,
  `DXTable.MustGetByNameId`, `DXTable.MustSelectOne`, and the `Tx` forms `dbtx.TxMustNamedQueryIdBig`,
  `dbtx.TxMustNamedQueryRow`, `dbtx.TxMustSelectOne`, `DXTable.TxMustGetById`, `DXTable.TxMustGetByNameId`,
  `DXTable.TxMustSelectOne`.
- **How to detect it**: compile error `... has no field or method MustSelectOne` (or `undefined: db.Must...`,
  `undefined: dbtx.TxMust...`); `grep -rnE '\b(Tx)?Must[A-Z]' --include='*.go' .` lists the call sites.
- **Before**: `t.MustGetById(log, id)`, `dbtx.TxMustSelectOne(...)`, `t.TxMustGetById(tx, id)`,
  `t.TxMustSelectOne(tx, ...)`.
- **After**: `t.ShouldGetById(log, id)`, `dbtx.TxShouldSelectOne(...)`, `t.TxShouldGetById(tx, id)`, and
  `t.TShouldSelectOne(tx, ...)`: in v1.15.0 and v1.16.0 the table method is spelled `TShouldSelectOne` (no `x`);
  v1.17.0 renames it `TxShouldSelectOne`. `redis.DXRedis.MustGet`, `utils.MustGetInt64` and
  `utils.MustConvertToInterfaceStringFromAny` keep their names: rename only what fails to build.
- **Data or deployment steps**: none.

## v1.16.0

- **What changed**: `api.DXAPI.NewEndPoint` takes `privileges []string` at the end; `DXDatabase.ExecuteFile` runs a
  SQL file statement by statement and only for `sqlserver` and `postgres`.
- **Who is affected**: every endpoint declaration; code that runs SQL files on another driver.
- **How to detect it**: compile error `not enough arguments in call to a.NewEndPoint`; at run time, a fatal log
  `Driver <name> is not supported` or `Error executing SQL file <file>`, and the program stops.
- **Before**: `a.NewEndPoint(title, description, uri, method, endPointType, contentType, parameters, onExecute,
  onWSLoop, responsePossibilities, middlewares)`.
- **After**: `a.NewEndPoint(..., middlewares, nil)`, or the list of privilege names the endpoint requires.
- **Data or deployment steps**: run SQL files for other drivers some other way.

## v1.17.0

- **What changed**: `dbtx.TxSelectWhereKeyValuesRows` becomes `TxSelect`, `table.DXTable.TShouldSelectOne` becomes
  `TxShouldSelectOne`, and `utils.JSONToMapStringString` no longer returns an error.
- **Who is affected**: callers of those three.
- **How to detect it**: compile errors `undefined: dbtx.TxSelectWhereKeyValuesRows`, `... has no field or method
  TShouldSelectOne`, `assignment mismatch: 2 variables but utils.JSONToMapStringString returns 1 value`.
- **Before**: `m, err := utils.JSONToMapStringString(kv)`.
- **After**: `m := utils.JSONToMapStringString(kv)`, or `m, err := utils.ShouldStrictJSONToMapStringString(kv)` to
  keep the error.
- **Data or deployment steps**: none.

## v1.19.0

- **What changed**: the `WhereKeyValues` suffix goes from the update and delete helpers, and `UpdateOne` returns
  `sql.Result`.
- **Who is affected**: callers of `db.DeleteWhereKeyValues`, `db.UpdateWhereKeyValues`,
  `dbtx.TxDeleteWhereKeyValues`, `dbtx.TxUpdateWhereKeyValues`; code that reads the result of
  `dbtx.TxUpdateOne` or `DXDatabaseTx.UpdateOne`.
- **How to detect it**: compile errors `undefined: db.UpdateWhereKeyValues` (and the others); `cannot use result
  (variable of type sql.Result) as utils.JSON value`.
- **Before**: `db.UpdateWhereKeyValues(conn, table, set, where)`; `row, err := dtx.UpdateOne(table, set, where)`.
- **After**: `db.Update(conn, table, set, where)`; `result, err := dtx.UpdateOne(table, set, where)`, then read the
  row again with a select if the updated values are needed.
- **Data or deployment steps**: none.

## v1.21.0

- **What changed**: `api.DXAPIEndPointRequestParameterValue.SetRawValue` takes a second argument, `variablePath
  string`.
- **Who is affected**: code that fills parameter values by hand (custom middlewares, tests).
- **How to detect it**: compile error `not enough arguments in call to rpv.SetRawValue`.
- **Before**: `rpv.SetRawValue(v)`.
- **After**: `rpv.SetRawValue(v, variablePath)`, where `variablePath` names the parameter in error messages (dxlib
  itself passes the parameter's `NameId`).
- **Data or deployment steps**: none.

## v1.22.0

- **What changed**: `DXAPIEndPointRequestParameterValue.Validate` returns `error` instead of `bool`; its field
  `ErrValidate` is removed.
- **Who is affected**: code that calls `Validate` or compares with `ErrValidate`.
- **How to detect it**: compile errors `invalid operation: operator ! not defined on rpv.Validate()`,
  `rpv.ErrValidate undefined`.
- **Before**: `if !rpv.Validate() { ... }`.
- **After**: `if err := rpv.Validate(); err != nil { ... }`; the error text says what was wrong.
- **Data or deployment steps**: none.

## v1.23.0

- **What changed**: `database/protected/sqlfile`'s `SqlFile` becomes `SQLFile`, `New` becomes `NewSQLFile`,
  `Exec` becomes `Execute` (returning only `error`), and `Directory` goes.
- **Who is affected**: direct users of the `sqlfile` package.
- **How to detect it**: compile errors `undefined: sqlfile.New`, `undefined: sqlfile.SqlFile`.
- **Before**: `f := sqlfile.New(); f.Directory(dir); res, err := f.Exec(db)`.
- **After**: `f := sqlfile.NewSQLFile(); f.Files(files...); err := f.Execute(db)`. v1.27.0 reverts this: skip
  straight to v1.27.0 if possible.
- **Data or deployment steps**: none.

## v1.24.0

- **What changed**: `SQLPartOrderByFieldNameDirections` returns `(string, error)`.
- **Who is affected**: direct callers.
- **How to detect it**: compile error `assignment mismatch: 1 variable but SQLPartOrderByFieldNameDirections
  returns 2 values`.
- **Before**: `s := db.SQLPartOrderByFieldNameDirections(...)`.
- **After**: `s, err := db.SQLPartOrderByFieldNameDirections(...)`, and handle `err` (`error formatting ORDER BY for
  field <name>`).
- **Data or deployment steps**: none.

## v1.25.0

- **What changed**: the function `dbtx.TxUpdateOne` (`database/protected/dbtx`) and the method
  `database.DXDatabaseTx.UpdateOne` are removed.
- **Who is affected**: callers of those two.
- **How to detect it**: compile errors `undefined: dbtx.TxUpdateOne` and `dtx.UpdateOne undefined (type
  *database.DXDatabaseTx has no field or method UpdateOne)`.
- **Before**: `dbtx.TxUpdateOne(log, autoRollback, tx, table, set, where)` and `dtx.UpdateOne(table, set, where)`.
- **After**: `dbtx.TxUpdate(log, autoRollback, tx, table, set, where)` and `dtx.Update(table, set, where)`, which return
  `sql.Result`; check `RowsAffected()` if exactly one row must change.
- **Data or deployment steps**: none.

## v1.27.0

- **What changed**: `database/protected/sqlfile` goes back to its v1.22.0 API (`SqlFile`, `New`, `Exec`,
  `Directory`).
- **Who is affected**: consumers that moved to the v1.23.0 names, and callers of `sqlfile.ExecuteSQL`,
  `GetQueries`, `GetFiles` or `Clear`, which `sqlfile` drops.
- **How to detect it**: compile errors `undefined: sqlfile.NewSQLFile`, `undefined: sqlfile.SQLFile`,
  `undefined: sqlfile.ExecuteSQL`.
- **Before**: `f := sqlfile.NewSQLFile(); err := f.Execute(db)`; `err := sqlfile.ExecuteSQL(db, sqlContent)`.
- **After**: `f := sqlfile.New(); _, err := f.Exec(db)`. `ExecuteSQL` has no replacement: the `sqlfile/sqlparser`
  package keeps `SQLFile` with `GetQueries`, `GetFiles` and `Clear`, but not `ExecuteSQL`, and is itself removed in
  v1.28.0. Write the SQL to a file and load it with `f.File(path)`, or run the statements yourself.
- **Data or deployment steps**: none.

## v1.27.2

- **What changed**: maintenance tags v1.27.2 to v1.27.12, branched from v1.27.0, build the SQL Server connection
  string as a URL, `sqlserver://user:password@address?database=name&<connection options>`, and no longer add
  `encrypt=disable`. v1.27.5 to v1.27.11 also write the database password to the log.
- **Who is affected**: consumers pinned to the v1.27 line that connect to SQL Server; anyone who ran v1.27.5 to
  v1.27.11 with any database and kept its logs.
- **How to detect it**: connecting to a SQL Server that does not support TLS fails at start, since the driver
  encrypts at least the login unless `encrypt=disable` is set; `grep -n 'password=\|:.*@' <log files>` on logs from those tags shows the connection string.
- **Before**: database configuration with no `connection_options`, relying on the added `encrypt=disable`.
- **After**: put the options in the database's configuration, for example `connection_options: encrypt=disable`;
  use v1.27.12, which no longer logs the connection string. The exported API is identical to v1.27.0.
- **Data or deployment steps**: if logs from v1.27.5 to v1.27.11 were kept or shipped anywhere, change the database
  passwords they contain and remove those logs. To rejoin the main line, go from any v1.27.x tag to v1.28.0 and
  follow the sections from v1.28.0 on: v1.28.0 has the SQL Server string in its `server=...;port=...` form again.

## v1.28.0

- **What changed**: the table request handlers get a `Request` prefix; `sqlfile/sqlparser` goes;
  `api.DXAPIAuditLogEntry` loses `Duration` and `RequestID`.
- **Who is affected**: endpoint declarations that pass `t.Create`, `t.Edit`, `t.List`, `t.Read`, `t.ReadByNameId`,
  `t.ReadByUtag`, `t.HardDelete`, `t.SoftDelete` of a `DXTable` or `DXRawTable`; audit log handlers that read the
  two removed fields; importers of `sqlparser`.
- **How to detect it**: compile errors `t.Create undefined (type *table.DXTable has no field or method Create)`,
  `entry.Duration undefined`.
- **Before**: `a.NewEndPoint(..., t.Create, ...)`.
- **After**: `a.NewEndPoint(..., t.RequestCreate, ...)`, and likewise `RequestEdit`, `RequestList`, `RequestRead`,
  `RequestReadByNameId`, `RequestReadByUtag`, `RequestHardDelete`, `RequestSoftDelete`.
- **Data or deployment steps**: an audit log table that stored duration or request id gets no value for them from
  this release on.

## v1.29.0

- **What changed**: `api.DXAPIUser.Name` is replaced by `FullName`, `LoginId` and `Uid`;
  `api.DXAPIAuditLogEntry.UserID` and `UserName` by `UserId`, `UserUid`, `UserLoginId` and `UserFullName`.
- **Who is affected**: code that fills or reads the current user or the audit log entry.
- **How to detect it**: compile errors `... has no field or method Name`, `unknown field UserID in struct literal`.
- **Before**: `aepr.CurrentUser.Name`, `entry.UserID`, `entry.UserName`.
- **After**: `aepr.CurrentUser.FullName` (or `LoginId`), `entry.UserId`, `entry.UserFullName`; fill `Uid` and
  `UserUid` where the user has one.
- **Data or deployment steps**: fill `aepr.CurrentUser.LoginId`: the `table` request handlers now write it (no
  longer `CurrentUser.Name`) into `created_by_user_nameid` and `last_modified_by_user_nameid`, so a consumer that
  fills only `FullName` writes `''` into those columns. `DXAPIUser`'s own JSON keys change from `id`, `name` to
  `id`, `uid`, `loginid`, `fullname`: anything that stores or decodes the user as JSON reads `fullname` or
  `loginid` instead of `name`. The audit entry's JSON changes too: `user_id` stays, `user_name` is gone, and
  `user_uid`, `user_loginid`, `user_fullname` are new. A store that reads `user_name` reads one of the new keys.

## v1.30.0

- **What changed**: every query through `database/protected/db` and `dbtx` is checked by `database/sqlchecker`
  first, both its SQL text and its argument values; `database/universal_db` is removed.
- **Who is affected**: every consumer that runs SQL through dxlib. The SQL text is refused when it contains `;`,
  `--`, `*/`, a comparison of two numbers such as `1=1`, or one of the words `union`, `drop`, `exec`, `execute`,
  `truncate`, `create`, `alter`, `grant`, `revoke`, `commit`, `rollback`, `sleep`, `benchmark`, `waitfor`, `delay`,
  `declare`, `information_schema`, `load_file` (and a few more, in `suspiciousRegexQueryPatterns`). An argument value
  is refused when it contains `;`, `--`, `*` or `#`, which also catches ordinary user input such as an address with
  `#`. `LIKE` and `ORDER BY` parts get checks of their own. Importers of `universal_db` are affected too.
- **How to detect it**: at run time, errors starting `SQL_INJECTION_DETECTED:QUERY_VALIDATION_FAILED:`,
  `SQL_INJECTION_DETECTED:VALUE_VALIDATION_FAILED:`, `...:LIKE_PATTERN_VALIDATION_FAILED:` or
  `...:ORDER_BY_VALIDATION_FAILED:` on queries that worked before; compile error for `universal_db`.
- **Before**: every query ran as written.
- **After**: keep each query to one statement with no comments, and do not put the listed words in table, column or
  view names used in hand-written SQL (a column called `created_at` is fine: the words are matched whole). Where data
  legitimately holds the refused characters, or a query cannot be rewritten, `sqlchecker.AllowRisk = true` at
  start-up turns the check off for the whole process.
- **Data or deployment steps**: run the consumer's own test suite or a staging run against real queries before
  deploying, since the refusals only show at run time.

## v1.32.0

- **What changed**: `messaging/fcm.Message` is removed (commented out); `state_diagram` is added.
- **Who is affected**: code that uses `fcm.Message`. No function of the package takes it, so it was only a data type.
- **How to detect it**: compile error `undefined: fcm.Message`.
- **Before**: `fcm.Message{ApplicationID: app, UserID: u, Title: t, Body: b}`.
- **After**: declare the same struct in the consumer (`ID int64`, `ApplicationID int`, `UserID int`, `Title`,
  `Body`, `Status string`, `Data map[string]string`, `RetryCount int`, `NextRetryTime time.Time`).
- **Data or deployment steps**: none. Note: `*state_diagram.StateDiagram` does not satisfy
  `StateDiagramInterface` in this and the following releases (BUG-096); hold the concrete type, not the interface.

## v1.35.0

- **What changed**: `DXTable.TxSelect`, `dbtx.TxSelect` and `DXDatabaseTx.Select` take a `limit any` argument.
- **Who is affected**: callers of those three.
- **How to detect it**: compile error `not enough arguments in call to t.TxSelect` (or `dtx.Select`,
  `dbtx.TxSelect`).
- **Before**: `t.TxSelect(tx, where, orderBy)`; `dtx.Select(tableName, fieldNames, where, joinSQLPart, orderBy,
  forUpdatePart)`.
- **After**: `t.TxSelect(tx, where, orderBy, nil)`; `dtx.Select(tableName, fieldNames, where, joinSQLPart, orderBy,
  nil, forUpdatePart)`: in `dbtx.TxSelect` and `DXDatabaseTx.Select` the limit goes before `forUpdatePart`. `nil`
  means no limit.
- **Data or deployment steps**: none.

## v1.39.0

- **What changed**: a `FieldTypeMapping` argument is added to the select and query functions, several functions are
  removed, and `DXTable.Select` takes `[]string`.
- **Who is affected**: callers of `db.Select`, the `db`/`dbtx` `NamedQuery*` and `QueryRows`, `DXDatabase.Select`,
  `SelectOne`, `ShouldSelectOne` and their `Tx` forms, `DXTable.SelectOne`, `ShouldSelectOne`, `Select`; users of
  `DXDatabase.PropertyValue`, `DXDatabase.ShouldSelectCount`, `db.SelectOne`, `DXTable.SelectCount`, the old
  `QueryPaging`; callers of `db.ExcludeSQLExpression`.
- **How to detect it**: compile errors `not enough arguments in call to`, `cannot use fieldNames (variable of type
  *[]string) as []string value`, `undefined: db.SelectOne`, `assignment mismatch: 1 variable but
  db.ExcludeSQLExpression returns 2 values`.
- **Before**:
  `d.Select(tableName, showFieldNames, where, orderBy, limit)` and `db.QueryRows(conn, query, arg)`.
- **After**:
  `d.Select(tableName, nil, showFieldNames, where, nil, orderBy, limit)` (field type mapping, then the join part)
  and `db.QueryRows(conn, nil, query, []any{arg})`. Pass `nil` as the `FieldTypeMapping` unless columns need type
  conversion; the order-by is a `db.FieldsOrderBy`. `t.SelectOne(log, where, joinSQLPart, orderBy)` gains the join
  part. `DXTable.Select` changes from `t.Select(log, &fieldNames, where, orderBy, limit)` (order-by a
  `map[string]string`) to `t.Select(log, fieldNames, where, nil, orderBy, limit)`: the slice itself, then a
  `joinSQLPart` (`nil` for none) before an order-by that is now a `db.FieldsOrderBy`. Replace `SelectCount` and
  `DXDatabase.ShouldSelectCount` with `db.SelectCount` or `db.ShouldSelectCount` on `d.Connection` (renamed
  `Count` and `ShouldCount` in v1.48.0). `DXDatabase.PropertyValue(key)` read the `value` column of the row with
  that `key` in the `properties` table; it has no replacement in `DXDatabase`, so select that row yourself.
- **Data or deployment steps**: none.

## v1.44.0

- **What changed**: `DXTable.SelectOne` and the `DXPropertyTable` select-one methods take `fieldNames []string`;
  `DXPropertyTable.GetAsInteger`, `SetAsInteger`, `TxSetAsInteger` become `GetAsInt`, `SetAsInt`, `TxSetAsInt`.
- **Who is affected**: callers of those methods.
- **How to detect it**: compile errors `not enough arguments in call to t.SelectOne`, `... has no field or method
  GetAsInteger`.
- **Before**: `t.SelectOne(log, where, joinSQLPart, orderBy)`, `pt.GetAsInteger(log, id)`.
- **After**: `t.SelectOne(log, nil, where, joinSQLPart, orderBy)` (`nil` for every field), `pt.GetAsInt(log, id)`.
- **Data or deployment steps**: none.

## v1.47.0-dev

- **What changed**: `object_storage.DXObjectStorage.UploadStream` takes `disableMultipart bool, objectSize int64`.
- **Who is affected**: callers of `UploadStream`.
- **How to detect it**: compile error `not enough arguments in call to r.UploadStream`.
- **Before**: `r.UploadStream(reader, objectName, originalFilename, contentType)`.
- **After**: `r.UploadStream(reader, objectName, originalFilename, contentType, false, -1)` (multipart allowed; both
  values go to minio's `PutObject`, where `-1` means size unknown), or the real size when it is known.
- **Data or deployment steps**: none.

## v1.48.0

- **What changed**: in `database/protected/db`, `SelectCount`, `CountSelectOne`, `ShouldSelectCount` become
  `Count`, `CountOne`, `ShouldCount`.
- **Who is affected**: direct callers.
- **How to detect it**: compile error `undefined: db.SelectCount`.
- **Before**: `db.SelectCount(conn, tableName, summaryCalcFieldsPart, where, ...)`.
- **After**: `db.Count(conn, tableName, summaryCalcFieldsPart, where, ...)`, same arguments.
- **Data or deployment steps**: none.

## v1.49.0

- **What changed**: `table.DXRawTable.SelectOne` takes `joinSQLPart any`.
- **Who is affected**: callers of `DXRawTable.SelectOne`.
- **How to detect it**: compile error `not enough arguments in call to t.SelectOne`.
- **Before**: `t.SelectOne(log, where, orderBy)`.
- **After**: `t.SelectOne(log, where, nil, orderBy)` (`nil` for no join).
- **Data or deployment steps**: none.

## v1.50.0

- **What changed**: `go.mod` requires Go 1.24.0 (was 1.23.4).
- **Who is affected**: consumers built with Go 1.23 or older with `GOTOOLCHAIN=local`.
- **How to detect it**: `go: github.com/donnyhardyanto/dxlib@v1.50.0 requires go >= 1.24.0`.
- **Before**: `go 1.23.4` in the consumer's `go.mod`.
- **After**: `go 1.24.0` or later in the consumer's `go.mod`, and a Go 1.24 toolchain on build machines and in build
  images.
- **Data or deployment steps**: update the Go version of CI and container build images.

## v1.57.0

- **What changed**: `NewTable`, `NewRawTable`, `NewPropertyTable` take a seventh string (the row uid field name);
  `_type.TypeCompatibiliyMappingStruct` is spelled `TypeCompatibilityMappingStruct`; `db.ShouldCountQuery` takes
  `[]any`; `vault.DXVaultInterface` gains `ResolveAsInt` and `ResolveAsInt64`.
- **Who is affected**: every table declaration; users of the misspelled type; callers of `ShouldCountQuery`;
  consumer types that implement `DXVaultInterface`.
- **How to detect it**: compile errors `not enough arguments in call to tm.NewTable`, `undefined:
  _type.TypeCompatibiliyMappingStruct` (the package in directory `type` is named `_type`), `... does not implement
  vault.DXVaultInterface (missing method ResolveAsInt)`. At run time, `DXHashicorpVault.ResolveAsInt` panics with a
  `strconv.ParseInt` error when the vault value is not a number.
- **Before**: `tm.NewTable(dbNameId, tableNameId, resultObjectName, listViewNameId, fieldNameForRowNameId,
  fieldNameForRowId)`.
- **After**: `tm.NewTable(dbNameId, tableNameId, resultObjectName, listViewNameId, fieldNameForRowNameId,
  fieldNameForRowId, "uid")`, the column that holds the row's uid (the `...ByUid` handlers read and write it).
- **Data or deployment steps**: values read with `ResolveAsInt` must be numeric in the vault before deploying.

## v1.58.0

- **What changed**: `NewEndPoint` takes `requestMaxContentLength int64, rateLimitGroupNameId string`;
  `WriteResponseAndNewErrorf` takes a `responseMessage`; `rate_limiter` becomes `endpoint_rate_limiter`;
  `db.RowsInfo.ColumnTypes` goes; `DXRawTable.SelectOne` takes `fieldNames`; `DXVaultInterface` gains five methods.
- **Who is affected**: every endpoint declaration; code that writes error responses; API clients of every
  dxlib-served endpoint that read the error message, since dxlib's own error responses (wrong method, parameter
  validation, table handlers, a body over the size limit) almost all pass `""` and so now carry only the
  upper-case HTTP status text; users of `rate_limiter` or
  `RowsInfo.ColumnTypes`; callers of `DXRawTable.SelectOne`; consumer types that implement `DXVaultInterface`.
- **How to detect it**: compile errors `not enough arguments in call to a.NewEndPoint`, `not enough arguments in
  call to aepr.WriteResponseAndNewErrorf`, `undefined: rate_limiter`, `rowsInfo.ColumnTypes undefined`, `missing
  method ResolveAsBool`.
- **Before**: `a.NewEndPoint(..., middlewares, privileges)`;
  `aepr.WriteResponseAndNewErrorf(http.StatusBadRequest, "BAD_INPUT:%s", x)`.
- **After**: `a.NewEndPoint(..., middlewares, privileges, 0, "")`: `0` sets no size limit (a positive value answers
  a larger request `413` with the text `REQUEST ENTITY TOO LARGE`; `REQUEST_MAX_CONTENT_LENGTH_EXCEEDED` goes only to
  the log), and the group name is stored on the endpoint
  only; `aepr.WriteResponseAndNewErrorf(http.StatusBadRequest, "", "BAD_INPUT:%s",
  x)`: the new string is the message written in the response, and `""` writes the HTTP status text in upper case
  (`BAD REQUEST`). The formatted message goes only to the log and the returned error, no longer to the caller. An
  API client that matched dxlib's error codes in the response body (`METHOD_NOT_ALLOWED:...`,
  parameter validation codes) matches the HTTP status instead. `t.SelectOne(log, nil, where, joinSQLPart, orderBy)`
  on a `DXRawTable`. Vault implementations add `ResolveAsBool`, `GetStringOrDefault`, `GetIntOrDefault`,
  `GetInt64OrDefault`, `GetBoolOrDefault`.
- **Data or deployment steps**: none. A consumer that used `rate_limiter` registers its limits with
  `endpoint_rate_limiter.EndpointRateLimiter.RegisterGroup` and checks them with `IsAllowed`.

## v1.60.0

- **What changed**: `FieldTypeMapping`, `DeformatIdentifier`, `DeformatKeys` move to `database/protected/db`;
  `db.Select`, `DXDatabase.Select`, `DXRawTable.Select` and `DXPropertyTable.Select` take `forUpdatePart any` after
  `limit`; `NewTable`, `NewRawTable`, `NewPropertyTable` take an eighth string (`responseEnvelopeObjectName`).
- **Who is affected**: importers of `database/protected/utils` for those names; callers of `db.Select`,
  `DXDatabase.Select`, `DXRawTable.Select` and `DXPropertyTable.Select`; every table declaration. `DXTable.Select`
  does not change, and `DXDatabaseTx.Select` and `dbtx.TxSelect` have had `forUpdatePart` since v1.35.0: adding an
  argument to those fails with `too many arguments`.
- **How to detect it**: compile errors `undefined: utils.FieldTypeMapping`, `not enough arguments in call to
  d.Select`, `not enough arguments in call to tm.NewTable`.
- **Before**: `d.Select(tableName, fieldTypeMapping, fields, where, join, orderBy, limit)`; `tm.NewTable(...,
  fieldNameForRowUid)`.
- **After**: `d.Select(tableName, fieldTypeMapping, fields, where, join, orderBy, limit, nil)` (`nil`: no `FOR
  UPDATE`); `tm.NewTable(..., fieldNameForRowUid, "")`: the new string names the object that wraps the table's
  JSON responses, and `""` leaves them unwrapped as before.
- **Data or deployment steps**: none. The new `database2` and `table2` packages are additions; nothing must move to
  them.

## v1.61.0

- **What changed**: `DXTable.RequestCreate`, `DXRawTable.RequestCreate`, `DXRawTable.RequestEdit` and
  `DXRawTable.RequestEditByUid` return `nil` when the create or edit fails.
- **Who is affected**: consumers that rely on these handlers' error, for example to roll back, log, or answer the
  request themselves.
- **How to detect it**: at run time, a failed create or edit is no longer reported by the handler's return value. A
  failed `DXTable` create writes nothing, so the framework answers `200` with an empty body; a failed `DXRawTable`
  create has already answered `409` itself.
- **Before**: `if err := t.RequestCreate(aepr); err != nil { ... }` caught a failed insert.
- **After**: the same check never fires on these releases; call `t.DoCreate(aepr, values)` or `t.DoEdit(aepr, id,
  values)` directly where the error is needed. From v1.68.0 `RequestCreate` returns its errors again, except a
  failed insert, which it answers `409` and returns `nil` (see v1.68.0); from v1.72.0 `RequestEdit` and
  `RequestEditByUid` return theirs (see v1.72.0).
- **Data or deployment steps**: none. New request parameter types `int64p`, `float64p`, `float32p` (above 0) and
  `float64zp`, `float32zp` (0 or above) are available.

## v1.65.0

- **What changed**: `log.DXLog.Error`, `Errorf` and `LogText` take the error; the `log.OnError` hook gains a first
  parameter, `errPrev error`; package `table2` is reshaped.
- **Who is affected**: callers of `Error`, `Errorf`, `LogText`; consumers that set `log.OnError`; users of `table2`
  (`DXProperyTable2` is spelled `DXPropertyTable2` there).
- **How to detect it**: compile errors `not enough arguments in call to log.Log.Error`, `cannot use "..." (untyped
  string constant) as error value in argument to log.Log.Errorf`, `cannot use func(...) as func(errPrev error, ...)
  value in assignment`.
- **Before**: `log.Log.Error("text")`; `log.Log.Errorf("failed %s", x)`; `l.LogText(severity, location, text)`;
  `log.OnError = func(severity log.DXLogLevel, location, text, stack string) error { ... }`.
- **After**: `log.Log.Error("text", err)`; `log.Log.Errorf(err, "failed %s", x)` (`nil` when there is no error);
  `l.LogText(err, severity, location, text)`; `log.OnError = func(errPrev error, severity log.DXLogLevel, location,
  text, stack string) error { ... }`.
- **Data or deployment steps**: none.

## v1.66.0

- **What changed**: from v1.66.0 to v1.72.0 several packages do not compile (syntax errors):
  `database/protected/utils`, `database2` and its `db`, `db/raw`, `db/utils` (and `sqlchecker` in v1.66.0 and
  v1.67.0), `sso`, `table2`; in v1.72.0 still `database/protected/utils` and `sso`. v1.73.0 compiles again.
- **Who is affected**: consumers that import any of these, directly or through another dxlib package.
- **How to detect it**: `go build` fails inside the dxlib module with `syntax error` in a file of those packages.
- **Before**: a consumer on v1.65.0 that imports them.
- **After**: do not stop on v1.66.0 to v1.72.0: go from v1.65.0 straight to v1.73.0 and apply the v1.68.0, v1.72.0
  and v1.73.0 sections together. Consumers that import none of them can take each tag.
- **Data or deployment steps**: none.

## v1.68.0

- **What changed**: `db.IsConnectionError` (package `database/protected/db`) is removed; a failed insert in
  `table.DXTable.DoCreate`, `table.DXRawTable.RequestDoCreate` and `table.DXPropertyTable.DoInsert` is answered
  `409` with the database error text, and the call returns no error (`DoInsert` returns `(0, nil)`);
  `RequestCreate`'s other errors are returned again.
- **Who is affected**: callers of `db.IsConnectionError`; clients of `DXTable` create endpoints, which got `200` with
  an empty body on a failed insert from v1.61.0 to v1.67.0 (the handler dropped the error and wrote nothing) and
  now get `409`; handlers that call `DXRawTable.RequestDoCreate` and check its error (it answered `409` before too,
  without the database error text, and returned the error; now it returns `nil`); callers of
  `DXPropertyTable.DoInsert` that check `err`, which now carry on with id `0` after a failed insert.
- **How to detect it**: compile error `undefined: db.IsConnectionError`; at run time a duplicate or refused insert
  answers `409` with the database error text in `reason` and `reason_message`; `grep -rn 'RequestDoCreate(\|\.DoInsert('`
  in the consumer finds the calls whose error check no longer fires.
- **Before**: `if db.IsConnectionError(err) { ... }`; `id, err := pt.DoInsert(aepr, values); if err != nil {
  return err }` caught a failed insert.
- **After**: `if e := db.CheckDatabaseError(err); e != nil && e.Error() == "ERROR_DB_NOT_CONNECTED" { ... }`;
  `db.IsDuplicateKeyError(err)` tells a unique-key violation. After `pt.DoInsert` or `t.RequestDoCreate`, treat
  `err == nil && id == 0` as a failed insert whose `409` is already written (`aepr.ResponseHeaderSent` is true), and
  stop without writing another response. Clients of `DXTable` create endpoints treat `409` as that failure.
- **Data or deployment steps**: none.

## v1.72.0

- **What changed**: `table.DXRawTable.RequestEdit` and `RequestEditByUid` return the edit error again (dropped from
  v1.61.0 to v1.71.0).
- **Who is affected**: consumers that worked around the v1.61.0 change and now get the error twice, or that treat
  any returned error as fatal.
- **How to detect it**: at run time, a failed edit is returned by the handler again (and answered by the framework
  as an error).
- **Before**: `t.RequestEdit` returned `nil` on a failed edit; a consumer called `t.DoEdit` itself to see the error.
- **After**: `if err := t.RequestEdit(aepr); err != nil { ... }` catches it; the direct `DoEdit` call can go.
- **Data or deployment steps**: none.

## v1.73.0

- **What changed**: renames: `database_type.MySQL` to `MariaDB` (`String()` is `"mariadb"`), two request getters,
  one property-table getter and nine `utils` helpers.
- **Who is affected**: callers of the old names; code that compares `DatabaseType.String()` with `"mysql"`.
- **How to detect it**: compile errors `undefined: database_type.MySQL`, `aepr.GetParameterValueAsArrayOfInt64
  undefined`, `undefined: utils.ArrayStringToJSON` and the like; at run time a `String() == "mysql"` check is false.
- **Before** and **After** (old name, then new name):
  `database_type.MySQL` → `database_type.MariaDB`;
  `GetParameterValueAsArrayOfInt64` → `GetParameterValueAsInt64s`;
  `GetParameterValueAsArrayOfString` → `GetParameterValueAsStrings`;
  `DXPropertyTable.GetAsStringDefault` → `GetAsStringOrDefault`;
  `utils.ArrayFloat64ToJSON` → `Float64sToJSON`; `ArrayInt64ToArrayString` → `Int64sToStrings`;
  `ArrayInt64ToJSON` → `Int64sToJSON`; `ArrayIntToJSON` → `IntsToJSON`; `ArrayOfStringIsContains` →
  `StringsIsContain`; `ArrayStringToJSON` → `StringsToJSON`; `GetMapValueFromArrayOfJSON` → `GetMapValueFromJSONs`;
  `IfStringInSlice` → `StringIsInSlice`; `StringArrayHasCommonItem` → `StringsHasCommonItem`.
- **Data or deployment steps**: none. Configuration accepts both `mysql` and `mariadb` as the database type; the
  driver name stays `mysql`.

## v1.74.0

- **What changed**: `go.mod` declares `go 1.25.1` (was `go 1.24.5`).
- **Who is affected**: consumers built with a Go toolchain older than 1.25.1.
- **How to detect it**: `go: module github.com/donnyhardyanto/dxlib@v1.74.0 requires go >= 1.25.1`, or Go
  downloading a newer toolchain when `GOTOOLCHAIN` allows it.
- **Before**: `go 1.24.x` in the consumer's `go.mod` and build images.
- **After**: `go 1.25.1` or later in the consumer's `go.mod` (`go mod tidy` raises it) and its build images.
- **Data or deployment steps**: update the Go version of CI and container builds.

## v1.75.0

- **What changed**: `WriteResponseAsErrorMessage` takes a third string, `reasonMsg`; `WriteResponseAndNewErrorf`
  sends its message to the client in `reason_message`; `table.DXTable2`, `DXRawTable2`, `DXProperyTable2` leave
  package `table`; the app also connects the `database2` databases at start.
- **Who is affected**: callers of `WriteResponseAsErrorMessage`; endpoints whose `WriteResponseAndNewErrorf` text
  must not reach the client; users of the `*2` table types from package `table`; deployments sized for one set of
  database connections.
- **How to detect it**: compile errors `not enough arguments in call to aepr.WriteResponseAsErrorMessage`,
  `undefined: table.DXTable2`; at run time the formatted error text appears in responses, and the database sees
  about twice the connections per process.
- **Before**: `aepr.WriteResponseAsErrorMessage(http.StatusBadRequest, "INVALID")`; `var t *table.DXTable2`.
- **After**: `aepr.WriteResponseAsErrorMessage(http.StatusBadRequest, "INVALID", "")`; `var t *table2.DXTable2`,
  created with `table.Manager.NewTable2` (likewise `NewRawTable2`, `NewPropertyTable2`). Keep internal detail out
  of `WriteResponseAndNewErrorf` messages.
- **Data or deployment steps**: check the database's connection limit against the second connection set.

## v1.77.5

- **What changed**: `log.DXLog.LogText2` is removed; `table.DXTable.DoCreate` (and so `RequestCreate`) writes no
  response on success, up to v1.82.0.
- **Who is affected**: callers of `LogText2`; clients of `DXTable` create endpoints that read the new id from the
  response.
- **How to detect it**: compile error `l.LogText2 undefined`; at run time a successful create answers `200` with an
  empty body.
- **Before**: `l.LogText2(...)`; the client read `{"id": ...}` from the create response.
- **After**: `l.LogText(err, severity, location, text, ...)`. To give the client the id on v1.77.5 to v1.82.0, write
  a custom create endpoint that calls `t.DoCreate` and then `aepr.WriteResponseAsJSON(http.StatusOK, nil,
  utils.JSON{"id": id})`, or go on to v1.90.0.
- **Data or deployment steps**: none.

## v1.78.0

- **What changed**: package `remote_process/manager` is removed.
- **Who is affected**: importers of that package.
- **How to detect it**: `no required module provides package github.com/donnyhardyanto/dxlib/remote_process/manager`.
- **Before**: `import "github.com/donnyhardyanto/dxlib/remote_process/manager"`.
- **After**: no replacement in dxlib; keep a copy of the v1.77.7 package in the consumer if it is still needed.
- **Data or deployment steps**: none.

## v1.79.0

- **What changed**: parameters sent in the `X-Var` header are validated like body and query parameters;
  `object_storage.DXObjectStorage.UploadStream` creates a missing bucket.
- **Who is affected**: clients that send endpoint parameters in `X-Var`; deployments whose storage account may not
  create buckets.
- **How to detect it**: at run time `422` `MANDATORY_PARAMETER_NOT_EXIST:<name>` or a `422` invalid value for a
  request that used to pass; an upload error `FAILED_TO_CREATE_BUCKET`.
- **Before**: a client sent incomplete or loosely typed values in `X-Var` and the endpoint took them.
- **After**: send every mandatory parameter with the declared type; create the bucket beforehand or give the
  storage account the right to create it.
- **Data or deployment steps**: create the object-storage buckets, or grant bucket creation.

## v1.80.0

- **What changed**: `WriteResponseAsErrorMessage(statusCode, errorMsg, reasonMsg)` is renamed
  `WriteResponseAsErrorMessageNotLoggedAsError` and returns an `error` (always `nil`).
- **Who is affected**: its callers.
- **How to detect it**: compile error `aepr.WriteResponseAsErrorMessage undefined`.
- **Before**: `aepr.WriteResponseAsErrorMessage(code, "ERR", "reason")`.
- **After**: `_ = aepr.WriteResponseAsErrorMessageNotLoggedAsError(code, "ERR", "reason")`.
- **Data or deployment steps**: none. Logs written before v1.80.1 hold the `Authorization`, `Cookie` and API-key
  headers of dumped requests; v1.80.1 leaves them out. Rotate credentials found in kept logs.

## v1.82.0

- **What changed**: `api.OnE2EEPrekeyPack` and `OnE2EEPrekeyUnPack` take the request first instead of the endpoint
  type, and `OnE2EEPrekeyUnPack` also returns `preKeyData utils.JSON`; the `utils/http` content-type constants get a
  `Request` prefix.
- **Who is affected**: consumers that set the two E2EE hooks (added in v1.81.0); users of the content-type constants.
- **How to detect it**: compile errors `cannot use func(method api.DXAPIEndPointType, ...) as func(aepr
  *api.DXAPIEndPointRequest, ...) value in assignment`, `undefined: http.ContentTypeApplicationJSON`.
- **Before**: `api.OnE2EEPrekeyUnPack = func(method api.DXAPIEndPointType, prekeyIndex, dataAsHexString string)
  (lvs []*lv.LV, sharedKey2 []byte, edB0PrivateKey []byte, err error) { ... }`; `http.ContentTypeApplicationJSON`.
- **After**: `api.OnE2EEPrekeyUnPack = func(aepr *api.DXAPIEndPointRequest, prekeyIndex, dataAsHexString string)
  (lvs []*lv.LV, sharedKey2 []byte, edB0PrivateKey []byte, preKeyData utils.JSON, err error) { ... }` (return
  `nil` for `preKeyData` when there is none), the same first parameter for `OnE2EEPrekeyPack`;
  `http.RequestContentTypeApplicationJSON` (likewise `None`, `ApplicationOctetStream`,
  `ApplicationXWwwFormUrlEncoded`, `MultiPartFormData`, `TextPlain`).
- **Data or deployment steps**: none.

## v1.90.0

- **What changed**: the data layer is replaced: `database*`, `table*` and `type` packages give way to `databases`,
  `tables`, `types` and `base`, with new signatures; `DXTable` create answers `200` with the new UID; error logs
  include the decrypted request dump; `go 1.25.7`.
- **Who is affected**: every consumer that uses dxlib's database or table packages; clients of `DXTable` create
  endpoints; consumers built with Go older than 1.25.7.
- **How to detect it**: `no required module provides package github.com/donnyhardyanto/dxlib/database` (and
  `table`, `table2`, `database2`, `type`); after the imports move, `not enough arguments` and `assignment mismatch`
  errors at each `Insert`, `Update`, `Delete`, `Select`, `Count` call.
- **Before** and **After** (import paths and names):
  `database.DXDatabase`, `database.Manager` → `databases.DXDatabase`, `databases.Manager`;
  `database_type.PostgreSQL`, `SQLServer`, `Oracle`, `MariaDB` → `base.DXDatabaseTypePostgreSQL`,
  `DXDatabaseTypeSQLServer`, `DXDatabaseTypeOracle`, `DXDatabaseTypeMariaDB`;
  `db.FieldTypeMapping`, `FieldsOrderBy`, `RowsInfo` → `databases/db.DXDatabaseTableFieldTypeMapping`,
  `DXDatabaseTableFieldsOrderBy`, `DXDatabaseTableRowsInfo`;
  `table.DXTable`, `DXRawTable`, `DXPropertyTable`, `Manager` → `tables.DXTable`, `DXRawTable`, `DXPropertyTable`,
  `Manager`; `table.Manager.NewTable(...)` → `tables.NewDXTableSimple(...)` (also `NewDXRawTableSimple`,
  `NewDXPropertyTableSimple`): eight strings, then the encryption keys, unique-field groups, and the search,
  order-by and filterable field lists; or `tables.NewDXTable(model)` from a `databases/models.ModelDBTable`;
  `id, err := d.Insert(table, "id", values)` → `_, row, err := d.Insert(table, values, []string{"id"})`, the id in
  `row["id"]`; `d.Update(table, set, where)` and `d.Delete(table, where)` take `returningFieldNames` last and also
  return the returned rows; `d.Select(table, ftm, fields, where, join, orderBy, limit, forUpdate)` →
  `d.Select(table, ftm, fields, where, join, groupBy, having, orderBy, limit, offset, forUpdate)` (`nil` for the new
  ones); `d.Count(table, where, join)` returns `(int64, error)`;
  `aepr.WriteResponseAsErrorMessageNotLoggedAsError(...)` → `aepr.WriteResponseAsErrorMessageNotLogged(...)` (no
  result); `NewEndPoint`'s tenth argument (`responsePossibilities`, after `onWSLoop`),
  `map[string]*api.DXAPIEndPointResponsePossibility{...}` → `&api.DXAPIEndPointResponsePossibilities{...}` with
  values, not pointers; `utils.RandomData` →
  `utils/crypto/rand`; `vault.DXHashicorpVault.ResolveAs*` and `VaultMapString` also return an `error`.
  Read the exact parameter lists in the v1.90.0 source of `databases` and `tables` before converting each call.
- **Data or deployment steps**: clients of `DXTable` create endpoints read the new row's UID from the response
  under the table's UID field name (or the endpoint uses `RequestCreateReturnId` to answer the id); a failed insert
  comes back as an error instead of `409`. Error logs carry decrypted request bodies until v1.98.0: restrict who can
  read the logs, or move to v1.98.0. Raise the Go version of builds to 1.25.7.

## v1.91.0

- **What changed**: `vault.DXVaultInterface` and the `ResolveAs*` methods are removed (vault fields and parameters
  take `*vault.DXHashicorpVault`); `databases/models` joins and view columns take `*ModelDBEntity`; the
  `Build*SessionConfig*` helpers also return an `error`.
- **Who is affected**: consumers that hold or pass a vault as `vault.DXVaultInterface` or implement it, callers of
  `ResolveAs*`, users of `databases/models` joins, views and session-config helpers.
- **How to detect it**: compile errors `undefined: vault.DXVaultInterface`, `v.ResolveAsString undefined`,
  `cannot use t (variable of type *models.ModelDBTable) as *models.ModelDBEntity value`, `assignment mismatch: 1
  variable but models.BuildSetSessionConfigSQL returns 2 values`.
- **Before**: `var v vault.DXVaultInterface = ...`; `s, err := v.ResolveAsString(key)`;
  `sql := models.BuildSetSessionConfigSQL(...)`.
- **After**: `var v *vault.DXHashicorpVault = ...`; read the value with `v.GetStringOrDefault(key, "")` (from
  v1.92.0 with a `ctx` first); `sql, err := models.BuildSetSessionConfigSQL(...)`; pass the table's entity
  (`&t.ModelDBEntity` or the entity the model exposes) where a join or view column wants a `*ModelDBEntity`.
- **Data or deployment steps**: none.

## v1.92.0

- **What changed**: data-access methods take a `context.Context` first: `databases.DXDatabase` and `DXDatabaseTx`,
  `databases/db` and its `query` packages, the non-`Tx`, non-`Request`/`Do` methods of the `tables` types,
  `redis.DXRedis`, `object_storage` streams, `vault.DXHashicorpVault` getters, `auth/simple`, `utils/http/client`,
  and `api.DXAuditLogHandler`.
- **Who is affected**: every caller of those methods, and consumers that set `DXAuditLogHandler`.
- **How to detect it**: compile errors `not enough arguments in call to d.Select ... want (context.Context, ...)`
  and `cannot use "..." (untyped string constant) as context.Context value`.
- **Before**: `n, err := d.Count(table, where, nil)`; `v, err := r.Get(key)`.
- **After**: `n, err := d.Count(ctx, table, where, nil)`; `v, err := r.Get(ctx, key)`: inside a handler pass the
  request's context (`aepr.Request.Context()`), elsewhere the caller's context or `context.Background()`.
- **Data or deployment steps**: none.

## v1.92.2

- **What changed**: `utils/security.HashPassword` and `HashPasswordToHexString` are removed; `go 1.26.1`.
- **Who is affected**: their callers; consumers built with Go older than 1.26.1.
- **How to detect it**: compile errors `undefined: security.HashPassword`; `requires go >= 1.26.1`.
- **Before**: `h := security.HashPassword(p)`; `s := security.HashPasswordToHexString(p)`.
- **After**: `h := security.HashSHA512([]byte(p))`; `s := hex.EncodeToString(security.HashSHA512([]byte(p)))`: the
  same bytes, so stored hashes still match. For new passwords, `HashArgon2id` and `HashArgon2idVerify` are
  available.
- **Data or deployment steps**: raise the Go version of builds to 1.26.1. Stored SHA-512 hashes need no change.

## v1.93.1

- **What changed**: `api.DXAPIEndPointRequest.WriteResponseAndLogAsErrorf` and the six `tables.DXTable.Tx*NotDeletedAuto`
  methods are removed.
- **Who is affected**: their callers.
- **How to detect it**: compile errors `aepr.WriteResponseAndLogAsErrorf undefined`, `t.TxGetByIdNotDeletedAuto
  undefined`.
- **Before**: `aepr.WriteResponseAndLogAsErrorf(code, reason, "text %s", x)`; `t.TxGetByIdNotDeletedAuto(dtx, id)`.
- **After**: `err := fmt.Errorf("text %s", x); aepr.WriteResponseAndLogAsError(code, reason, err)` (it returns
  nothing; return `err` yourself where the removed method's result was used); the removed `Auto` forms were
  shorthands, so call what they called: `t.TxSelectOneAuto(dtx, fieldNames, utils.JSON{t.FieldNameForRowId: id},
  nil, nil, nil)` for `TxGetByIdNotDeletedAuto`, `TxShouldSelectOneAuto` for the `TxShould*` forms, and
  `t.FieldNameForRowUid` or `t.FieldNameForRowNameId` as the key for the `ByUid` and `ByNameId` forms. These keep
  the decryption of encrypted columns; `TxGetByIdNotDeleted` and the like do not decrypt.
- **Data or deployment steps**: none.

## v1.94.0

- **What changed**: `Upsert` and `TxUpsert` on `tables.DXRawTable` and `tables.DXTable` return a fourth value,
  `isInsert bool`; `utils/crypto/x25519.GenerateKeyPair` returns `[]byte` slices; `go 1.26.4`.
- **Who is affected**: callers of those; consumers built with Go older than 1.26.4.
- **How to detect it**: compile errors `assignment mismatch: 3 variables but t.Upsert returns 4 values`, `cannot use
  pub (variable of type []byte) as [32]byte value`; `requires go >= 1.26.4`.
- **Before**: `res, id, err := t.Upsert(ctx, l, data, where)`; `pub, priv, err := x25519.GenerateKeyPair()` used as
  `[32]byte`.
- **After**: `res, id, isInsert, err := t.Upsert(ctx, l, data, where)` (`_` when the path does not matter);
  treat the keys as `[]byte` (`copy(arr[:], pub)` where a `[32]byte` is needed).
- **Data or deployment steps**: raise the Go version of builds to 1.26.4.

## v1.96.0

- **What changed**: `redis.DXRedis.Connection` changes type from `*redis.Ring` to `redis.UniversalClient`.
- **Who is affected**: code that reads `Connection` as a `*redis.Ring` or calls `Ring`-only methods on it.
- **How to detect it**: compile errors `cannot use r.Connection (variable of interface type redis.UniversalClient)
  as *redis.Ring value`.
- **Before**: `var ring *redis.Ring = r.Connection`.
- **After**: `var c redis.UniversalClient = r.Connection`; for `Ring`-only calls, `if ring, ok :=
  r.Connection.(*redis.Ring); ok { ... }` (false when Sentinel is configured).
- **Data or deployment steps**: none; the configuration is unchanged unless Sentinel is wanted.

## v1.98.0

- **What changed**: error logs no longer include the decrypted request dump unless it is turned on.
- **Who is affected**: operators who read decrypted request bodies in error logs (added in v1.90.0).
- **How to detect it**: the log shows `(decrypted body logging disabled; set DXLIB_LOG_DECRYPTED_BODY=true to
  enable)` where the dump was.
- **Before**: the dump was always written.
- **After**: for a debugging session only, start the process with `DXLIB_LOG_DECRYPTED_BODY=true` or call
  `api.SetLogDecryptedBody(true)`.
- **Data or deployment steps**: none. Logs written by v1.90.0 to v1.97.0 can hold decrypted request bodies: limit
  who reads them and delete what is no longer needed.

## v1.101.0

- **What changed**: `types.APIParameterTypeID` changes value from `"ID"` to `"id"`; `types.DataTypeDecimal` is
  deprecated in favour of `DataTypeMoney`.
- **Who is affected**: endpoint parameters declared with the literal string `"ID"` as their type; new amount
  columns.
- **How to detect it**: `grep -rn '"ID"' --include=*.go .` in the consumer, at parameter-type positions; at run time
  those parameters no longer validate as identifiers.
- **Before**: `{NameId: "id", Type: "ID", ...}`.
- **After**: `{NameId: "id", Type: types.APIParameterTypeID, ...}`. For new amount columns use
  `types.DataTypeMoney` (`decimal.Decimal` in Go); `DataTypeDecimal` still works.
- **Data or deployment steps**: none.

## Upgrade checklist

1. Find the consumer's current dxlib version in its `go.mod`.
2. In the index, take the first section whose "to version" is above it.
3. Bump one breaking release at a time, from the oldest affected section to the latest: set `go.mod` to that
   section's version (`go get github.com/donnyhardyanto/dxlib@vX.Y.Z`), apply the section, then build
   (`go build ./... && go vet ./...`) and run the tests before the next bump.
4. Do the section's data or deployment steps before deploying that version.
5. Repeat until the latest release (v1.102.0 for the sections written here); past it, follow README.md's "Behaviour changes" and
   "Deprecations and migrations".
