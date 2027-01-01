# Migration guide

How to move a consumer of dxlib from an old version to a newer one, one release at a time. Each section below is a
release that changed the exported API or what a running consumer does. Releases not listed changed neither (see
[CHANGELOG.md](CHANGELOG.md), which also names the sources and how tags are ordered).

**Covered: v1.3.0 to v1.142.0, then Unreleased** (everything on `main` since v1.142.0), including the v1.27.2 to
v1.27.12 maintenance tags. The release that follows v1.142.0 turns the `## Unreleased` section into its own version
section. For the behaviour changes of v1.137.0 that are not breaking in code, README.md ("Behaviour changes") holds
the full text.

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
| v1.102.0 | v1.103.0 to v1.104.0 | none: no breaking change recorded |
| v1.104.0 | v1.105.0 | [v1.105.0](#v11050) |
| v1.105.0 | v1.106.0 | [v1.106.0](#v11060) |
| v1.106.0 | v1.107.0 | [v1.107.0](#v11070) |
| v1.107.0 to v1.108.0 | v1.109.0 | [v1.109.0](#v11090) |
| v1.109.0 to v1.112.1 | v1.113.0 | [v1.113.0](#v11130) |
| v1.113.0 | v1.114.0 | [v1.114.0](#v11140) |
| v1.114.0 | v1.115.0 | [v1.115.0](#v11150) |
| v1.115.0 to v1.115.1 | v1.116.0 | [v1.116.0](#v11160) |
| v1.116.0 to v1.118.2 | v1.118.3 | [v1.118.3](#v11183) |
| v1.118.3 to v1.119.0 | v1.120.0 | [v1.120.0](#v11200) |
| v1.120.0 to v1.122.0 | v1.123.1 | [v1.123.1](#v11231) |
| v1.123.1 to v1.124.0 | v1.125.0 | [v1.125.0](#v11250) |
| v1.125.0 to v1.126.4 | v1.126.5 | [v1.126.5](#v11265) |
| v1.126.5 | v1.126.6 | [v1.126.6](#v11266) |
| v1.126.6 | v1.126.7 | [v1.126.7](#v11267) |
| v1.126.7 | v1.126.8 | [v1.126.8](#v11268) |
| v1.126.8 | v1.126.9 | [v1.126.9](#v11269) |
| v1.126.9 | v1.127.0 | [v1.127.0](#v11270) |
| v1.127.0 to v1.127.1 | v1.128.0 | [v1.128.0](#v11280) |
| v1.128.0 | v1.129.0 | [v1.129.0](#v11290) |
| v1.129.0 to v1.132.0 | v1.132.1 | [v1.132.1](#v11321) |
| v1.132.1 to v1.135.0 | v1.136.0 | [v1.136.0](#v11360) |
| v1.136.0 | v1.137.0 | [v1.137.0](#v11370) |
| v1.137.0 | v1.138.0 | [v1.138.0](#v11380) |
| v1.138.0 | v1.139.0 | [v1.139.0](#v11390) |
| v1.139.0 | v1.140.0 | [v1.140.0](#v11400) |
| v1.140.0 | v1.141.0 | none: no breaking change recorded |
| v1.141.0 | v1.142.0 | [v1.142.0](#v11420) |
| v1.142.0 | Unreleased (the next release, planned as v1.142.1) | [Unreleased](#unreleased) |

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

## v1.105.0

- **What changed**: generated DDL (`models` `CreateDDL`) quotes identifiers per engine and uses per-engine defaults;
  `types.DataTypeString8096` is `VARCHAR(MAX)` on SQL Server.
- **Who is affected**: consumers that apply DDL generated by `databases/models` to an existing database, on any
  engine.
- **How to detect it**: no compile error. Generate the DDL with the old and the new version and compare the two
  texts; MariaDB DDL now holds backticks, SQL Server DDL brackets, PostgreSQL and Oracle double quotes.
- **Before**: unquoted identifiers; `VARCHAR(8096)` on SQL Server, which that engine refuses (its `VARCHAR` cap is
  8000).
- **After**: `` `sales`.`orders` `` (MariaDB), `[sales].[orders]` (SQL Server), `"sales"."orders"` (PostgreSQL,
  Oracle); the MariaDB virtual schema is created; `VARCHAR(MAX)` on SQL Server.
- **Data or deployment steps**: none for a database that already exists, as long as the new DDL is not re-applied
  blindly. Compare the new DDL with the schema in place before applying it.

## v1.106.0

- **What changed**: on MariaDB, executed SQL names a table of a schema as one backtick identifier `schema.table` in
  the current database; named parameters of SELECT, COUNT, UPDATE and DELETE bind by the original field name.
- **Who is affected**: consumers on MariaDB that use a schema (`ModelDBTable`, `db.*` with `schema.table`) and write
  raw SQL against such tables.
- **How to detect it**: `grep -rn 'FROM [a-z_]*\.[a-z_]*' --include=*.go .` for raw SQL on MariaDB that writes
  `schema.table` unquoted; at run time such a statement reads a table of a database named after the schema, not the
  table the library created.
- **Before**: `SELECT * FROM sales.orders` (table `orders` of database `sales`).
- **After**: `` SELECT * FROM `sales.orders` `` (table `sales.orders` of the current database), or build the name
  with `db.QualifyTableNameForExec` (new). PostgreSQL, SQL Server and Oracle names are unchanged.
- **Data or deployment steps**: a MariaDB deployment that created a database per schema, so that the old statements
  would run, holds its tables there; they need to be in the current database as `` `schema.table` `` (the name the
  DDL of v1.105.0 and later creates).

## v1.107.0

- **What changed**: on SQL Server the connection string uses the keyword `database=`; it wrote `databases=`, which the
  driver ignored.
- **Who is affected**: consumers on SQL Server whose login has a default database other than the one the application
  names.
- **How to detect it**: the runtime symptom is that the application now lands in the database it names, not in the
  login's default (`master` for most logins). A table that was found by luck in the default database is no longer
  found.
- **Before**: connections used the login's default database whatever the configuration named.
- **After**: connections use the database the configuration names. A nullable UNIQUE column also gets a filtered
  unique index in generated DDL, and `FOR UPDATE` becomes the `UPDLOCK` table hint.
- **Data or deployment steps**: name the right database in the connection configuration; check that the login can
  open it.

## v1.109.0

- **What changed**: on MariaDB the connection string gets `?parseTime=true`.
- **Who is affected**: consumers on MariaDB that read DATETIME or TIMESTAMP columns through `databases/db` and handle
  the value as `[]byte` or as the base64 text it became in JSON.
- **How to detect it**: `grep -rn '\[\]byte' --include=*.go .` at the places that read timestamps; at run time the
  value is a `time.Time` where a `[]byte` (base64 in JSON) was.
- **Before**: a DATETIME value scanned as `[]byte`.
- **After**: it scans as `time.Time`. An explicit `parseTime` in `ConnectionOptions` wins; options now follow `&`
  instead of `?`.
- **Data or deployment steps**: none. Keep `parseTime=false` in `ConnectionOptions` only if the old shape must stay.

## v1.113.0

- **What changed**: `api.GetIPAddress` reads `X-Proxy-Client-IP` first, then `X-Forwarded-For`, `X-Real-IP`,
  `RemoteAddr`, and takes the first entry of a comma-separated chain.
- **Who is affected**: every consumer that writes the client address to an audit log or uses it for rate limits.
- **How to detect it**: the logged address changes from the proxy's address to the client's.
- **Before**: the address of the connection (the proxy).
- **After**: the client the proxy resolved. Only a proxy that is the sole way in may set `X-Proxy-Client-IP`: a
  service reachable by another ingress could be sent a forged one.
- **Data or deployment steps**: make the proxy set `X-Proxy-Client-IP`, and drop the header on any ingress that does
  not go through it.

## v1.114.0

- **What changed**: `utils/json.GetBool` gives `false` for zero of every number type; rows read through
  `databases/db` have the same Go types on every engine; `go` directive 1.26.4 to 1.26.6.
- **Who is affected**: callers of `GetBool` on numbers; code that type-asserts values of a row on MariaDB, Oracle or
  SQL Server; builds with Go older than 1.26.6.
- **How to detect it**: a configuration key set to `0` (such as `enable-browser-security-headers`) now reads as
  `false`; a type assertion fails or takes its `ok == false` branch: `row["id"].(int32)`, `row["price"].(float64)`
  on a DECIMAL, `row["name"].([]byte)`; `go: ... requires go >= 1.26.6`.
- **Before**: `GetBool` returned `true` for a zero of every width except plain `int`; MariaDB, Oracle and SQL
  Server returned engine-specific types.
- **After**: on MariaDB, Oracle and SQL Server, text and CLOB are `string`, every integer width is `int64`, float is
  `float64`, DECIMAL, NUMERIC and MONEY are `string` (never parsed); BLOB, JSON, XML and timestamps are untouched,
  NULL stays `nil`. PostgreSQL is byte-identical. Read numbers with `row["id"].(int64)` and parse a DECIMAL
  string with your decimal library.
- **Data or deployment steps**: raise the Go version of builds to 1.26.6. Review configuration files that hold a
  numeric `0` or `1` for a boolean key.

## v1.115.0

- **What changed**: `db.SQLExpression.String()` returns the expression exactly as written; it used to double every
  colon.
- **Who is affected**: callers that build SQL from a `SQLExpression` and pass it through `sqlx.Named`.
- **How to detect it**: `grep -rn 'SQLExpression' --include=*.go .`; at run time an Oracle predicate such as
  `name = 'a:b'` matched no row (it ran as `'a::b'`) before this version, and a literal colon now reaches `sqlx.Named`
  as a parameter marker.
- **Before**: `expr.String()` was ready for `sqlx.Named`.
- **After**: call `expr.StringForNamedQuery()`, or `db.SQLExpressionForDriver(expr, driverName)` (new; also
  `SQLExpressionForDatabaseType`), which picks per engine. Code inside the library is already updated.
- **Data or deployment steps**: none.

## v1.116.0

- **What changed**: the `go` directive moves from 1.26.6 to 1.27.0.
- **Who is affected**: builds with Go older than 1.27.0.
- **How to detect it**: `go: github.com/donnyhardyanto/dxlib@v1.116.0 requires go >= 1.27.0`.
- **Before**: `go 1.26.6` in dxlib's `go.mod`.
- **After**: `go 1.27.0`; the consumer's `go.mod` is raised to at least that.
- **Data or deployment steps**: raise the Go version of builds and of the build image.

## v1.118.3

- **What changed**: `HTTPClientDo` answers 502 (was 422) when the exchange with the downstream fails.
- **Who is affected**: clients of a proxy endpoint that read 422 as "the downstream failed".
- **How to detect it**: `grep -rn '422' .` in the client code at the places that handle proxy answers.
- **Before**: status 422.
- **After**: status 502. New `api.HTTPClientDoTimeout` (zero means no timeout, as in every earlier release).
- **Data or deployment steps**: none.

## v1.120.0

- **What changed**: on MariaDB, `types.DataTypeISO8601` maps to `VARCHAR(35)` ISO-8601 text; it was `DATETIME`, which
  drops the offset.
- **Who is affected**: MariaDB deployments with a column of type `DataTypeISO8601`.
- **How to detect it**: the DDL generated for the column shows `VARCHAR(35)`; stored values are `DATETIME`.
- **Before**: `DATETIME`.
- **After**: `VARCHAR(35)` in the fixed-width UTC form of `types.ISO8601TextLayout`, so byte order is
  chronological order. `models.NormalizeFieldValueForDBType` (new) converts a time value into the form the column
  stores, on insert and update. Other engines are unchanged.
- **Data or deployment steps**: convert each such MariaDB column once: add the `VARCHAR(35)` column, fill it from
  the `DATETIME` value in the zone the old column was read in (the old column did not record the zone), drop the old
  column and rename. Do it per deployment, before the upgraded application writes to the table.

## v1.123.1

- **What changed**: a database name outside the allowlist is refused by `KillConnections`, `DropDatabase` and
  `CreateDatabase` of `databases/utils`.
- **Who is affected**: callers that pass a name with a space, a quote or another character outside the allowlist.
- **How to detect it**: those calls return an error that names the database name; `ValidateDatabaseName` (new)
  tests a name beforehand.
- **Before**: the name was interpolated unescaped.
- **After**: allowed: letters, digits, underscore, dollar, hash, hyphen and dot, starting with a letter or
  underscore, up to 63 characters. The name is quoted and bound per engine.
- **Data or deployment steps**: none.

## v1.125.0

- **What changed**: the `go` directive moves to 1.27.1; request bodies are held to the endpoint's
  `RequestMaxContentLength` as they are read; a V2 payload with fewer than two elements is refused; a session
  registered with its own TTL keeps it.
- **Who is affected**: builds with Go older than 1.27.1; endpoints that receive chunked bodies above their limit;
  clients that send a short V2 payload; code that relied on the default TTL for a session registered with
  `InstanceRegisterWithTTL`.
- **How to detect it**: `requires go >= 1.27.1`; answers 413 `REQUEST_MAX_CONTENT_LENGTH_EXCEEDED` and 422
  `DATA_CORRUPT` that were not seen before.
- **Before**: a chunked body over the limit was read whole; the limit was checked only against `Content-Length`.
- **After**: the limit applies to the bytes read. Raise `RequestMaxContentLength` of an endpoint that must take more.
- **Data or deployment steps**: raise the Go version of builds.

## v1.126.5

- **What changed**: a refused insert answers 409 only for a duplicate key, 422 for a foreign-key, check or not-null
  violation, and 500 for anything else.
- **Who is affected**: clients of `DXTable` and `DXTableAuditOnly` create endpoints (`DoCreate`, `DoCreateReturnId`,
  `DoCreateReturnUid`) that read 409 for every refusal.
- **How to detect it**: a create endpoint answers 422 or 500 where it answered 409.
- **Before**: every refused insert answered 409.
- **After**: 409 duplicate key; 422 foreign-key, check or not-null (MariaDB error 4025 counts); 500 otherwise. The
  standard response possibilities label an invalid credential 401, not 409. The nine parameter string types emit
  `VARCHAR2` on Oracle; `int64` request parameters refuse a negative fraction and a JSON number out of range.
- **Data or deployment steps**: none.

## v1.126.6

- **What changed**: `DXRawTable.DoCreate` answers a fixed reason code for a refused insert, not the database error
  text.
- **Who is affected**: clients that parsed the table, column or constraint out of the answer's error text.
- **How to detect it**: the answer holds `ERROR_DB_DUPLICATE_KEY` (409), `ERROR_DB_CONSTRAINT_VIOLATION` (422) or a
  sanitised 500 with `error_log_ref`.
- **Before**: the driver message, which named the table, the columns and the constraint.
- **After**: the reason code; the detail is in the server log under `error_log_ref`. New
  `DXAPIEndPointRequest.WriteResponseAsDomainError` and `WriteResponseAsInternalServerError`.
- **Data or deployment steps**: none.

## v1.126.7

- **What changed**: the `go` directive moves from 1.27.1 to 1.27.2; `golang.org/x/net` v0.60.0.
- **Who is affected**: builds with Go older than 1.27.2.
- **How to detect it**: `go: ... requires go >= 1.27.2`.
- **Before**: `go 1.27.1`.
- **After**: `go 1.27.2`. The new switches of this release (`problem-details`, idempotency key, catalogue dump) are
  off by default.
- **Data or deployment steps**: raise the Go version of builds.

## v1.126.8

- **What changed**: the CSV export of `databases/export` puts a single quote in front of a cell that could run as a
  formula (CWE-1236).
- **Who is affected**: consumers that read their own CSV export back.
- **How to detect it**: a cell that starts with `=`, `@`, a tab, a carriage return, or with `+` or `-` that is not a
  plain number, begins with `'`.
- **Before**: the cell was written as it is.
- **After**: `'=1+1`. Strip the leading quote when the file is read back by code.
- **Data or deployment steps**: none.

## v1.126.9

- **What changed**: `utils.MaskFrontBack` shows less of a short value.
- **Who is affected**: consumers whose tests or log checks match a masked value.
- **How to detect it**: a masked value of `front+back+3` runes or fewer is the first rune and `***` (`P***`), or
  `***` when `front` is 0.
- **Before**: front and back were both kept, which could show most of a short value.
- **After**: at least four runes are hidden between front and back. `MaskEmail2by2` output is unchanged.
- **Data or deployment steps**: none.

## v1.127.0

- **What changed**: `databases/export` writes XLS and XLSX through the new `utils/xlsx` and no longer needs
  `github.com/xuri/excelize/v2`.
- **Who is affected**: consumers that imported excelize and relied on dxlib's `go.mod` to supply it.
- **How to detect it**: `no required module provides package github.com/xuri/excelize/v2`.
- **Before**: excelize came with dxlib.
- **After**: run `go get github.com/xuri/excelize/v2` in the consumer. A `SheetName` other than `Sheet1` now works.
- **Data or deployment steps**: none.

## v1.128.0

- **What changed**: the body of a 5xx answer written by the route handler has the members of `ErrorResponseBody`.
- **Who is affected**: clients that match the old body shape of a 500.
- **How to detect it**: a 5xx answer no longer holds `reason` and `reason_message` equal to `INTERNAL_SERVER_ERROR`
  alone.
- **Before**: `reason`, `reason_message` `INTERNAL_SERVER_ERROR` and `error_log_ref`.
- **After**: the reason, the operation, the cause, what to do next and `error_log_ref`; the refusal helpers use the
  same writer (`api.NewAPIError`, `WriteResponseAsAPIError`). Set `omit-server-error-cause` to `true` in the API
  configuration to withhold the cause. Logs mask the request dump, and a request body that cannot be read no longer
  echoes its bytes into the error text.
- **Data or deployment steps**: none.

## v1.129.0

- **What changed**: `oam.Ping` no longer echoes the request; what `oam.Echo` answers is masked.
- **Who is affected**: callers of the OAM ping and echo endpoints that read the request back.
- **How to detect it**: the answer lacks the request's headers and body; parameter error values are masked in the
  answer.
- **Before**: the raw request was echoed.
- **After**: masked. Set `DXAPI.EchoRawRequest` (configuration key `echo-raw-request`) to `true` to turn the raw
  echo back on, for a debugging session only.
- **Data or deployment steps**: none.

## v1.132.1

- **What changed**: the `go` directive moves from 1.27.2 to 1.27.3.
- **Who is affected**: builds with Go older than 1.27.3.
- **How to detect it**: `go: ... requires go >= 1.27.3`.
- **Before**: `go 1.27.2`.
- **After**: `go 1.27.3`; `golang.org/x/net` 0.62.0 and `go-jose/v4` 4.1.6 carry the advisory fixes.
- **Data or deployment steps**: raise the Go version of builds.

## v1.136.0

- **What changed**: `websocket/client` and `api` use `websocket/gorillaws`, a copy of gorilla/websocket v1.5.3 with
  the fix for GO-2026-6278; `github.com/gorilla/websocket` is no longer in dxlib's `go.mod`.
- **Who is affected**: code that passes the `Dialer` or `Conn` of `websocket/client` or `api` as
  `github.com/gorilla/websocket` types.
- **How to detect it**: `cannot use ... (variable of type *websocket.Conn) as *websocket.Conn value`, two types of
  the same name from different packages; `grep -rn 'gorilla/websocket' --include=*.go .`.
- **Before**: `import "github.com/gorilla/websocket"`.
- **After**: `import "github.com/donnyhardyanto/dxlib/websocket/gorillaws"`; the package keeps the name
  `websocket`, so only the import path changes.
- **Data or deployment steps**: none.

## v1.137.0

- **What changed**: `db.Count` takes a bound HAVING; `ModelDBTable.Delete` takes the engine; `db.SQLExpression` has an
  `Arguments` field; every update refuses an empty WHERE; `db.Update` on SQL Server returns the values after the
  update; built-in security fields cannot come from a request; plus the audit fixes named in README.md.
- **Who is affected**: direct callers of `db.Count` and `ModelDBTable.Delete`; code that writes the literal
  `db.SQLExpression{"..."}` unkeyed or compares two expressions with `==`; code that updates a whole table on purpose;
  SQL Server callers that read old values from `db.Update`; endpoints that declare a built-in security field as a
  parameter; Oracle consumers with salted hash columns.
- **How to detect it**: `cannot use "" (untyped string constant) as utils.JSON value in argument to db.Count`
  (BUG-142); `not enough arguments in call to table.Delete` (BUG-135); `too few values in struct literal of type
  db.SQLExpression` and `invalid operation: ... (struct containing utils.JSON cannot be compared)` (BUG-024); the error
  `UPDATE without WHERE clause is not allowed` (BUG-141); startup failure `BUILT_IN_SECURITY_FIELD_DECLARED_AS_PARAMETER`
  (BUG-044).
- **Before**: `db.Count(..., "")`; `table.Delete(db, where)`; `db.SQLExpression{"NOW()"}`; `db.Update` with a nil
  WHERE changed every row; `OUTPUT DELETED.<column>` on SQL Server; rows from an endpoint open to anyone were written
  with `0`/`SYSTEM`.
- **After**: `db.Count(..., nil)` or the HAVING as a map; `table.Delete(db, dbType, where)`;
  `db.SQLExpression{Expression: "NOW()"}`; pass an explicit WHERE; `OUTPUT INSERTED.<column>`; remove the declared
  security parameter (the library writes the field) or move a filter under `filter_key_values`; rows from an
  endpoint open to anyone are written with `-1`/`ANONYMOUS`.
- **Data or deployment steps**: Oracle with salted hash columns (BUG-032): recompute every salted hash column from
  the decrypted value in a transaction where `TxSetSessionKey` set the salt, and re-apply the DDL generated from
  `models`. Oracle `CreateDatabase` (BUG-031): the user now has a random locked password; set a password and unlock
  the user, or call `CreateOracleUser`. Rows written by an endpoint open to anyone before this version hold
  `0`/`SYSTEM`; leave them or rewrite them as your audit rules require. The many other behaviour changes of this
  release (BUG-011 to BUG-142: error paths that panicked or returned success on failure now return an error) are
  in README.md, "Behaviour changes", "Next release after v1.136.0"; read that section before going live.

## v1.138.0

Everything since v1.137.0.
Detail and the full text of each change: README.md, "Behaviour changes", "Next release after v1.137.0".

- **What changed**: `object_storage` has an S3 client of its own; the unbound IN-clause helpers are removed; session
  configuration helpers of `databases/models` take a held connection and return errors; `StateDiagramInterface`
  matches `*StateDiagram`; encrypted columns of `databases/models` use the key the source names, bound; MariaDB views
  of a schema are named `` `schema.name` ``.
- **Who is affected**: see the checklist items below; each names the code it hits.
- **How to detect it**, and **Before** and **After**, per change:
  1. `object_storage` (compile time). Detect: `undefined: object_storage.Minio`, `cannot use ... as *minio.Client`.
     Before: `*minio.Client`, `*minio.UploadInfo`, `*minio.Object`, `object_storage.Minio`, `"minio"`. After:
     `DXObjectStorage.Client` is `*object_storage.S3Client` (build one with `object_storage.NewS3Client(address,
     object_storage.S3ClientOptions{AccessKey, SecretKey, Secure, Region})`); `UploadStream` returns
     `*object_storage.UploadInfo`; `DownloadStream` returns `*object_storage.Object`, and a missing object is an
     error of `DownloadStream` (`*object_storage.ErrorResponse`, `Code` `NoSuchKey`); use `S3` (same value 1) and
     `"s3"`; the error strings `MINIO_CLIENT_CONNECT_ERROR`, `MINIO_ERROR`, `MINIO_OBJECT_STAT_ERROR` are
     `OBJECT_STORAGE_CLIENT_CONNECT_ERROR`, `OBJECT_STORAGE_ERROR`, `OBJECT_STORAGE_OBJECT_STAT_ERROR`; traces and
     metrics are `dxlib.object_storage` and `object_storage.*` with `peer.service` `s3`. Move dashboards and alerts.
     Configuration is unchanged; `type` and `region` are new optional keys.
  2. IN-clause helpers (compile time). Detect: `undefined: utils.SQLBuildWhereInClauseStrings`. Before:
     `SQLBuildWhereInClauseStrings(field, values)`. After: `SQLBuildWhereInClauseStringsFor(dbType, field, values,
     argPrefix)` or `SQLBuildWhereInClauseInt64For(...)`, and add the returned arguments to the statement's
     (a builder's `Args`, or `db.SQLExpression{Expression: clause, Arguments: args}`); an empty list gives `1=0`.
  3. Session configuration SQL (compile time). Detect: `assignment mismatch: 2 variables but
     models.BuildSetSessionConfigSQL returns 3 values`. Before: `s, args := models.BuildSetSessionConfigSQL(dbType,
     key, value)`. After: `s, args, err := models.BuildSetSessionConfigSQL(dbType, key, value); if err != nil {
     return err }`.
  4. Session settings on a held connection (compile time). Detect: `not enough arguments in call to
     models.SetSessionConfig`. Before: `SetSessionConfig(db, ...)`. After: `models.WithSessionConfig(ctx, db, dbType,
     map[string]string{"app.encryption_key": key}, func(conn *sql.Conn) error { return table.Insert(conn, dbType,
     row) })`, or set the key inside a transaction with `TxSetSessionKey`. `ModelDBTable.Insert`, `Update`,
     `Delete`, `SelectOne` and `SelectMany` take a `models.SQLExecutor` (`*sql.DB`, `*sql.Conn`, `*sql.Tx`), so
     existing calls compile as they are.
  5. `StateDiagramInterface` (compile time, for a type of your own that implements it). Detect: `missing method
     ActionTo`, `wrong type for method Action`. After: `SetState(stateNameId string) error`, `Action(actionNameId,
     actorNameId string) error` and `ActionTo(actionNameId, actorNameId, toStateNameId string) error`.
  6. Encrypted columns (stored data; see the steps). Detect: model views give NULL; PostgreSQL refuses with `Wrong
     key or corrupt data`; `MODEL_ENCRYPTION_KEY_NOT_RESOLVED` on a write whose source resolves to nothing.
  7. MariaDB views (behaviour). Detect: `Error 1049 (42000): Unknown database 'sales'` before; after, raw SQL that
     writes a view as `sales.orders_v` fails. After: write `` `sales.orders_v` `` or give the reference an alias.
- **Data or deployment steps**: run these once, right after upgrading and before the upgraded application writes
  to the table, in one transaction per encrypted column. Replace `sales.customers`, `name_encrypted` and
  `name_hash` with the table and its columns, `KEY_SETTING_NAME` with the name the field's `EncryptionKeyValue`
  holds (it was the passphrase), `KEY_VALUE` and `SALT_VALUE` with the values the key's and the salt's settings
  hold now. Do not save the filled-in script. The files are in `databases/models/testdata/reencrypt/` and
  `databases/models/testdata/rehash/`.
  - **MariaDB, key source `DbSessionCurrentSetting` or `Config` (BUG-132)**: rows written before hold NULL; the
    value is not in the database. Re-enter those values from their source through `Insert` or `Update`.
  - **MariaDB, key source Env or SecureMemory (BUG-133)**; run it exactly once per table, after a backup: it is not
    safe to repeat, because `AES_DECRYPT` has no integrity check and about 1 row in 256 read with the wrong
    passphrase decrypts to bytes that are not the value. The hash is set first, since MariaDB's `SET` reads a column
    already assigned in it:

    ```sql
    SET @dxlib_old_key = 'KEY_SETTING_NAME';
    SET @dxlib_new_key = 'KEY_VALUE';
    SET @dxlib_new_salt = 'SALT_VALUE';
    UPDATE `sales.customers`
    SET name_hash = SHA2(CONCAT(@dxlib_new_salt, AES_DECRYPT(name_encrypted, @dxlib_old_key)), 256),
        name_encrypted = AES_ENCRYPT(AES_DECRYPT(name_encrypted, @dxlib_old_key), @dxlib_new_key)
    WHERE AES_DECRYPT(name_encrypted, @dxlib_old_key) IS NOT NULL;
    ```
  - **SQL Server, key source Config, Env or SecureMemory (BUG-133)**: the old passphrase was a `VARCHAR`, the new
    one is an `NVARCHAR`, and they derive different keys. A NULL column, or one the old passphrase does not decrypt,
    is left as it is. Re-create the model's views after upgrading (they decrypt as `NVARCHAR(MAX)` now):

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
  - **PostgreSQL, key source SecureMemory only (BUG-133)**: Env and Config read `current_setting` there and are not
    affected. On PostgreSQL one row the old passphrase does not decrypt makes the statement fail and nothing
    changes. The hash is left as it is, since a salted hash could not be written before BUG-143:

    ```sql
    UPDATE sales.customers
    SET name_encrypted = pgp_sym_encrypt(pgp_sym_decrypt(name_encrypted, 'KEY_SETTING_NAME'), 'KEY_VALUE')
    WHERE name_encrypted IS NOT NULL;
    ```
  - **Oracle, a hash salt from Env or SecureMemory only (BUG-133)**: the column itself was never encrypted on
    Oracle (BUG-144, open), so only the hash is recomputed:

    ```sql
    UPDATE sales.customers
    SET name_hash = DBMS_CRYPTO.HASH(UTL_RAW.CAST_TO_RAW('SALT_VALUE' || UTL_RAW.CAST_TO_VARCHAR2(name_encrypted)), 4)
    WHERE name_encrypted IS NOT NULL;
    ```
  - **SQL Server, key source Raw with a key or salt that has a character outside the database's code page
    (BUG-145)**: the old literal had no `N` prefix, so such a character was stored as `?`. Replace `RAW_KEY_VALUE`
    with the Raw key and `RAW_SALT_VALUE` with the Raw salt (write a `'` in either as `''`). A NULL column, and a
    row the old key does not decrypt, are left as they are. An ASCII key or salt needs nothing. On Oracle a Raw
    salt is now one more positional argument in the SET clause of `Update`: a caller that numbers its WHERE
    placeholders after the SET values counts it.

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
  - **MariaDB views (BUG-136)**: run the model's DDL for the views and materialized views (create, then refresh),
    and drop the old ones from the database named after the schema.

## v1.139.0

Everything since v1.138.0.

### Unknown values in five switches now fail (BUG-002, behaviour)

- **What changed**: a value that no case of these switches handles returns an error that names the switch, the value
  and what is allowed, where before it was ignored:
  - `login_system.LoginSystem.Start` with an unknown `Storage`: `LoginSystem.Start: tenant <id>: unknown StorageType
    <n>; allowed: RedisOnly (0), RedisWithDB (1), DBOnly (2)`. Before: nil, nothing started.
  - `login_system.LoginSystemManager` with an unknown `DefaultStorage`: `GetOrCreate` logs the error and returns nil,
    and stores nothing; `InstanceRegister` returns it. Before: `GetOrCreate` panicked (a nil pointer in `Start`) on the
    first call, and stored nothing.
  - `LoginSystem.InstanceRegister` and `InstanceRegisterWithTTL` with an unknown `Type`: `unknown DeviceInstanceType
    <n>; allowed: ...`, before anything is written. Before: the session was stored and no older session was kicked.
  - `tables`: a filter on a column whose `FieldTypeMapping` is `APIParameterTypeArrayInt64`, with a value that is not
    a number or a list of numbers (a string, nil, an object, or a list holding one), returns
    `ARRAY_FILTER_VALUE_TYPE_NOT_SUPPORTED:applyArrayContainsFilter: field <name> ...`. Before: the filter was
    dropped and every row was answered; a list item of another type was dropped alone.
  - `redis`: a `sentinel_addresses` value that is not a comma-separated string or a list of strings fails
    `ApplyFromConfiguration` with `SENTINEL_ADDRESSES_WRONG_TYPE:redis.<name>.sentinel_addresses: ...`. When the
    connection is `MustConnected`, the error is logged at level PANIC and the process exits with status 1, as for
    the other configuration errors of `redis`. Before: it was read as no sentinel,
    and the client went to a single node.
- **Who is affected**: only code or configuration that passes such a value. Every value the constants and the
  documentation name works as before.
- **How to detect it**: the error texts above, in the log or the returned error.
- **Before** and **After**: `ls := &login_system.LoginSystem{Storage: 9}; err := ls.Start()` gave nil and now gives
  the error. A list request `{"filter_key_values": {"tag_ids": "5"}}` on an array-of-int64 column answered every row
  and now fails; send `5` or `[5]`. `"sentinel_addresses": 26379` started a single-node client and now fails; send
  `"host:26379"` or `["host:26379"]`.
- **Data or deployment steps**: none. Check the configuration of each Redis with `sentinel_addresses` before the
  upgrade.

### Oracle encrypted columns of `databases/models` (BUG-144, breaking for stored data and setup)

- **What changed**: Oracle encrypted columns of `databases/models` hold real ciphertext (AES-256-CBC with an
  HMAC-SHA256 tag) through the PL/SQL package `DXLIB_CRYPTO`; key source Config on Oracle is bound; every Oracle
  `SYS_CONTEXT` read of a session setting gives the length 4000.
- **Who is affected**: every Oracle table with an encrypted column of `databases/models`, and every caller that
  numbers the WHERE placeholders of `Update` (Config adds one positional argument after the value).
- **How to detect it**, **Before** and **After**:
1. Oracle encrypted columns (stored data and setup; see the steps). Detect: an Oracle error that names `DXLIB_CRYPTO` on a
   model insert or view (the package is not created yet, or the user has no grant on it);
   `ORA-20145` from a model view (a row written before, not yet encrypted). Before: the column held
   `UTL_RAW.CAST_TO_RAW(value)`; key source Config read `SYS_CONTEXT('USERENV', ...)`. After: the column holds
   the `DXLIB_CRYPTO` format v1; Config is bound, one more positional argument after the value on Oracle.
   Every Oracle `SYS_CONTEXT` read of a session setting gives the length 4000; a setting longer than 256 bytes,
   which Oracle cut before, is read whole.
- **Data or deployment steps**: run these once, right after upgrading and before the upgraded application writes
  to the table. Replace `sales.customers`, `name_encrypted` and `name_hash` with the table and its columns and
  `SALT_VALUE` with the hash salt.
  - **Oracle, a hash salt from Env or SecureMemory only (BUG-133)**: the column held the plain value's bytes until
    this change, so only the hash is recomputed, from them. Run it before `EncryptOraclePlainRows` (next
    step); it skips a row already encrypted (it starts with the marker `FF 44 58 45 31`):

    ```sql
    UPDATE sales.customers
    SET name_hash = DBMS_CRYPTO.HASH(UTL_RAW.CAST_TO_RAW('SALT_VALUE' || UTL_RAW.CAST_TO_VARCHAR2(name_encrypted)), 4)
    WHERE name_encrypted IS NOT NULL
      AND DBMS_LOB.SUBSTR(name_encrypted, 5, 1) <> HEXTORAW('FF44584531');
    ```
  - **Oracle, every encrypted column (BUG-144)**: as a DBA, create the package's owner (`CREATE SESSION`, `CREATE
    PROCEDURE`, `CREATE ANY CONTEXT`, a direct `GRANT EXECUTE ON SYS.DBMS_CRYPTO`); as the owner, run
    `models.OracleCryptoSetupDDL()` or `models.InstallOracleCrypto`; grant `EXECUTE ON <owner>.DXLIB_CRYPTO` to
    each application user (`WITH GRANT OPTION` to each schema that owns a model view) and create the public
    synonym `DXLIB_CRYPTO` when the callers are not the owner. Stop the writers, run the rehash above, then
    `table.EncryptOraclePlainRows(ctx, db)` once per table (safe to repeat: a second run encrypts 0 rows; a value
    in the format that the configured key does not verify stops it with
    `MODEL_ORACLE_ENCRYPTED_ROWS_DO_NOT_VERIFY` and nothing changes), re-create the model's views, and start the
    upgraded writers. With a hash column, the salt and the value together are at most 2000 bytes on Oracle.

### SQL Server key source `DbSessionCurrentSetting` of `databases/models` (BUG-149, behaviour)

- **What changed**: on SQL Server, key source `DbSessionCurrentSetting` of `databases/models` writes the session key
  and salt as `CAST(SESSION_CONTEXT(N'<setting>') AS NVARCHAR(MAX))` (was a bare `SESSION_CONTEXT(N'<setting>')`), and
  `ModelDBTable.Insert` and `Update` read each session setting the statement uses on the same executor before they
  send it, refusing the statement when the session holds no value for it.
- **Who is affected**: code that writes an encrypted or salted-hash column of a `databases/models` table on SQL
  Server with `EncryptionKeySource` or `HashSaltKeySource` set to `ModelDBKeySourceDbSessionCurrentSetting`. Other
  engines and other key sources are not affected.
- **How to detect it**: before, every such write failed with `Argument data type sql_variant is invalid for argument
  1 of EncryptByPassPhrase function. (8116)` or `Implicit conversion from data type sql_variant to nvarchar is not
  allowed. (257)`. After, a write on a connection that does not hold the setting fails with
  `MODEL_ENCRYPTION_KEY_NOT_SET: table=<table> field=<field> source=db-session setting=<setting>: the session holds
  no value for it`. Each write sends one `SELECT CAST(SESSION_CONTEXT(@p1) AS NVARCHAR(MAX))` per session setting
  before the statement.
- **Before**: `table.Insert(db, base.DXDatabaseTypeSQLServer, row)` failed with error 8116 or 257, also with the
  setting held.
- **After**: set the key and the salt on a held connection and write on it:
  `models.WithSessionConfig(ctx, db, base.DXDatabaseTypeSQLServer, map[string]string{"app.encryption_key": key,
  "app.hash_salt": salt}, func(conn *sql.Conn) error { return table.Insert(conn, base.DXDatabaseTypeSQLServer, row)
  })`. A write on `*sql.DB` is refused, since the read and the statement can run on different pooled connections
  and go-mssqldb resets the session each time the pool hands a connection out (BUG-146).
- **Data or deployment steps**: none. No row could be written with this key source on SQL Server before, so nothing
  stored changes; the key bytes are the same as those of `databases` and `databases/db`.

### Oracle session key of `databases` transactions (BUG-150, behaviour and setup)

- **What changed**: on Oracle, `databases.DXDatabaseTx.TxSetSessionKey` and `TxSetSessionKeyFromSecureMemory` run
  `BEGIN DXLIB_CRYPTO.SET_CONTEXT_VALUE(:1, :2, :3); END;` (was `BEGIN DBMS_SESSION.SET_CONTEXT(:1, :2, :3); END;`).
- **Who is affected**: code that sets a session key in a `databases` transaction on Oracle, directly or through the
  encrypted statements of `databases` (`InsertWithEncryption`, `UpdateWithEncryption`, `SelectWithEncryption`)
  and `tables`. Other engines are not affected.
- **How to detect it**: before, every such call failed with `ORA-01031: insufficient privileges` (error code
  `TX_SET_SESSION_KEY_SET_CONFIG_ERROR`). After, the call fails with an Oracle error that names `DXLIB_CRYPTO` when
  the package is not created yet or the user has no grant on it.
- **Before**: `dtx.TxSetSessionKeyFromSecureMemory("db-key", "app.encryption_key")` failed on Oracle with
  `ORA-01031`.
- **After**: the same call sets the key in the transaction's session, where
  `SYS_CONTEXT('APP_CTX', 'encryption_key', 4000)` reads it.
- **Data or deployment steps**: create the package `DXLIB_CRYPTO` and the context of each namespace the session
  keys use (`models.OracleCryptoSetupDDL("app")` or `models.InstallOracleCrypto`), grant `EXECUTE` on it to each
  application user, and create the public synonym when the callers are not the owner, as in the BUG-144 steps
  above. Nothing stored changes: no key could be set this way on Oracle before.

### Oracle encrypted columns of `databases` and `databases/db` (BUG-151, breaking for stored data and setup)

- **What changed**: on Oracle, `InsertWithEncryption` and `UpdateWithEncryption` write
  `DXLIB_CRYPTO.ENCRYPT(<value>, <key>)` (was `UTL_RAW.CAST_TO_RAW(<value>)`), and `SelectWithEncryption` and
  `db.DecryptExpression` read `DXLIB_CRYPTO.DECRYPT(<field>, <key>)` (was `UTL_RAW.CAST_TO_VARCHAR2(<field>)`). The
  key is `SYS_CONTEXT('<NAMESPACE>_CTX', '<attribute>', 4000)` of the session key, which `TxSetSessionKey` sets.
- **Who is affected**: every Oracle table with a column written or read through an `EncryptionColumnDef` of
  `databases`, or read through `db.DecryptExpression`. Other engines are not affected.
- **How to detect it**: `ORA-20145` (`the value is not in the dxlib encrypted format`) on a read over a row
  written before; an Oracle error that names `DXLIB_CRYPTO` when the package or the grant is missing; `ORA-20144`
  for a wrong key; `ORA-20146` when the session holds no key.
- **Before**: the column held the plain value's bytes, and any key read it.
- **After**: the column holds the `DXLIB_CRYPTO` format v1 of BUG-144 (a BLOB, 54 to 69 bytes longer than the
  value), readable by the model's views with the same key. The column must take that value: a BLOB, as the model
  uses. The salted hash column does not change.
- **Data or deployment steps**: set up the package, its context and the grants as in the BUG-144 steps above
  (BUG-150 needs them too). Stop every process of the old version that reads or writes these columns, not only
  the writers: on the old version, a read through `SelectWithEncryption` or `db.DecryptExpression` gives the new
  ciphertext back as text, with no error. Then, once per table, in a transaction:
  `n, err := dtx.TxEncryptOraclePlainRows("sales.people", encryptionColumnDefs)`, and commit when `err` is nil.
  It sets each key from secure memory, encrypts each plain value and returns the count; a second run returns 0.
  A value in the format that the key does not verify stops it with `MODEL_ORACLE_ENCRYPTED_ROWS_DO_NOT_VERIFY` and
  nothing changes; roll back then. Without a `DXDatabaseTx`, set the keys on the transaction's session and call
  `models.EncryptOraclePlainColumns(ctx, tx, "sales.people", []models.OracleSessionKeyColumn{{Column:
  "name_encrypted", SessionKey: "app.encryption_key"}})`. Then start the upgraded processes.

### Oracle encrypted columns of `tables` (BUG-153, breaking for stored data and setup)

- **What changed**: on Oracle, the encrypted inserts and updates of `tables` (`InsertWithEncryption`,
  `InsertWithEncryptionReturningId`, `UpdateWithEncryption`, `UpdateByIdWithEncryption` and their `Tx` forms, on
  `DXRawTable` and `DXTable`) write `DXLIB_CRYPTO.ENCRYPT(<value>, <key>)` (was `UTL_RAW.CAST_TO_RAW(<value>)`).
  Their encrypted selects read through `db.DecryptExpression`, which now reads `DXLIB_CRYPTO.DECRYPT` (BUG-151).
- **Who is affected**: every Oracle table that `tables` writes or reads with an `EncryptionColumn`. Other engines
  are not affected.
- **How to detect it**: the same errors as BUG-151: `ORA-20145` on a read over a row written before, an Oracle
  error that names `DXLIB_CRYPTO` when the package or the grant is missing, `ORA-20144` for a wrong key.
- **Before**: the column held the plain value's bytes, and any key read it.
- **After**: the column holds the `DXLIB_CRYPTO` format v1 of BUG-144, the same as `databases` and the model's
  views. The column must be a BLOB. The salted hash column does not change.
- **Data or deployment steps**: the steps of BUG-151 above. For the one-time step, describe each encrypted column
  of the table as a `databases.EncryptionColumnDef` (`FieldName`, and an `EncryptionKeyDef` with the same
  `SecureMemoryKey` and `SessionKey` as the `EncryptionColumn`), then run
  `dtx.TxEncryptOraclePlainRows(table, defs)` once in a transaction and commit.

## v1.140.0

Everything since v1.139.0.

### Oracle row keys of the encrypted selects of `databases` are lower case (BUG-154, behaviour; BUG-155, fix)

- **What changed**: on Oracle, `DXDatabaseTx.SelectWithEncryption` and `SelectOneWithEncryption` return each row with
  lower-case keys, and both write a limit as `offset 0 rows fetch next n rows only` instead of ` LIMIT n`
  (SQL Server: the same, after `order by (select null)` when the caller gives no order).
- **Who is affected**: Oracle code that reads a row of these two methods by an upper-case key (`row["NAME"]`,
  `row["ID"]`). A mixed-case `EncryptionColumnDef.AliasName` (`Name`) now comes back under its lower-case form
  (`name`), so read it in lower case. PostgreSQL, MariaDB and SQL Server rows keep the keys the driver gives. Code that used a limit on Oracle or SQL Server could not run before, so
  it has nothing to change.
- **How to detect it**: `grep -rn 'SelectWithEncryption\|SelectOneWithEncryption' --include='*.go' .` in the consumer,
  then look for upper-case keys on the returned rows. At run time, such a read gives nil on Oracle.
- **Before**: `rows, _ := dtx.SelectWithEncryption("t", []string{"id"}, defs, where, nil, nil); name := rows[0]["NAME"]`
  on Oracle; `dtx.SelectOneWithEncryption(...)` failed with `ENCRYPTED_SELECT_ERROR: ORA-03049`.
- **After**: `name := rows[0]["name"]` (the alias in lower case); `SelectOneWithEncryption` returns the row.
- **Data or deployment steps**: none.

### Oracle encrypted insert and update with RETURNING fields of `databases` (BUG-156, behaviour)

- **What changed**: on Oracle, `DXDatabaseTx.InsertWithEncryption` and `UpdateWithEncryption` with a non-empty
  `returningFieldNames` return `ENCRYPTED_INSERT_RETURNING_NOT_SUPPORTED_ON_ORACLE` or
  `ENCRYPTED_UPDATE_RETURNING_NOT_SUPPORTED_ON_ORACLE`, naming the table, the engine and the fields, before any
  statement is sent (the session keys are not set either).
- **Who is affected**: Oracle callers that pass RETURNING field names to these two calls. Those calls never worked
  on Oracle: the statement failed in the driver with `ENCRYPTED_INSERT_RETURNING_ERROR` or
  `ENCRYPTED_UPDATE_RETURNING_ERROR: incorrect array type`. Calls without RETURNING fields, and every other
  engine, are not affected.
- **How to detect it**: search for `InsertWithEncryption(` and `UpdateWithEncryption(` calls with a last argument
  that is not `nil` or empty, in code that runs on Oracle; or the new error names in the logs.
- **Before**: `_, row, err := dtx.InsertWithEncryption("sales.people", data, defs, []string{"id"})` failed on
  Oracle with `ENCRYPTED_INSERT_RETURNING_ERROR: incorrect array type`.
- **After**: the same call fails at once with `ENCRYPTED_INSERT_RETURNING_NOT_SUPPORTED_ON_ORACLE`. Pass `nil` and
  read the row in the same transaction: `dtx.InsertWithEncryption("sales.people", data, defs, nil)`, then
  `dtx.SelectOneWithEncryption("sales.people", []string{"id"}, defs, utils.JSON{"id": id})` with a key you know;
  on Oracle its keys are lower case (BUG-154 above).
- **Data or deployment steps**: none.

## v1.142.0

Everything since v1.141.0.

### WebSocket endpoints of `api` check which website opens them (BUG-158, behaviour, security)

- **What changed**: when `cors-allowed-origins` (`DXAPI.CORSAllowedOrigins`) is a list, a WebSocket endpoint answers a
  plain 403 to a page of a website that is not in the list and not of the same host as the service. The check runs
  before the endpoint's middlewares and `OnExecute`. Before, a page of any website could open it.
- **Who is affected**: a service that has a list and opens a WebSocket from a website that is not in it. This includes
  the service's own page when a proxy in front sends another `Host` than the browser did, because the service then
  cannot see that the page is its own. Not affected: a program that sends no `Origin`; a service whose list is empty
  or `*`, which gets one new warning at the start, `WEBSOCKET_ORIGIN_NOT_CHECKED`; a raw handler
  (`RegisterRawHandler`) that upgrades by itself, which is not checked.
- **How to detect it**: `grep -rn 'EndPointTypeWS\|NewWSEndPoint' --include='*.go' .` in the consumer, then compare the
  websites that open these endpoints with `cors-allowed-origins`. At run time: the warning `WEBSOCKET_ORIGIN_REFUSED`,
  which names the website and the `Host` the service got, and a WebSocket that fails with 403 in the browser.
- **Before**: `"cors-allowed-origins": "https://app.example"`, and a page of `https://admin.example` opened the
  WebSocket.
- **After**: `"cors-allowed-origins": "https://app.example,https://admin.example"`. Write each website as the browser
  sends it in `Origin`: scheme, host in lower case, and the port when it is not the scheme's own; no path and no final
  slash. The comparison is exact. The websites in the list also get the CORS headers for normal calls.
- **Data or deployment steps**: add the missing websites to `cors-allowed-origins`, or make the proxy send the
  browser's `Host`, before the new version is deployed.

### A `cors-allowed-origins` of `api` that is not a text stops the start (BUG-159, behaviour, security)

- **What changed**: `DXAPI.ApplyConfigurations` stops the process with exit code 1 when `cors-allowed-origins` is in
  the API's configuration and is not a text: a JSON or YAML array, an object, a number, a bool, or `null` (in YAML also
  a key with nothing after it). Before, the value was dropped without a message and `DXAPI.CORSAllowedOrigins` stayed
  as the program set it. When the program set nothing, the list was empty and every website was allowed.
- **Who is affected**: a service with such a value, also when it has no WebSocket endpoint, and also when its program
  sets `DXAPI.CORSAllowedOrigins`. Not affected: a text, the empty text and `*` included, and a configuration without
  the key.
- **How to detect it**: search the configuration files, and the Go code that builds the configuration, for
  `cors-allowed-origins`, and look at the value. At the start:
  `CORS_CONFIG_ERROR:<configuration>.<api>/cors-allowed-origins:WRONG_TYPE:<Go type>:EXPECTED_TEXT`; the Go type of an
  array is `[]interface {}`, of `null` it is `<nil>`.
- **Before**: `"cors-allowed-origins": ["https://app.example", "https://admin.example"]` started, and every website was
  allowed.
- **After**: `"cors-allowed-origins": "https://app.example,https://admin.example"`. To allow every website, write `"*"`
  or remove the key.
- **Data or deployment steps**: correct the value before the new version is deployed. The list then works for the first
  time, so check that every website of the service is in it: a page of another website gets no
  `Access-Control-Allow-Origin` header for a normal call and 403 from a WebSocket endpoint.

### A setting of `api` that cannot be read stops the start (BUG-161, behaviour, security)

- **What changed**: `DXAPI.ApplyConfigurations` stops the process with exit code 1 when one of the settings below is in
  the API's configuration and its value cannot be read. Before, the default was used without a message. `null` (in YAML
  also a key with nothing after it) cannot be read either. An absent key gives the default, as before.

  | Key | What is read, as before | Default that was used |
  |---|---|---|
  | `enable-browser-security-headers`, `problem-details`, `omit-server-error-cause`, `echo-raw-request` | `true` or `false`; a number (0 is false, any other is true); the texts `true`, `1`, `yes`, `on`, `false`, `0`, `no`, `off` in upper or lower case | `false` |
  | `writetimeout-sec`, `readtimeout-sec` | a whole number; not a text, so not `"30"` | 300 |
  | `problem-type-base-uri` | a text | empty |

- **Who is affected**: a service with a value outside the second column. Not affected: a configuration without the key,
  and a service that sets the `DXAPI` fields in its program and does not call `ApplyConfigurations`.
- **How to detect it**: search the configuration files, and the Go code that builds the configuration, for these keys,
  and look at the values. A timeout taken from an environment variable is often a text. At the start:
  `API_CONFIG_ERROR:<configuration>.<api>/<key>:WRONG_TYPE:<Go type>:EXPECTED_TRUE_OR_FALSE`, `EXPECTED_WHOLE_NUMBER` or
  `EXPECTED_TEXT`. The Go type of a text is `string`, of an array `[]interface {}`, of `null` `<nil>`; a fraction is a
  `float64`. The value is not in the message.
- **Before**: `"writetimeout-sec": "30"` started with a timeout of 300 seconds, and
  `"enable-browser-security-headers": "enabled"` started without the security headers.
- **After**: `"writetimeout-sec": 30` and `"enable-browser-security-headers": true`. To keep the default, remove the key.
- **Data or deployment steps**: correct the values before the new version is deployed. A corrected value then works for
  the first time: check that the timeout is long enough for the slowest call, and that the security headers (HSTS is one
  of them) are right for the service.

### `secure_memory` `Get` returns an error for a secret that memguard has purged (BUG-160, behaviour, security)

- **What changed**: after `memguard.Purge`, `Get` of a secret stored with `Store` or `StoreFromVault` returns the error
  `SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED:<key>`, and `MustGet` logs it and ends the process with exit code 1. Before,
  both returned empty data and no error. memguard also runs the purge before a panic of its own, for example when
  memory cannot be locked.
- **Who is affected**: a program that goes on after a purge, or after it recovered a panic of memguard, and then reads
  such a secret with `Get`, `MustGet` or the key source `ModelDBKeySourceSecureMemory` of `databases`. Not affected: a
  secret stored with `StoreEnclave`, `StoreEnclaveFromVault` or `Secure`, whose read after a purge gave an error before
  too (for a purge during the read, see BUG-162 below); a secret stored empty, which still reads back as empty.
- **How to detect it**: `grep -rn 'memguard\.\(Purge\|SafePanic\)\|recover()' --include='*.go' .` in the consumer. At run
  time: the error above. In the logs of the old version, for a database key: the warning
  `TxSetSessionKey: resolved value is EMPTY for session key`.
- **Before**: `memguard.Purge(); data, err := secure_memory.Manager.Get("key")` gave `len(data) == 0` and `err == nil`.
- **After**: `err` is not nil. Store the secret again after a purge, then read it.
- **Data or deployment steps**: none for most programs. When the old logs have the warning above for an encryption
  key, `TxSetSessionKey` gave the database an empty key in that transaction: check the encrypted rows it wrote.

### `secure_memory` gives an error when memguard purges during a read (BUG-162, BUG-163, behaviour, security)

- **What changed**: when `memguard.Purge` runs between the decryption of a secret and its read, `Get` of a secret stored
  with `StoreEnclave`, `StoreEnclaveFromVault` or `Secure` returns the error
  `SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED:<key>`. `SecureValue.Resolve` and `GetString` of `configuration` return it
  too, and `MustGet` logs it and ends the process with exit code 1. Before, they gave empty data and no error. `Get` of
  a secret stored with `Store` or `StoreFromVault` returns the error too when the purge runs while it copies the secret.
  Before, a part of that secret could be zero bytes, with no error.
- **Who is affected**: a program in which one goroutine purges, or recovers a panic of memguard, while another reads a
  secret. Not affected: a program that purges only when no read runs; a secret stored empty.
- **How to detect it**: `grep -rn 'memguard\.\(Purge\|SafePanic\)\|recover()' --include='*.go' .` in the consumer. At
  run time: the error above.
- **Before**: `Get("key")` during a purge could give `len(data) == 0`, or a secret with zero bytes in it, and
  `err == nil`.
- **After**: `err` is not nil. Store the secret again after the purge, then read it.
- **Data or deployment steps**: none.

### A purge of memguard while `secure_memory` decrypts a secret gives an error (BUG-164, behaviour, security)

- **What changed**: when memguard panics or touches memory that is gone while it decrypts a secret stored with
  `StoreEnclave`, `StoreEnclaveFromVault` or `Secure`, `Get` and `Use` return the error
  `SECURE_MEMORY_ENCLAVE_OPEN_ERROR:<key>` with the cause. `SecureValue.Resolve`, `SecureValue.Use` and `GetString` of
  `configuration` return it too, and `MustGet` logs it and ends the process with exit code 1. `Use` does not call its
  function. Before, the panic went on to the caller, and the memory fault ended the program with `fatal error: fault`.
  For memory that cannot be locked (`ulimit -l`), see BUG-171 below.
- **Who is affected**: a program in which one goroutine purges while another reads such a secret, and a program that
  recovers a panic of memguard from such a read. Not affected: a panic in the function of `Use`, which goes on to the
  caller as before.
- **How to detect it**: `grep -rn 'memguard\.\(Purge\|SafePanic\)\|recover()' --include='*.go' .` in the consumer. At
  run time: the error above. In the logs of the old version: a panic with `memguard::core`, or `fatal error: fault` with
  `memguard/core.Open` in the stack.
- **Before**: `defer func() { if recover() != nil { storeSecretsAgain() } }()` around `Get("key")`.
- **After**: `if _, err := secure_memory.Manager.Get("key"); err != nil { storeSecretsAgain() }`. A panic of memguard
  purges first, so every secret stored until then is lost: store them all again, not only this one.
- **Data or deployment steps**: none.

### `secure_memory` returns an error when the process has too little locked memory (BUG-171, behaviour)

- **What changed**: `Get` and `Use` of a secret stored with `StoreEnclave`, `StoreEnclaveFromVault` or `Secure`,
  `SecureValue.Resolve`, `SecureValue.Use`, `StoreEnclave` and `StoreEnclaveFromVault` check first that the process can
  lock the memory that memguard needs. When it cannot, they return the error
  `SECURE_MEMORY_NOT_ENOUGH_LOCKED_MEMORY:<key>` with the number of bytes and the cause, and the stored secrets stay.
  `Use` of a secret stored with `Store` or `StoreFromVault` does this too. `GetString` of `configuration` returns the
  error, and `MustGet` and `Secure` log it and end the process with exit code 1. Before, such a call could wait for ever,
  and each later call and `app.Stop()` with it, or memguard panicked after it had destroyed every secret. The calls that
  lock memory now run one after another. `Store` of a key that has a secret stored with `Store` keeps the old secret until
  the new one is ready. When there is too little memory for both, it destroys the old secret first, as before, and a `Get`
  of that key at that moment now returns `SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED:<key>`, and a `MustGet` ends the
  process; before, they waited for `Store`. `Use` of a secret stored with `Store` returns that error too when `Delete` or
  `DestroyAll` runs before its function starts; before, they waited until `Use` had its copy.
- **Who is affected**: a service that runs very near its limit of locked memory (`ulimit -l`). A read or a store of an
  Enclave needs 4 free pages (16 KiB with pages of 4 KiB), and a read the pages of the data too. Before, 1 page and the
  data could be enough, so a call can now give an error where it worked. Not affected: a service with more memory free that
  does not delete secrets which it still uses; `Store`, which at the limit works or panics as before; and empty secrets.
- **How to detect it**: at run time, the error above. On Linux, compare `VmLck` in `/proc/<pid>/status` with the line
  `Max locked memory` in `/proc/<pid>/limits`.
- **Before**: `secure_memory.Manager.Get("key")` did not return, and only a restart helped.
- **After**: `if _, err := secure_memory.Manager.Get("key"); err != nil { return err }`. The secrets are still stored:
  the same call works when there is memory again.
- **Data or deployment steps**: when the error appears, raise the limit: `LimitMEMLOCK=` in the systemd unit, or
  `--ulimit memlock=` for a container.

### The span of a failed `redis` call does not have the key (BUG-165, behaviour, security)

- **What changed**: with OpenTelemetry on, the status text of the span of a failed `Ping`, `Set`, `Get`, `GetEx`,
  `MustGet` or `Delete` of `DXRedis` is `redis <operation>: <reason>`. The operation is `PING`, `SET`, `GET`, `GETEX` or
  `DEL`. The reason is the code of a server error, a network or context error, a fixed text of go-redis, or the Go type of
  any other error. Before, it was the text of the returned error, with the key in it. The status code (`Error`), the span
  name, the attributes and the returned error do not change.
- **Who is affected**: a team with an alert, a dashboard or a search that reads the old status text of the spans of the
  tracer `dxlib.redis`. Not affected: code that reads the returned error; a program without OpenTelemetry.
- **How to detect it**: search the rules of the trace backend for `Cannot save to Redis`, `Cannot get from Redis`,
  `Cannot find key in Redis`, `Cannot decode the value of Redis`, `Error in deleting key Redis` and
  `ERROR_IN_REDIS_PING`.
- **Before**: `Cannot get from Redis session key <the key>: WRONGTYPE Operation against a key holding the wrong kind of
  value`.
- **After**: `redis GET: WRONGTYPE (error of the server; the rest of its text is left out, it can hold the key or the
  value)`. To find the key of a failed call, use the returned error.
- **Data or deployment steps**: spans that the collector stored before the update can have keys of sessions. Delete these
  spans, or end the sessions that are still valid, when more people can read the traces than the sessions.

### The span of a database call has no value of a row or of the SQL text (BUG-166, behaviour, security)

- **What changed**: with OpenTelemetry on, for the spans of the tracer `dxlib.db`:
  - The status text of a failed call is `database <operation>: <reason>`. The operation is `SELECT`, `INSERT`, `UPDATE`,
    `DELETE` or `UNKNOWN`. The reason is the error code of the server, a network or context error, a fixed text of Go or
    of a driver, or the Go type of any other error. Before, it was the text of the returned error, with the SQL text and
    the text of the server in it.
  - The attribute `db.statement` has `?` in place of each text and number, and no comments, also for a call that
    succeeds. It ends with `[the rest is left out]` where the SQL text cannot be read without doubt: a quote that is not
    closed, a backslash before a quote, a `$$` text, a `q'...'` text, a `/*! ... */` comment, a comment inside a
    comment, a carriage return without a line feed in a `--` comment, a number such as `1e-` with no digit after the
    sign, a word or a number with a character that is not ASCII and not a letter, a mark or a digit (`£`, a no-break
    space).
  - Some statements take a word without quotes as a value or a password, so `db.statement` does not have what follows:
    - On each engine, the statement ends after `IDENTIFIED BY`.
    - On each engine, one `?` stands for all that follows the first name after `SET`, up to the next `;`:
      `SET app.x = word` gives `SET app.x ?`, `ALTER ROLE r SET x = word` gives `ALTER ROLE r SET x ?`, and
      `SET LOCAL app.x = word` gives `SET LOCAL ?`. Each `SET` is read so, except the `SET` of `UPDATE` and, on MariaDB,
      of `INSERT`. So `SET NOCOUNT ON` with no `;` after it, `REPLACE INTO t SET ...` and
      `CHARACTER SET utf8` in a `CREATE TABLE` also lose what follows.
    - On SQL Server, the statement ends after the name of a procedure that is called, with `EXEC` or without it
      (`p word`), and after the name of a procedure or function in `CREATE`, `ALTER` or `DROP`. A text is read as a call
      without `EXEC` when its first word is not `ALTER`, `BEGIN`, `CREATE`, `DECLARE`, `DELETE`, `DROP`, `EXEC`,
      `EXECUTE`, `IF`, `INSERT`, `MERGE`, `SELECT`, `SET`, `TRUNCATE`, `UPDATE` or `WITH`. So a text that starts with
      another word, such as `WHILE` or `GRANT`, has only this word.
  - On SQL Server, `"x"` is a name or a text (`QUOTED_IDENTIFIER`), so it is `?`, and `db.sql.table` does not have the
    name of a table that is quoted so. A name in `[...]`, as dxlib writes it, stays.
  - The attribute `db.sql.table` is read from the masked text.
  - `db.DbOtelStart` does not know the engine, so it also cuts the statement at each character that the engines read
    differently: `$`, `[`, `#`, a backquote, and `--` with no space after it. It also cuts it after `EXEC`, `EXECUTE`,
    `PROC`, `PROCEDURE` and `FUNCTION`, and after a first word that is not in the list above (`CALL`, `SHOW`). It writes
    `?` for a name in double quotes, so `db.sql.table` does not have the name of a table that is quoted so.
  - The status code (`Error`), the span name, the other attributes, the returned error and the log do not change.
- **Who is affected**: a team with an alert, a dashboard or a search that reads the old status text, or that looks for a
  value, a comment, the value of a setting, the arguments of a procedure or a table in double quotes on SQL Server in
  `db.statement`; code that calls `db.DbOtelStart` with a query that has one of these characters or words. Not affected:
  code that reads the returned error; a program without OpenTelemetry.
- **How to detect it**: search the rules of the trace backend for `DB_EXEC_ERROR`, `DB_TX_EXEC_ERROR`, `DB_QUERY_ERROR`,
  `DB_TX_QUERY_ERROR`, `DB_ROWS_ITERATION_ERROR`, `NAMED_QUERY_ROWS_`, `TX_QUERY_ROWS_`, `FIELD_TYPE_CONVERSION_ERROR`,
  `failed to get columns`, `failed to scan row`, `failed to deformat keys` and `db.statement`. In the code:
  `grep -rn 'DbOtelStart(' --include='*.go' .`
- **Before**: status `DB_EXEC_ERROR sql=insert into users (email) values (?): Error 1062 (23000): Duplicate entry '<the
  email>' for key 'users.email'`; `db.statement` `select id from users where pin = 1234`;
  `db.DbOtelStart(ctx, "db.EXEC", query, 2)`.
- **After**: status `database INSERT: MariaDB error 1062, SQLSTATE 23000 (its text is left out, it can hold a value)`;
  `db.statement` `select id from users where pin = ?`;
  `db.DbOtelStartForDriver(ctx, connection.DriverName(), "db.EXEC", query, 2)`. To find the value of a failed call, use
  the returned error.
- **Data or deployment steps**: spans that the collector stored before the update can have values of rows. Delete these
  spans when more people can read the traces than the data.

### The span of a failed `object_storage` call does not have the path of the object (BUG-167, behaviour, security)

- **What changed**: with OpenTelemetry on, the status text of the span of a failed `UploadStream` or `DownloadStream` of
  `DXObjectStorage`, and so of `ReceiveStreamObject` and `SendStreamObject`, is `object_storage <operation>: <reason>`.
  The operation is `PutObject` or `GetObject`. The reason is the S3 operation with its HTTP status and error code, a
  network or context error, the name of an error of the S3 client, or the Go type of any other error. An error code that
  is not a known one is left out. Before, it was the text of the error, with the bucket and the path in it. The status
  code (`Error`), the span name, the attributes, the returned error and the log do not change.
- **Who is affected**: a team with an alert, a dashboard or a search that reads the old status text of the spans of the
  tracer `dxlib.object_storage`. Not affected: code that reads the returned error; a program without OpenTelemetry.
- **How to detect it**: search the rules of the trace backend for `OBJECT_STORAGE_ERROR`, `UPLOAD_ERROR`,
  `FAILED_TO_CREATE_BUCKET`, `S3 GetObject`, `S3 MakeBucket`, `INVALID_TAG` and `S3_`. Some of these names are in the new
  text too, but not at its start, and the text after them is different.
- **Before**: `OBJECT_STORAGE_ERROR: AccessDenied - Access Denied, HTTP 403, Bucket:<the bucket>, FullPathObjectName:<the
  path>`.
- **After**: `object_storage PutObject: S3 PutObject: HTTP 403 AccessDenied`. To find the path of a failed call, use the
  returned error.
- **Data or deployment steps**: spans that the collector stored before the update can have paths of objects. Delete these
  spans when a path is private and more people can read the traces than the objects.

### The spans and the metrics of a database call name the engine (BUG-168, behaviour)

- **What changed**: with OpenTelemetry on, `db.system` and `peer.service` of the spans of the tracer `dxlib.db`, and
  `db.system` of the metrics `db.client.operation.duration` and `db.client.operation.count`, have the name that
  OpenTelemetry defines for the engine. Before, they were `postgresql` for each engine.

  | Driver name | New value |
  |---|---|
  | `postgres`, `postgresql`, `postgres_v2`, `postgresql_v2` | `postgresql`, as before |
  | `mysql`, `mariadb` | `mariadb` |
  | `sqlserver` | `mssql` |
  | `oracle` | `oracle` |
  | any other, and each call of `db.DbOtelStart`, which gets no driver name | `other_sql` |

- **Who is affected**: a team with an alert, a dashboard or a search that reads one of these attributes, for a service on
  MariaDB, SQL Server or Oracle, or for a program that calls `db.DbOtelStart`. Not affected: the calls of dxlib on
  PostgreSQL; a program without OpenTelemetry.
- **How to detect it**: search the rules of the trace and metric backends for `db.system`, `db_system`, `peer.service`
  and `peer_service` with `postgresql`. In the code: `grep -rn 'DbOtelStart(' --include='*.go' .`
- **Before**: `db.system = "postgresql"` for a service on SQL Server; `db.DbOtelStart(ctx, "db.EXEC", query, 2)` on
  PostgreSQL gave `postgresql`.
- **After**: `db.system = "mssql"`; `db.DbOtelStartForDriver(ctx, connection.DriverName(), "db.EXEC", query, 2)` gives
  `postgresql`.
- **Data or deployment steps**: spans and metrics that were stored before the update keep `postgresql`. A dashboard over
  both times needs both values.

### The spans of a request and of an outbound HTTP call do not have the path (BUG-169, behaviour, security)

- **What changed**: with OpenTelemetry on:
  - `http.url` of the span `routeHandler|<uri>` of an `api` endpoint is the URI as it was registered, the same value as
    `http.route`. Before, it was the path of the request. For an endpoint without a `{name}` part and without a final
    slash the two are equal, so nothing changes there.
  - `url.path` of the span around the whole server (span kind `server`) is `[the path is left out]` for each request.
    Before, it was the path of the request, also for a raw handler, a redirect, an `OPTIONS` request and a 404. The name
    of this span has the method and the route, for example `GET /files/{name}`, when a route takes the request.
  - For a `CONNECT` request, the name of the span around the server is `CONNECT`, and the `http.server.*` metrics that
    `otelhttp` writes have no `http.route`. Before, both had the route, or the path of the request when the mux
    redirected it to the final slash.
  - `http.url` of the span of an outbound call of `utils/http/client` (tracer `dxlib.http.client`) is the scheme and the
    host. Before, it had the path and the names of the parameters too. A URL that cannot be read is `(unparsable url)`,
    as before; a URL without a host is `(url without a host)`.
  - The status text of a failed outbound call is `http client <method>: <reason>`. The reason is a network or context
    error, or the Go type of any other error. Before, it was the text of the error, with the URL in it.
  - The status codes, the other span names, attributes and metrics, the returned errors and the logs do not change.
- **Who is affected**: a team with an alert, a dashboard or a search that reads one of these attributes, the old status
  text, or the route of a `CONNECT` request. Not affected: code that reads the returned error; a program without
  OpenTelemetry.
- **How to detect it**: search the rules of the trace backend for `http.url`, `url.path`, and for status texts that start
  with `Get "`, `Post "`, `Put "`, `Delete "`, `Patch "`, `Head "` or `parse "`. Search the rules for traces and metrics
  for `CONNECT` too.
- **Before**: `url.path = "/files/letter-of-alice.pdf"` and `http.url = "/files/letter-of-alice.pdf"`; for an outbound
  call `http.url = "https://store.example/files/letter-of-alice.pdf"` and the status `Get
  "https://store.example/files/letter-of-alice.pdf": dial tcp 192.0.2.7:443: connect: connection refused`.
- **After**: `url.path = "[the path is left out]"` and `http.url = "/files/{name}"`; for an outbound call `http.url =
  "https://store.example"` and the status `http client GET: dial tcp 192.0.2.7:443: connect: connection refused`. Use
  `http.route` or the span name in a rule. The log of the service has the path of each request that an endpoint took.
- **Data or deployment steps**: spans that the collector stored before the update can have private paths, and so can the
  `http.route` of stored `http.server.*` metrics of `CONNECT` requests. Delete them when more people can read the traces
  or the metrics than the objects or the logs.

### The span of a failed Vault read does not have the text of the server (BUG-170, behaviour, security)

- **What changed**: with OpenTelemetry on, the status text of the span `vault.READ` of a failed read of
  `DXHashicorpVault` is `vault READ: <reason>`. The reason is the HTTP status of the answer, a network or context error, or
  the Go type of any other error. Before, it was the text of the error, with the URL and what the server wrote. The status
  code (`Error`), the span name, the attributes, the returned error and the log do not change. `DXAppRoleClient` writes no
  span.
- **Who is affected**: a team with an alert, a dashboard or a search that reads the old status text of the spans of the
  tracer `dxlib.vault`. Not affected: code that reads the returned error; a program without OpenTelemetry.
- **How to detect it**: search the rules of the trace backend for `Error making API request`, `permission denied` and
  `Get "`.
- **Before**: `Error making API request.`, then `URL: GET https://vault.example/v1/secret/data/the-service`, then `Code:
  403. Errors:` and `* permission denied`.
- **After**: `vault READ: HTTP 403 (the text of the server is left out)`. To see the text of the server, use the returned
  error or the log.
- **Data or deployment steps**: spans that the collector stored before the update can have the text of the server. Delete
  these spans when that text is private and more people can read the traces than the logs.

### An encrypted answer of `api` that cannot be encrypted ends the request (BUG-172, behaviour, security)

- **What changed**: on an endpoint of type `EndPointTypeHTTPEndToEndEncryptionV2`, `V3` or `V4`, when an answer cannot be
  encrypted, or the hook that does it (`OnE2EEPrekeyPack`, `OnE2EEV3Pack`, `OnE2EEV4Pack`) is not set, `ResponseHeaderSent`
  is true and `ResponseStatusCode` is the status that was sent. So the handler does not run after a middleware whose
  refusal could not be encrypted, a second answer is not written, and `OnAuditLogEnd` gets 400 or 422. Before, the handler
  ran and changed data for the refused caller, and `OnAuditLogEnd` got 0 or 200. The caller gets the same status as before,
  without a body.
- **Who is affected**: a service with such an endpoint, at the moment an answer cannot be encrypted. Not affected: an
  endpoint of another type, and an answer that is encrypted.
- **How to detect it**: `grep -rn 'EndToEndEncryptionV[234]' --include='*.go' .` in the consumer. In the logs of the old
  version: `ERROR_PACKLVPAYLOAD`, `V3_ERROR_PACK`, `V4_ERROR_PACK`, or `OnE2EE...Pack_IS_NIL`, and for the same request a
  start of the handler.
- **Before**: a middleware wrote 401 and returned `nil`, the pack hook failed, the caller got an empty 400, and
  `OnExecute` ran.
- **After**: the same, and `OnExecute` does not run.
- **Data or deployment steps**: none for the update. When the old logs have one of the texts above, check the data that
  the endpoint changed in that request.

### `api` masks secrets in refusals, outbound calls and request dumps (BUG-173, behaviour, security)

- **What changed**: a value whose field name is a credential (`password`, `pin`, `otp`, `token` and the other names that
  `utils.MaskForLog` masks) is `***REDACTED***` in three more places:
  1. The text of each refusal of a parameter, in the log and in the answer: the check for SQL injection, the formats of an
     email, a phone number, a tax number, a number, a date and a time, and a wrong JSON type. A parameter with another
     name keeps its value in the text, so an email address or an amount still shows.
  2. The Debug lines `Send Request to`, `Request :`, `Response :` and `Response data=` of an outbound call: the query,
     the URL and the bodies. A JSON body is written again with its keys in order. A body that is not JSON or a form is
     written as its size and type. The error that `HTTPClientDo` and the functions on it return has the masked URL.
     In a URL the password of the user part is masked, and a user part without a password is masked whole, since it
     can be a token. When the URL does not parse, the error has a reason without a part of the URL. It keeps the
     address only when it is sure that no part of a password is in it. The warning `TLS_CLIENT_HANDSHAKE_FAILED` masks
     a user part without a password too.
     A URL without a host, such as `http:/ana:hunter2@host/x`, is masked in the same way as one that does not parse.
     One case is not masked: a password or a token with a `/`, `?` or `#` that is not escaped can still give a URL that
     parses and has a host, with a part of the secret as its port, host, path or query, such as `http://ana:12/34@host`.
     The call then goes to a wrong address, and the log and the error show that address. An error answer of `api` masks
     such a password only when its `@` is still in the path; for a `#` or a `?` before the `@` it shows the part before
     that character (BUG-233 below).
  3. `RequestDump`: a JSON text or number outside an object is written as `(not dumped: ...)`. The reason of a query or a
     form that does not parse is `invalid URL escape`, without the characters that Go quotes from the value.
- **Who is affected**: a program or a person that reads these texts: a test or an alert that compares the text of a
  refusal of a secret parameter, and a search in the Debug log for an XML or plain text body. Not affected: the values
  that the handler reads, what the called service gets, the response that the caller of these functions gets, and the
  status codes.
- **How to detect it**: `grep -rnE 'HTTPClientDo|HTTPClient2?\(|ProxyHTTPAPIClient' --include='*.go' .` in the consumer,
  and a search in its tests and alerts for `Possible SQL injection found`, `INVALID_` and `INCOMPATIBLE_TYPE`.
- **Before**: `Possible SQL injection found [hunter2' OR 1=1 --]` for the parameter `password`, and
  `parse "http://ana:hun/ter2@host/x": invalid port ":hun" after host` for an outbound call.
- **After**: `Possible SQL injection found [***REDACTED***]`, and
  `parse "http://***REDACTED***@host/x": invalid port after host: ...` with what to do.
- **Data or deployment steps**: the logs that the old version wrote can have passwords and tokens. Delete them or limit
  who reads them. Change a token or key of another service that was in the Debug log. Write each special character of a
  user name or a password in a URL as its percent code: `/` as `%2F`, `#` as `%23`, `?` as `%3F`, `@` as `%40`.

### A WebSocket endpoint of `api` answers and logs a refusal (BUG-174, behaviour)

- **What changed**: on an endpoint of type `EndPointTypeWS`:
  1. An error that a middleware returns is logged as `MIDDLEWARE_ERROR` and answered with 400. An error of `OnExecute` is
     logged as `EXECUTE_ERROR` and answered with 500. A `*DXAPIError` and a domain error are answered with their own
     status and body. When the middleware or `OnExecute` wrote an answer, that answer stays, and the error is logged.
  2. `EffectiveRequestHeader` has the headers of the request before the first middleware runs.
  3. `OnAuditLogEnd` gets 101 for an opened WebSocket and the status of the answer for a failed handshake, such as 400.
- **Who is affected**: a service with a WebSocket endpoint. A client that took an empty 200 as the sign of a refusal gets
  400 or 500. A middleware that reads `EffectiveRequestHeader` refused each caller and now accepts those with a good
  header. A report on the audit log finds 101 and 400 where it had 0. An alert on errors in the log can fire more.
- **How to detect it**: `grep -rnE 'NewWSEndPoint|EndPointTypeWS|OnWSLoop|OnWSMessage' --include='*.go' .` in the consumer,
  and a search for the status 0 in the reports on the audit log.
- **Before**: the session check returned an error, and the client got an empty 200.
- **After**: the client gets 400 with `MIDDLEWARE_ERROR`, the cause and the `error_log_ref`.
- **Data or deployment steps**: none. An API whose callers must not see the cause of a 500 sets
  `omit-server-error-cause`; the cause of a 400 is always in the answer.

### `api` closes a WebSocket connection after a panic in its handler (BUG-175, behaviour)

- **What changed**: when `OnWSMessage`, `OnWSOpen`, `OnWSClose` or `OnWSLoop` panics, the connection is closed. The panic is
  recovered and logged as before.
- **Who is affected**: a service with a WebSocket endpoint whose handler panics. A connection that ends in another way is
  closed as before.
- **How to detect it**: a search for `PANIC_RECOVERED` in the log, for a WebSocket endpoint.
- **Before**: the client had an open connection and got no more answers.
- **After**: the client gets the end of the connection, without a closing frame (a browser reports the code 1006), and
  can connect again.
- **Data or deployment steps**: none. A client that does not connect again after the end of a connection needs that code.

### `api` broadcasts from each copy of a WebSocket endpoint (BUG-176, behaviour)

- **What changed**: all copies of a registered WebSocket endpoint share one set of clients. `WSBroadcast` and `WSClients`
  work on the endpoint that `NewWSEndPoint`, `NewEndPoint`, `FindEndPoint` or `FindEndPointByURI` returns.
- **Who is affected**: a service that calls `WSBroadcast` or `WSClients` outside a handler of the endpoint. Inside a
  handler nothing changes.
- **How to detect it**: a search for `WSBroadcast(` and `WSClients(` in the service.
- **Before**: `WSBroadcast` returned 0 and sent nothing, and `WSClients` returned an empty list.
- **After**: the message goes to the connected clients, and the list holds them.
- **Data or deployment steps**: none. A service that adds an endpoint to `EndPoints` itself gets the shared set at the
  start of the API: take the copy after the start. Remove a way around the fault, or a client gets the message twice.

### `api` getters return the error of a missing mandatory parameter (BUG-177, behaviour)

- **What changed**: `GetParameterValueAsString`, `GetParameterValueAsNullableString`, `GetParameterValueAsNullableInt64`
  and `GetParameterValueAsBool` with a default return an error when a mandatory parameter has no value. The other getters
  did so before. The messages `PARAMETER_DEFAULT_VALUE_IS_NOT_STRING` and `PARAMETER_DEFAULT_VALUE_IS_NOT_NULLABLE_INT64`
  show the default that was given.
- **Who is affected**: a service that makes entries in `ParameterValues` itself, for example with
  `NewAPIEndPointRequestParameter`. In a normal request dxlib refuses the missing value before the handler runs.
- **How to detect it**: a search for `NewAPIEndPointRequestParameter(` and `ParameterValues[` in the service.
- **Before**: the caller got 422, the error was nil, and the handler went on with an empty value or with the default.
- **After**: the caller gets 422 and the handler gets the error. A default is for an optional parameter only.
- **Data or deployment steps**: none.

### `api` answers 500 when JSON cannot hold the answer (BUG-178, behaviour)

- **What changed**: `WriteResponseAsJSON` answers 500 with the reason `INTERNAL_SERVER_ERROR` when its body cannot be
  written as JSON, whatever status the service gave. The log has an error in place of a warning. The cause is in the
  answer unless the API sets `omit-server-error-cause`.
- **Who is affected**: a service whose answer can hold NaN, an infinity or another value that JSON does not have, for
  example an average of zero rows.
- **How to detect it**: a search for `ERROR_AT_MARSHAL_JSON` in the log.
- **Before**: an empty 200. After a refusal by a middleware the handler ran.
- **After**: a 500 with the reason, and the handler does not run after a refusal.
- **Data or deployment steps**: none. What the handler saved before its answer failed stays saved, so a client that
  repeats the request after the 500 can save it twice. Correct the value in the service.

### `api` traces and counts a panicked request with status 500 (BUG-179, behaviour)

- **What changed**: after a panic in a handler or a middleware, the `route_end` line of the execution trace, the trace and
  the metrics `http.server.request.count` and `http.server.request.duration` have the status that the caller got, 500.
  The `route_end` line has the text of the panic, and the trace is marked as failed.
- **Who is affected**: a service whose monitor or report counts requests by status.
- **How to detect it**: a search for `http.status_code` 0 in the metrics, or for `route_end` with status 0 in the log.
- **Before**: status 0 and no error. The panic was in the log as `PANIC_RECOVERED` only.
- **After**: status 500 and the error. `PANIC_RECOVERED` is in the log as before.
- **Data or deployment steps**: none. The number of 500 answers in a monitor can go up; check the limits of its alarms.

### `api` logs the errors of the audit hooks and of a shutdown (BUG-180, new log lines)

- **What changed**: an error that an audit hook returns is logged as an error: `AUDIT_LOG_START_ERROR`,
  `AUDIT_LOG_USER_IDENTIFIED_ERROR` or `AUDIT_LOG_END_ERROR`, with the method, the endpoint and the reason. A failed
  shutdown of an API is logged as the warning `API_SHUTDOWN_NOT_COMPLETE`, with the API, its address and the reason.
- **Who is affected**: a service with an audit hook that can fail, and a service that stops while requests still run.
- **How to detect it**: a search for these four names in the log.
- **Before**: no line in the log.
- **After**: one line for each error. The request goes on, and `StopAll` returns no error for a failed shutdown, as before.
- **Data or deployment steps**: none. An alarm on error lines can find failures that were there before.

### `api` deletes the temporary files of an upload (BUG-181, behaviour)

- **What changed**: the temporary files of a multipart request are deleted when the request ends, also when the handler
  got a copy of the request. A failed delete is logged as `MULTIPART_TEMPORARY_FILES_NOT_DELETED`.
- **Who is affected**: a service that takes uploads of more than 10 MiB with OpenTelemetry or New Relic on, or with an
  `OuterMiddleware` that hands on a copy of the request.
- **How to detect it**: files with a name that starts with `multipart-` in the temp folder of the server.
- **Before**: each such upload left its files on the disk.
- **After**: the files are gone after the request. A goroutine that opens the file after the handler returned gets an
  error; open the file before, or copy it.
- **Data or deployment steps**: delete the old `multipart-*` files in the temp folder one time, while the service is
  stopped. They can hold private data.

### `api` keeps the digits of a number in a `map-string-string` parameter (BUG-182, behaviour)

- **What changed**: a JSON number in a parameter of the type `map-string-string` becomes a text without an exponent.
  Texts, `true` and `false` stay as they are.
- **Who is affected**: a service with such a parameter whose clients send numbers without quotation marks, from 1000000
  up or between -0.0001 and 0.0001.
- **How to detect it**: a search for texts such as `1.2345678e+07` in what the service saved from the parameter.
- **Before**: 12345678 became `1.2345678e+07`.
- **After**: 12345678 becomes `12345678`.
- **Data or deployment steps**: correct the saved texts with an exponent, if there are any. A number above
  9007199254740991 is rounded when the JSON is read, before and after this change: a client sends it as a text.

### `api` can wait for running requests at a stop (BUG-183, new setting)

- **What changed**: an API with `shutdown-timeout-sec` in its configuration, or with `DXAPI.ShutdownTimeoutSec` set,
  waits this number of seconds at most for the requests that still run. New requests are refused at once. The APIs of a
  service stop at the same time. When the time is over, the warning `API_SHUTDOWN_NOT_COMPLETE` names the API.
  A value in the configuration that is not a whole number, or that is below 0, stops the start with `API_CONFIG_ERROR`.
- **Who is affected**: only a service that sets it. Without the setting, or with 0, a stop signal does not wait, as before.
- **How to detect it**: a search for `API_SHUTDOWN_NOT_COMPLETE` in the log of a stop: requests were cut.
- **Before**: a stop signal cut each request that still ran.
- **After**: with the setting, a request that ends in time is completed. The databases and Redis close after the wait.
- **Data or deployment steps**: set it below the time after which the host kills the process. Podman and Docker kill a
  container 10 seconds after the stop signal when nothing else is set, so 8 fits when OpenTelemetry is off. With
  OpenTelemetry on, its stop comes after the wait and can take 5 seconds more ("A stop waits for a trace collector that
  does not answer" below): set 4, or give the container more time, for example `--stop-timeout 20` with 8. When the host
  kills the process earlier, the last traces and metrics are lost, and `secure_memory` does not destroy its keys. A
  WebSocket connection is not waited for.

### `databases/models` reads each value under its own name (BUG-184, behaviour)

- **What changed**: fields of a `ModelDBTable` with the same `Order` are used in the order of their names. Before, their
  order was random at each call.
- **Who is affected**: a service that calls `SelectOne` or `SelectMany` of a `ModelDBTable` with two fields of the same
  `Order`, for example when `Order` is not set. The reads of the packages `tables` and `databases` take the names from
  the result of the database and are not affected.
- **How to detect it**: a search for `ModelDBField{` without `Order`, and for calls of the two functions.
- **Before**: a value could be under the name of another column, with no error.
- **After**: each value is under its own name. `CreateDDL` writes these columns in the order of their names.
- **Data or deployment steps**: check data that a service saved from such a read. An existing table needs no change.

### The error of a failed SELECT hides the searched values (BUG-185, behaviour)

- **What changed**: when the database refuses a SELECT, the error is a `*db.DBOperationError` with the operation
  `SELECT`, the table and the masked WHERE and HAVING. The statement and the reason of the database follow. The error of
  `RawCount` holds the statement and the names of the arguments.
- **Who is affected**: a service that reads the text of such an error, or that looks for a `DBOperationError` to find a
  failed write: a failed read is one now too. Its `Operation` tells them apart.
- **How to detect it**: a search for `failed to execute SELECT` and `error executing count query` in the code and in the
  rules of a log monitor, and for `DBOperationError` in the code.
- **Before**: `failed to execute SELECT query=... value=map[email:ani@example.com token:...]: DB_QUERY_ERROR sql=...`
- **After**: `DB_SELECT_ERROR table=... data=where={email=ani@example.com, token=***MASKED***}: DB_QUERY_ERROR sql=...` in
  the log. The answer of the API shows no value. As for an UPDATE, a value whose name is not sensitive stays in the log.
- **Data or deployment steps**: an old log can hold session tokens and personal data from failed reads: keep it closed or
  delete it.

### A delete with no condition is refused (BUG-186, behaviour)

- **What changed**: a delete builder with no condition gives the error `DELETE without WHERE clause is not allowed:
  table=...`, and nothing is sent. `ModelDBTable.Delete` with an empty `where` gives the same error.
- **Who is affected**: a service that calls `DeleteWithBuilder`, `TxDeleteWithBuilder` or their `Auto` forms of a table, or
  `DeleteWithDeleteQueryBuilder2` or `TxDeleteWithDeleteQueryBuilder2`, with a builder that can have no condition.
- **How to detect it**: a search for `NewTableDeleteQueryBuilder` and `NewDeleteQueryBuilder`; look for a condition that is
  added only in an `if`, and for a table that is emptied on purpose.
- **Before**: `DELETE FROM orders`: every row was deleted, with no error.
- **After**: the error. To empty a table on purpose, add a condition that is always true: `And("1=1")`.
- **Data or deployment steps**: none.

### `VaultMapString` refuses a key that is not in Vault (BUG-187, behaviour)

- **What changed**: the name after the prefix (letters, digits, underscores) must be a key at the configured path. If it is
  not, the call gives `vault key <name> not found at path <path>` and no text.
- **Who is affected**: a service that calls `VaultMapString` with a name that is not in Vault, with letters, digits or an
  underscore directly behind a key (`VAULT:DB2` with the key `DB`), or with a text that has the prefix for another
  reason (`http://VAULT:8200`).
- **How to detect it**: a search for `VaultMapString`; compare the names in the texts with the keys in Vault.
- **Before**: `VAULT:REDIS_PASS` stayed as it is; `VAULT:DB_PASS` became the value of `DB` and `_PASS`.
- **After**: the error for both. A placeholder before `:`, `/`, `@`, `.`, `-` or a space works as before, and so does a text with
  more than one placeholder. The prefix with no name behind it stays in the text.
- **Limit**: a missing key with `-` or `.` in its name is not always found. With the key `DB` and no `DB-MAIN`,
  `VAULT:DB-MAIN` still gives the value of `DB` with `-MAIN` behind it, and no error: the text can also mean the key `DB`
  before `-MAIN`. Check each such name by hand.
- **Data or deployment steps**: correct the names, or add the keys to Vault, before the upgrade. When `VAULT:<key>_...` was
  used in this way, the value of `<key>` went to the server that the text was for: change that secret if needed.

### The scheme of the OTLP endpoint decides on TLS (OpenTelemetry v1.48.0, behaviour, security)

- **What changed**: with OpenTelemetry on, an `http://` or `https://` scheme in the endpoint variable decides whether the
  exporters use TLS. Before, an `_INSECURE` variable won over the scheme. The endpoint variables are
  `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` and `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`. The
  scheme of the endpoint that is used for a signal wins over the general and over the own `_INSECURE` variable of that
  signal, for example over `OTEL_EXPORTER_OTLP_TRACES_INSECURE` when only `OTEL_EXPORTER_OTLP_ENDPOINT` is set.

  | Endpoint | `_INSECURE` | Before | Now |
  |---|---|---|---|
  | `https://` | `true` | plain text | TLS |
  | `http://` | `false` | TLS | plain text |
  | `https://` | `false` or not set | TLS | TLS |
  | `http://` | `true` or not set | plain text | plain text |

- **Who is affected**: a service that sets an endpoint and an `_INSECURE` variable that say the opposite of each other.
  Not affected: a service that sets no `_INSECURE` variable; a program without OpenTelemetry.
- **How to detect it**: look for `OTEL_EXPORTER_OTLP_INSECURE`, `OTEL_EXPORTER_OTLP_TRACES_INSECURE` and
  `OTEL_EXPORTER_OTLP_METRICS_INSECURE` in the environment of each service, and compare each with the scheme of the
  endpoint that the signal uses, its own or the general one. After the update, traces and metrics that stop arriving at a collector without TLS are the sign of the first
  row of the table. The second row gives no error when the collector takes plain text.
- **Before**: `OTEL_EXPORTER_OTLP_ENDPOINT=https://collector:4318` with `OTEL_EXPORTER_OTLP_INSECURE=true` for a
  collector without TLS.
- **After**: `OTEL_EXPORTER_OTLP_ENDPOINT=http://collector:4318`, and no `_INSECURE` variable. For a collector with TLS,
  `https://`.
- **Data or deployment steps**: correct the scheme in the environment before the update. No stored data changes.

### A stop waits for a trace collector that does not answer (OpenTelemetry v1.48.0, behaviour)

- **What changed**: the trace exporter tries again after a refused connection, a reset or an EOF, until its timeout
  (`OTEL_EXPORTER_OTLP_TIMEOUT`, 10 seconds by default). Before, it gave up at once. `ShutdownOpenTelemetry` ends it after
  5 seconds. The metrics are sent at the same time and do not wait for the traces (BUG-231 below).
- **Who is affected**: a service with OpenTelemetry on that stops while a span waits and nothing listens at the address of
  the trace collector. Not affected: a service whose collector answers; a program without OpenTelemetry.
- **How to detect it**: a stop that takes about 5 seconds longer, with the log line `OTel tracer provider shutdown error:
  context deadline exceeded`.
- **Before**: a stop with the collector down ended in some milliseconds.
- **After**: the same stop takes up to 5 seconds. A shorter `OTEL_EXPORTER_OTLP_TRACES_TIMEOUT`, for example `2000`
  (milliseconds), makes the stop shorter; it also limits each export while the service runs.
- **Data or deployment steps**: give the service at least 5 seconds more between the stop signal and the kill, or set the
  shorter timeout. These seconds come after those of `shutdown-timeout-sec` (BUG-183).

### A stop sends traces and metrics at the same time (BUG-231, behaviour)

- **What changed**: `ShutdownOpenTelemetry` stops traces and metrics at the same time. Before, it stopped the traces first,
  and the metrics got only what was left of the 5 seconds. The limit stays 5 seconds for both together.
- **Who is affected**: a service with OpenTelemetry on that stops while its trace collector does not answer, or answers
  with an error after which the exporter tries again, for example 503. Not affected: a program without OpenTelemetry.
- **How to detect it**: in the log of a stop before the update, `OTel meter provider shutdown error: context deadline
  exceeded` after the same error of the tracer provider: the last metrics were lost.
- **Before**: the metrics since the last regular export were lost.
- **After**: they arrive when the metric collector answers.
- **Data or deployment steps**: none.

### `OTEL_GO_X_CARDINALITY_LIMIT` has no effect (OpenTelemetry v1.48.0, behaviour)

- **What changed**: OpenTelemetry v1.48.0 does not read this variable any more. The default limit, 2000 attribute sets for
  each instrument, is then in use. dxlib has no setting for another limit.
- **Who is affected**: a service with OpenTelemetry on that sets the variable.
- **How to detect it**: look for `OTEL_GO_X_CARDINALITY_LIMIT` in the environment of each service.
- **Before**: `OTEL_GO_X_CARDINALITY_LIMIT=5000` allowed 5000 attribute sets.
- **After**: attribute sets above the limit are counted together in one set with `otel.metric.overflow=true`.
- **Data or deployment steps**: remove the variable. No stored data changes.

### `api.RedactErrorText` masks the whole password of a URL (BUG-233, behaviour, security)

- **What changed**: in a URL, the text from the `:` after the user to the last `@` before a white space is
  `***REDACTED***`. Before, the mask ended at the first `@`, and there was none for a password with a `/`, for an empty user
  name or for a user name with an `@`. A URL with a double quote right before it, as in JSON, is masked up to the last
  `@` before its closing quote, and the text after that quote stays. In the error of Go for a URL that does not parse,
  all the text after the first `:` is masked, with or without an `@`, and the reason has no part of the URL.
- **What stays**: the rest of a password after a white space, when no double quotes are around the URL; the rest after
  a double quote that nobody escaped, when the URL is in double quotes too and a white space or one of
  `, ; : . ) ] } " \` follows that quote (`"http://ana:h",un@host"`), and the whole password when such a quote is in
  the user name (`"http://an",a:hunter2@host"`), which was masked before; a password after a user name with a `/` that
  is not escaped (`http://an/a:hunter2@host`), or, with no double quotes around the URL, after a user name with a white
  space; a part that the network code took for a port or a host and names without the URL (`dial tcp 10.0.0.5:12`);
  and, in the error of an outbound call (`HTTPClientDo` and the functions on it), the part before a `#` or a `?` in a
  password such as `1/34#er`, when the URL still has a host.
- **Who is affected**: a client, a test or an alert that reads the `cause`, `error` or `reason_message` of an error answer
  of `api` with a URL in it, and code that calls `api.RedactErrorText`. Not affected: the log lines that `api` writes,
  and, outside the error of a URL that does not parse, a URL with no `@` before the next white space, or before its
  closing quote when a double quote is right before the URL.
- **How to detect it**: `grep -rn 'RedactErrorText' --include='*.go' .` in the consumer, and a search in its tests and
  alerts for `invalid port`, `invalid URL escape` and `***REDACTED***@`.
- **Before**: `http://ana:***REDACTED***@ter2@host` for the password `hun@ter2`, and
  `parse "http://ana:hun/ter2@host": invalid port ":hun" after host` for the password `hun/ter2`.
- **After**: `http://ana:***REDACTED***@host`, and `parse "http://ana:***REDACTED***": invalid port after host`. A URL with a
  port and an `@` before the next white space is masked too: `http://host:8080/users/bob@example.com` and
  `http://host:8080/x,mail=bob@example.com` are `http://host:***REDACTED***@example.com`. The error for
  `http://host:8080/%zz` is `parse "http://host:***REDACTED***": invalid URL escape`; the log line of the error keeps
  the whole text.
- **Data or deployment steps**: change a password of this form when an error answer with it left the service, or was
  stored. Write a special character in a URL as its percent code, for example `/` as `%2F`.

### An update with validation needs an `is_deleted` that is a bool or a number (BUG-234, behaviour, security)

- **What changed**: `DXTable.DoUpdateWithValidation`, and with it `RequestEditWithValidation` and
  `RequestEditByUidWithValidation`, reads `is_deleted` of the row as a bool or a number. Each number but 0 is a deleted
  row and gives 404 `RECORD_NOT_FOUND`. A text or bytes stop the update with an error. Before, each value that is not a
  Go `bool` counted as not deleted. The statement that reads the row has the condition `is_deleted = false`, before and
  after, so a deleted row, and a row with NULL in the column, gives 404 as before.
- **Who is affected**: a service that calls one of the three for a `DXTable` whose `is_deleted` column is a text (for
  example `CHAR(1)`), a `DECIMAL` of MariaDB or SQL Server, or a `BIT(1)` of MariaDB. Not affected: the types
  that the library makes, `BOOLEAN` on PostgreSQL and MariaDB, `BIT` on SQL Server and `NUMBER(1)` on Oracle; `DoUpdate`
  and `RequestEdit`; `DXRawTable` and `DXTableAuditOnly`.
- **How to detect it**: `grep -rnE 'DoUpdateWithValidation|RequestEdit(ByUid)?WithValidation' --include='*.go' .` in the
  consumer, then look at the type of `is_deleted` of those tables. At run time: a 500 whose error is
  `VALUE_IS_NOT_A_BOOL_OR_A_NUMBER:TABLE=<table>:FIELD=is_deleted:TYPE=<Go type>`.
- **Before**: `is_deleted BIT(1) NOT NULL DEFAULT 0` on MariaDB: the update worked, without the second check.
- **After**: `is_deleted BOOLEAN NOT NULL DEFAULT 0`.
- **Data or deployment steps**: change the type of such a column to the one that the library makes, before the new
  version is deployed. None for the other tables.

### `NotDeleted` of the query builders compares with 0 on Oracle (BUG-235, behaviour)

- **What changed**: `NotDeleted` of `TableSelectQueryBuilder`, `TableUpdateQueryBuilder` and `TableDeleteQueryBuilder` writes
  `is_deleted = 0` for Oracle. The other engines do not change.
- **Who is affected**: a service on Oracle that calls `NotDeleted`, and a test that compares the text of its condition. The
  selects of `DXTable` do not call it.
- **How to detect it**: `grep -rn 'NotDeleted()' --include='*.go' .` in the consumer. At run time, on Oracle 21c: `ORA-00904:
  "FALSE": invalid identifier`.
- **Before**: `is_deleted = false`.
- **After**: `is_deleted = 0`. Oracle 23.26 gives the same rows as before, for a `NUMBER(1)` and for a `BOOLEAN`.
- **Data or deployment steps**: none.

### Every filter operator refuses a column that no list names (BUG-188, behaviour)

- **What changed**: in `filter_key_values`, the operators `gt`, `gte`, `lt`, `lte`, `between`, `like_any`, `is_null`, `not_null`,
  `not_empty` and `not_null_and_not_empty` check the column as `eq`, `ne`, `in`, `not_in`, `like` and `ilike` do. The column must be in
  `SearchTextFieldNames`, `OrderByFieldNames` or `FilterableFieldNames`, or be the name of an encrypted column.
- **Who is affected**: a table with no `FilterableFieldNames` that gets one of these operators on a column that is in no list. A
  table with `FilterableFieldNames` sees no change.
- **How to detect it**: look for tables made with `nil` or an empty list as `filterableFields`, and for the filters that their
  callers send. After the upgrade, the error `SHOULD_NOT_HAPPEN:INVALID_FIELD_NAME_IN_TABLE:<table>:<column>`.
- **Before**: `{"password_hash": {"op": "gt", "value": "a"}}` gave the rows, so a caller could find out the value.
- **After**: the error, and no query. For a column that callers may filter on, add its name to `FilterableFieldNames`. A list
  that is not empty is the full list: also add the other columns that callers filter on.
- **Data or deployment steps**: none.

### `FilterSensitiveData` masks in maps and lists of every type (BUG-189, behaviour)

- **What changed**: the masked copy of a configuration, and so the start-up log, masks a password, token or key in every map and
  list. Before, only in `map[string]any` and `[]any`.
- **Who is affected**: a service that has a secret in a typed map of its own code (`map[string]string`, `[]map[string]any`), or
  in a YAML map with a key that is not text. And a caller of `FilterSensitiveData` that reads such an entry with a type check.
- **How to detect it**: a search for `FilterSensitiveData`; a look at the configuration in an old start-up log.
- **Before**: the entry had its own type and its secret. `result["upstream"].(map[string]string)` worked.
- **After**: the entry is a `map[string]any` (a list of maps or lists is a `[]any`) with `***REDACTED***` for the secret. A list
  of plain values keeps its type.
- **Data or deployment steps**: when an old log holds a secret, change that secret and delete the log.

### `NewIfNotExistConfiguration` keeps the sensitive names of each caller (BUG-190, behaviour)

- **What changed**: when the configuration exists already, the names in `sensitiveDataKey` are added to its `SensitiveDataKey`.
- **Who is affected**: a service in which two callers add to one configuration, and the second one gives `sensitiveDataKey`.
- **How to detect it**: a search for `NewIfNotExistConfiguration` with the same `nameId` in more than one place.
- **Before**: the values of the second caller were in the start-up log.
- **After**: they are masked as `***REDACTED***`. No other output changes.
- **Data or deployment steps**: when an old log holds such a value, change that secret and delete the log.

### One pool after a lost connection (BUG-191, behaviour)

- **What changed**: `DXDatabase.Connect` opens and pings the new pool first. When it answers, it replaces the old pool, which is
  closed in the background when its last connection is back. When it does not, the old pool stays. Callers that arrive
  while an attempt runs wait for it and get its result. `Disconnect` closes the pool also when `Connected` is false.
  `db.IsConnectionError` is true for the errors of a closed pool.
- **Who is affected**: every service that uses `databases`, when a connection check fails. Most of all code that keeps
  `d.Connection` or `d.PgxPool` in a variable of its own, and code that reads `d.Connection == nil` after a failed `Connect`.
- **How to detect it**: a search for `.Connection` and `.PgxPool` of a `DXDatabase`, and for `OnCannotConnect`.
- **Before**: a pool in a variable worked after a reconnect, because nothing closed it. After a failed reconnect, `Connection`
  and `PgxPool` were nil.
- **After**: a pool in a variable gives `sql: database is closed` or `closed pool` after a reconnect: read the field at each
  use. After a failed reconnect the fields hold the old pool; the first `Connect` that fails leaves them nil, as before.
  `OnCannotConnect` can still call `Connect`.
- **Data or deployment steps**: none.

### The metric handles of `otel` exist from the start (BUG-192, behaviour)

- **What changed**: `otel.HTTPRequestDuration`, `DBQueryDuration` and the other handles are set when the program starts, not only by
  `InitMetrics`.
- **Who is affected**: a program with `OTEL_EXPORTER_OTLP_ENDPOINT` set that does not call `SetupOpenTelemetry`. And code that
  compares a handle with nil to know if the setup was done.
- **How to detect it**: a search for `otel.` handles compared with `nil`.
- **Before**: a nil pointer panic at the first query, Redis operation or HTTP call.
- **After**: the call works, and its metrics go nowhere until a meter provider is set. `SetupOpenTelemetry` works as before.
- **Data or deployment steps**: none.

### An empty list gives no rows (BUG-193, behaviour)

- **What changed**: `TableSelectQueryBuilder.InInt64`, `InStrings`, `ArrayContainsAnyInt64`, `ConditionGroup.InInt64`, `InStrings`,
  `OrInStrings` and the operator `in` of `filter_key_values` add `1=0` for an empty list. The methods of the table builder also
  check the column name then.
- **Who is affected**: a service that calls one of these with a list that can be empty, or that gives such a list to
  `ProcessFilterKeyValues` with the operator `in` (`[]any`, `[]string`, `[]int64` or `[]float64`), and a page that sends
  `{"op": "in", "value": []}` to mean "all".
- **How to detect it**: a search for these names; for each call, whether the list can be empty and what must happen then.
- **Before**: `InInt64("branch_id", nil)` gave the rows of every branch.
- **After**: no rows. To mean "all", leave the call out. In `filter_key_values`, a plain `{"branch_id": []}` still means no filter,
  and `not_in` with an empty list excludes nothing.
- **Data or deployment steps**: none. A service that limited rows by such a list may have shown too many: check it.

### `not_in` accepts the list of a request (BUG-194, BUG-230, behaviour)

- **What changed**: `NotIn` and the operator `not_in` of `filter_key_values` accept the lists that `in` accepts: a `[]any`
  with only texts, only whole numbers or only booleans, and a `[]float64` with whole numbers.
- **Who is affected**: a caller that sends `not_in`: it got an error for every list.
- **How to detect it**: `NOT_IN_REQUIRES_INT64_OR_STRING_ARRAY` in the log.
- **Before**: `{"status": {"op": "not_in", "value": ["draft"]}}` gave that error.
- **After**: the rows with another status. A mixed list, a null and a fraction still give the error, now with the reason:
  `NOT_IN_REQUIRES_INT64_OR_STRING_ARRAY:field status: list item 1 is a null; allowed: ...`. The position counts from 0. As in SQL,
  a row whose column is null does not come back.
- **Data or deployment steps**: none.

### A filter list with a value that cannot be asked for is refused (BUG-195, behaviour)

- **What changed**: a list in `filter_key_values`, plain or with the operator `in`, must hold only texts, or only whole numbers from
  -(2^53 - 1) to 2^53 - 1. A list of booleans works as before. The filter of an array column refuses a fraction and a number
  outside that range, in a list and as a single value.
- **Who is affected**: a caller that sends a list with a fraction, a larger number, a null, an object, a list, or values of
  different kinds. A list of prices, for example `[1.5, 2.5]`, is refused. A single value on a column that is not an array works
  as before, also a fraction.
- **How to detect it**: `FILTER_VALUE_NOT_SUPPORTED` or `ARRAY_FILTER_VALUE_NOT_WHOLE` in the log.
- **Before**: `{"size": [1, 2.5]}` gave the rows with size 1 and 2; `{"code": ["a", 5]}` gave the rows with code `a`.
- **After**: `FILTER_VALUE_NOT_SUPPORTED:field size: list item 1 is a number that is not whole, or is past 2^53-1; allowed: ...`. The
  position counts from 0.
- **Data or deployment steps**: none.

### An edit with validation answers the row of the view (BUG-196, behaviour)

- **What changed**: `DXTable.DoUpdateWithValidation`, `RequestEditWithValidation` and `RequestEditByUidWithValidation` read the row of
  the answer from the view of the table, not from the table.
- **Who is affected**: a service that uses one of them on a `DXTable` whose `ListViewNameId` is a view.
- **How to detect it**: a page that reads a column of this answer that the view does not have.
- **Before**: every column of the table was in the answer, also one that the view leaves out.
- **After**: the columns of the view, as for `RequestRead` and `DoUpdate`. The view must hold the edited row: without it, the
  edit is saved and the answer is an error, as for `DoUpdate`.
- **Data or deployment steps**: a page that needs such a column: add it to the view. When a table holds a secret column,
  callers of these endpoints may have seen it.

### A select with encrypted columns refuses a join text that it cannot read in full (BUG-197, behaviour)

- **What changed**: on a table with encrypted columns, a join text must consist of parts of the form `<INNER|LEFT|RIGHT|FULL> JOIN
  <table> [AS] [<alias>] ON <field> = <field>`. Any other text in it is refused. So is a join that is not nil, a string or
  `[]builder.JoinDef`.
- **Who is affected**: a service that gives a `joinSQLPart` with more than that to a select with encryption: `AND`, `OR`, `WHERE`,
  `LEFT OUTER JOIN`, or a `JOIN` with no type behind a known join. A table with no encrypted column is not affected.
- **How to detect it**: `INVALID_JOIN_SYNTAX` or `JOIN_TYPE_NOT_SUPPORTED` in the log.
- **Before**: `INNER JOIN b ON w.b_id = b.id AND b.owner_id = 5` ran with no `b.owner_id = 5`, and gave the rows of every owner.
- **After**: the error `INVALID_JOIN_SYNTAX`; nothing is read.
- **Data or deployment steps**: move the condition to a view, or to the where of the select. Such a select may have shown too
  many rows: check it.

### A create, and an edit with validation, encrypt the declared columns (BUG-198, behaviour, stored data)

- **What changed**: `DoInsert`, `DoCreate`, `DoCreateReturnId`, `DoCreateReturnUid`, `DoCreateWithValidation`,
  `DoCreateReturnUidWithValidation` and `DoUpdateWithValidation`, and the request handlers over them, write a value of
  `EncryptionColumnDefs` encrypted to its `FieldName`, with its hash when one is declared.
- **Who is affected**: a service with a table that has `EncryptionColumnDefs` and uses one of them. A table with only
  `EncryptionKeyDefs`, and data with no value for an encrypted column, are written as before.
- **How to detect it**: `grep -rn 'EncryptionColumnDefs'` in the service, then look for these functions on those tables.
- **Before**: the value went as plain text to a column with the name `DataFieldName`.
- **After**: the value is encrypted, in a transaction, and `DataFieldName` is not written. The key must be in secure memory.
  The value is removed from the `data` map of the caller, as in `DoUpdate`.
- **Data or deployment steps**: look for rows with a plain value, in the column `DataFieldName` or, when both names are the
  same, in the encrypted column. The library does not change stored rows: encrypt them in the service. A plain column that is
  `NOT NULL` with no default must accept a null, or be dropped, before the upgrade. When the column is in
  `ValidationUniqueFieldNameGroups`, do the steps of BUG-228 below too.

### The masking walks structs, pointers and raw JSON (BUG-199, behaviour)

- **What changed**: `utils.MaskForLog` and `utils.MaskForAnswer` read a struct, a pointer, a `json.RawMessage`, a map with keys that
  are not strings and a type with its own `MarshalJSON` as the JSON it is written as, and mask each field by its name there.
  `utils/json` `PrettyPrint` prints nothing on an error, and the error of `GetBool` holds no value.
- **Who is affected**: a service that gives such values to the two functions, and code that reads the text of these errors.
- **How to detect it**: `grep -rn 'MaskForLog(\|MaskForAnswer('`; look for a type assertion to a struct or a pointer on the result.
- **Before**: `MaskForLog(utils.JSON{"account": Account{Password: "x"}})` gave the struct back with the password in it.
- **After**: `account` is a map with `password` as `***REDACTED***`. A value that cannot be written as JSON is `********`. A time, a
  number and a text keep their type. The debug override still gives the value as it is.
- **Data or deployment steps**: such a service may have secrets in its old logs: check them.

### An empty encryption key or hash salt is refused (BUG-200, behaviour, security)

- **What changed**: `databases.DXDatabaseTx.TxSetSessionKey` and `TxSetSessionKeyFromSecureMemory` return the error
  `TX_SET_SESSION_KEY_VALUE_IS_EMPTY:<session key>` when the configuration or the secure memory holds an empty value.
- **Who is affected**: a service with encrypted columns, or with `EncryptionKeyDefs`, whose key or salt is empty. Each read and
  write of such a table that sets the key gives the error.
- **How to detect it**: the warning `TxSetSessionKey: resolved value is EMPTY for session key` in the logs of the old version.
- **Before**: the warning, then the statement ran with an empty key.
- **After**: the error, and the statement does not run. An empty value given with `ModelDBKeySourceRaw` is still set, so a
  caller can clear a setting.
- **Data or deployment steps**: when the old logs have the warning, decrypt the rows that were written with the empty key with the
  old version, and encrypt them again with a real key, before the upgrade. A hash made with an empty salt must be made again
  with a real salt, or the salt must be taken out of the column definition.

### An envelope with a time in the future is refused (BUG-201, behaviour, security)

- **What changed**: `utils/crypto/datablock.UnpackLVPayload` returns the error `TIME_IN_THE_FUTURE` when the time of the envelope is more
  than `PayloadUnpackTTL` ahead of the clock of the reader.
- **Who is affected**: a service that opens envelopes from devices whose clock is more than five minutes ahead.
- **How to detect it**: `TIME_IN_THE_FUTURE` in the log or in an answer. The error gives the time of the envelope.
- **Before**: an envelope dated a year ahead was opened, and stayed valid until that date and five minutes after it.
- **After**: the clock of the peer can be up to `PayloadUnpackTTL` behind, as before, or ahead.
- **Data or deployment steps**: none for the service. A user with such a clock must correct it. A service that needs a wider
  limit sets `PayloadUnpackTTL`, which then holds in both directions.

### A select with the text FOR UPDATE locks the rows (BUG-202, behaviour)

- **What changed**: a `forUpdatePart` with the text `FOR UPDATE` (any case and spaces) locks the rows, as `true` does. A value that is
  not `nil`, a bool, `""` or that text is the error `FOR_UPDATE_NOT_SUPPORTED`, and nothing is read.
- **Who is affected**: a service that gives a text to `Select`, `SelectOne`, `ShouldSelectOne` or their `Tx` forms on a table with no
  encrypted columns.
- **How to detect it**: `grep -rni '"for update\|"for share' --include='*.go'`.
- **Before**: the statement had no `for update`, so two transactions could work on the same row at the same time.
- **After**: the second transaction waits for the first one. `TxSelectOne` and `TxShouldSelectOne` read the table, not the view, when
  a lock is asked for, as before. `TxSelect` reads the view: PostgreSQL refuses a lock on a view with an outer join.
- **Data or deployment steps**: a call of `TxSelect` with a lock on such a view: lock the rows of the table first, one by one or
  with a statement of its own. `FOR SHARE`, `SKIP LOCKED` and `NOWAIT`: write the statement in the service.

### A write that the database refuses answers 409 or 422, not 500 (BUG-204, behaviour)

- **What changed**: `DoInsert`, `DoCreateWithValidation`, `DoUpdate` and `DoUpdateWithValidation` of `DXRawTable`, `DXTable` and
  `DXTableAuditOnly`, `DXTable.DoCreateReturnUidWithValidation`, `DXRawTable.DoDelete`, `RequestHardDelete` and
  `RequestHardDeleteByUid` return `*tables.ErrInsertRefused` for a duplicate key and for a foreign-key, check or not-null violation.
- **Who is affected**: a client that reads status 500 in these cases, and an alarm that counts them as server faults.
- **How to detect it**: `ERROR_DB_DUPLICATE_KEY` or `ERROR_DB_CONSTRAINT_VIOLATION` in the answers of an edit or a hard delete.
- **Before**: status 500 with an `error_log_ref`.
- **After**: status 409 with the reason `ERROR_DB_DUPLICATE_KEY`, or 422 with `ERROR_DB_CONSTRAINT_VIOLATION`. The table and the
  message of the database go to the log at level Warn. `UNIQUE_FIELD_VIOLATION` and its fields do not change. Code that calls these
  functions still finds the error of the database with `errors.As`.
- **Data or deployment steps**: none.

### An edit or a delete of a missing row answers 404, not 500 (BUG-205, behaviour)

- **What changed**: `DoUpdate`, `DoUpdateWithValidation`, `RequestHardDelete` and `RequestHardDeleteByUid` of `DXRawTable` and
  `DXTableAuditOnly`, `DXRawTable.DoDelete` and `DXTableAuditOnly.RequestEditByUid` write the answer 404 for a row that is not there,
  and return the error `RECORD_NOT_FOUND:<id or uid>`. The request handlers that call them do the same.
- **Who is affected**: a client that reads status 500 in this case, and code that looks for the text
  `ROW_SHOULD_EXIST_BUT_NOT_FOUND` in the error of these functions. `DXTable` does not change.
- **How to detect it**: `grep -rn 'ROW_SHOULD_EXIST_BUT_NOT_FOUND' --include='*.go'`.
- **Before**: the error `ROW_SHOULD_EXIST_BUT_NOT_FOUND:<table>`, and status 500 with an `error_log_ref`.
- **After**: status 404, as a read of the same row answers. `ShouldGetById` and the like still return their error.
- **Data or deployment steps**: none.

### A list request with a wrong filter or sort order answers 422, not 500 (BUG-206, behaviour)

- **What changed**: `RequestSearchPagingList` and `RequestSearchPagingDownload` of `DXRawTable`, `DXTable` and `DXTableAuditOnly`,
  `DoRequestSearchPagingList`, `DoRequestSearchPagingDownload` and `DoApplyRequestSearchFilter` return an `*api.DXAPIError` when the
  table refuses `filter_key_values`, `search_columns` or `order_by`.
- **Who is affected**: a client that reads status 500 in this case, an alarm that counts it as a server fault, and code that
  compares the text of the error.
- **How to detect it**: `LIST_REQUEST_NOT_ACCEPTED` in an answer or in the log.
- **Before**: status 500 with an `error_log_ref`, and a log line at Error.
- **After**: status 422 with the reason `LIST_REQUEST_NOT_ACCEPTED`, the parameter and the cause, and a log line at Warn. The answer has
  the cause also in an API with `OmitServerErrorCause`, which covers 5xx only; it names the field or value of the request, never the
  table. `ProcessFilterKeyValues` returns the same error as before, and a wrong table definition stays 500.
- **Data or deployment steps**: none.

### The unique check finds an encrypted value by its hash (BUG-228, behaviour, security)

- **What changed**: `TxCheckValidationUniqueFieldNameGroupsForInsert` and `TxCheckValidationUniqueFieldNameGroupsForUpdate`, and with
  them `InsertAuto`, `DoCreateWithValidation`, `DoCreateReturnUidWithValidation` and `DoUpdateWithValidation`, compare a field of
  `EncryptionColumnDefs` by its `HashFieldName`.
- **Who is affected**: a service with the `DataFieldName` of an encrypted column in `ValidationUniqueFieldNameGroups`.
- **How to detect it**: compare the groups of each table that has `EncryptionColumnDefs` with its `DataFieldName` values. After the
  upgrade, `UNIQUE_GROUP_NEEDS_HASH_FIELD_NAME` in the log names the table, the group and the field.
- **Before**: the check searched the plain value in the column `DataFieldName`. `InsertAuto` accepted a duplicate, or failed when the
  table had no such column.
- **After**: a duplicate is `UNIQUE_FIELD_VIOLATION`, status 409. Its text for the log has `***REDACTED***` for the encrypted value. A
  column with no `HashFieldName` is an error, and nothing is written. An edit that does not send the value compares the stored
  hash of its row.
- **Data or deployment steps**: before the upgrade, add the hash column and set `HashFieldName`, with a salt when the service uses
  one. Then encrypt the old rows and store their hashes: a row with no hash is not found as a duplicate. Look for duplicates that
  were accepted before. A unique index on the hash column also refuses two equal values that are written at the same time. Code
  that calls `TxCheckValidationUniqueFieldNameGroupsForUpdate` itself with the stored row in `data`: take the encrypted
  `DataFieldName` out of it unless the edit has a new value, since a masked or encrypted value there is hashed as it is.

## Unreleased

Everything on `main` since v1.142.0. The release that follows turns this heading into its own version heading.

No breaking or behaviour change recorded yet.

## Upgrade checklist

1. Find the consumer's current dxlib version in its `go.mod`.
2. In the index, take the first section whose "to version" is above it.
3. Bump one breaking release at a time, from the oldest affected section to the latest: set `go.mod` to that
   section's version (`go get github.com/donnyhardyanto/dxlib@vX.Y.Z`), apply the section, then build
   (`go build ./... && go vet ./...`) and run the tests before the next bump.
4. Do the section's data or deployment steps before deploying that version.
5. Repeat until the latest release (v1.142.0 for the sections written here). README.md's "Behaviour changes" holds the full text of every change.
