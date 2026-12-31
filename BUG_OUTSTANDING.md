# Open bugs

One `BUG-NNN` entry per bug; a fixed entry moves to [BUG_HISTORY.md](BUG_HISTORY.md) with the fixing
commit, which says `Fixes BUG-NNN`. The repository's GitHub issues are disabled.

## BUG-009: the patched gorilla/websocket copy has to go once upstream tags the fix

- **Reported**: 2026-12-02, with BUG-008's fix. `websocket/gorillaws` is a copy of gorilla/websocket v1.5.3
  plus upstream commit `d67f418` (GO-2026-6278); it gets no upstream fixes while it stays.
- **To do**: when upstream tags a release newer than v1.5.3 that contains `d67f418`, delete
  `websocket/gorillaws`, `go get github.com/gorilla/websocket@<tag>`, point `websocket/client`, `api` and
  their tests back at the module, drop the copy's `NOTICE` paragraph, run the SBOM scan and move this entry
  to `BUG_HISTORY.md`. Check with `go list -m -versions github.com/gorilla/websocket` or
  `git ls-remote --tags https://github.com/gorilla/websocket` (`websocket/gorillaws/README.md`).
- **Scanners are blind to it**: with the module gone from `go.mod`, no scanner reports a later
  gorilla/websocket advisory against the copy; check the Go vulnerability database or osv.dev for
  `github.com/gorilla/websocket` at each release until the copy is retired.
- **Last checked**: 2026-12-07 (main at `b467cdc`), newest tag v1.5.3 by both `git ls-remote --tags` and
  `go list -m -versions`; no release contains `d67f418` yet.

## BUG-002: open code-scanning alerts (CodeQL, Scorecard, SonarCloud): 3 open on GitHub, 113 code smells on SonarCloud

- **Reported**: 2026-10-28, by the owner, from the repository's code-scanning page: four CodeQL
  `go/incorrect-integer-conversion` alerts (`utils/xlsx/reader.go`, `internal/xlsxtest/xlsxtest.go`,
  `api/openapi_read.go` twice), one CodeQL `go/weak-crypto-key` alert in the test helper
  `utils/tls/tlstest`, two SonarCloud alerts (`read-all` permissions in the Scorecard workflow; the Dart
  example without a `pubspec.lock`) and eight OpenSSF Scorecard findings (token permissions, security
  policy, vulnerabilities, SAST, code review, dependency update tool, branch protection, CII badge).
- **Cause**: the `_xHHHH_` decoders parsed four hex digits with a 32-bit `ParseUint` and cast the value to
  a rune, and `openAPICount` checked an `int64` fits an `int` with a round trip, which CodeQL does not read
  as a bound. The release workflow granted `contents: write` to every job; the Scorecard workflow used
  `read-all`; `SECURITY.md` named the reporting page without a link; Scorecard runs osv-scanner without
  Go call analysis, so the accepted GO-2026-5932 (x/crypto/openpgp, not called, no fixed version) counted
  against the repository; the Dart example ignored its lock file.
- **Fix committed**: 2026-10-28, commits 32dc73c (the conversions, with tests at the edges) and 0819fd6
  (the posture files). The decoders parse the four digits as a 16-bit value, `openAPICount` compares
  against `math.MaxInt`, each with tests at the edges; the release workflow is read-only except the
  GoReleaser job; the Scorecard workflow names its read permissions; `SECURITY.md` links the private
  reporting page; `osv-scanner.toml` records the accepted advisory at the root and beside the SBOM records;
  the Dart example commits `pubspec.lock`. The weak test key is dismissed as test-only: the 1024-bit RSA
  keys exist for the `KEY_TOO_WEAK` negative tests. The Scorecard items that need a repository setting or
  a policy were put to the owner: on the answers, branch protection, code review, a dependency bot and a
  CodeQL workflow in place of the default setup are dismissed as won't fix, each with its reason on the
  alert (a one-owner repository whose review flow pushes to `main`; dependencies bumped on purpose with a
  scan per bump; CodeQL running through the default setup). The badge alert stays open until the owner
  registers the project at bestpractices.dev with the answers in `docs/openssf-best-practices.md`.
- **Checked**: 2026-12-07 against `b467cdc` (main), read only (`gh api .../code-scanning/alerts`, SonarCloud
  public web API, project `donnyhardyanto_dxlibv3`). Nothing was dismissed, reopened or changed on either
  service. GitHub: 3 open, 24 dismissed, 77 fixed. SonarCloud: analysis `2cbf013f` of `b467cdc`
  (2026-12-07T00:31:22Z), 113 open issues, quality gate OK.
- **Fixed since the report (confirmed: `fixed` on GitHub on 2026-10-28, after the push)**: CodeQL #100, #90,
  #88, #87 (`go/incorrect-integer-conversion`); SonarCloud #99 (`githubactions:S8234`), #74 (`text:S8571`);
  Scorecard #93 (TokenPermissions), #92 (SecurityPolicy). Fixed by 32dc73c and 0819fd6.
- **Fixed since the check of `96af626`**:
  - Scorecard #95 `VulnerabilitiesID` (score 8): `fixed` on GitHub at 2026-12-06T16:26:40Z; the alert's last
    instance names `1182fde`. It named GO-2026-6865 (`klauspost/compress`) and GO-2026-6278
    (`gorilla/websocket`), neither in the current `go.mod`, from the SBOM records under `sbom/`: the
    CycloneDX files hold `klauspost/compress` 1.20.1 in `v1.128.0` to `v1.134.0` and `gorilla/websocket`
    1.5.3 in `v1.128.0` to `v1.135.0`. Commit 632296a (2026-12-06 16:22Z, on main) added GO-2026-6865 to the
    `osv-scanner.toml` of `v1.128.0`, `v1.129.0`, `v1.130.0`, `v1.131.0`, `v1.132.0`, `v1.132.1` and
    `v1.133.0`, and GO-2026-6278 to `v1.128.0` to `v1.135.0` (nine folders), each as that release's own
    finding (CLAUDE.md).
  - SonarCloud #103 and #104 (`go:S2077`, `databases/models/database_model_oracle_crypto.go`): created
    2026-12-06T16:21:30Z and `fixed` at 2026-12-06T19:18:38Z; not open at this check.
- **Open on GitHub code scanning (3)**:
  - Scorecard #98 `CIIBestPracticesID`: still open; needs the owner to register the project at
    bestpractices.dev (answers in `docs/openssf-best-practices.md`).
  - CodeQL #101 and #102 `go/allocation-size-overflow`: open (created 2026-12-04, last seen on `b467cdc`), in
    `databases/db/query/oracle_returning.go` lines 43 and 87, both
    `make([]any, 0, len(setArgs)+len(qb.OutFields))`. A sum of two lengths cannot overflow an int in
    practice, so these look like false positives. Needs the owner's decision: dismiss as false positive, or
    guard the sum.
- **Dismissed on GitHub (24, unchanged)**: Scorecard #97 CodeReview, #96 DependencyUpdateTool, #94 SAST, #91
  BranchProtection (won't fix, owner's decision 2026-10-28, reasons on the alerts); CodeQL #86
  `go/weak-crypto-key` (used in tests); CodeQL `go/clear-text-logging` #89, #83 to #76 and #18, #17, #16, #8,
  #5 to #1, and `go/unsafe-quoting` #13 (false positive). #89 and #83 to #76 give a reason; #8 says "Too
  general"; #18, #17, #16, #13 and #5 to #1 carry no comment.
- **Open on SonarCloud (113 issues at the analysis of `b467cdc`, 2026-12-07; 0 hotspots, 0 bugs, 0
  vulnerabilities; quality gate OK)**: all are `go:S131` code smells (switch without `default`), 97 in library
  code and 16 in tests, none in `websocket/gorillaws`. Before, at the analysis of `cbd8a66`: 152 issues,
  `go:S131` 127 (103 in library code, 16 in tests, 8 in `websocket/gorillaws`), `shell:S7679` 7, `go:S100` 5 and
  `go:S1135` 2 (all 7 in `websocket/gorillaws`), `go:S117` 3, `go:S1871` 3, `go:S1940` 2, and one each of
  `go:S108`, `go:S1186`, `go:S3776`.
- **Worked on 2026-12-07, on main since then (in v1.139.0)**: ignore `go:S131`, fix the rest.
  - `go:S131`: the 103 switches in library code were read. Five could hide a real error, and each now returns an
    error that names the switch, the value and what is allowed, with a test (commit e0f1c2f; CHANGELOG and
    MIGRATION, v1.139.0): `login_system/login_system.go:237` (`Start`, unknown `Storage`),
    `login_system/login_system_manager.go:141` (`GetOrCreate`, unknown `DefaultStorage`, which panicked),
    `tables/tables_raw_table.go:714` and `:717` (array-of-int64 filter of another type, which dropped the filter)
    and `redis/redis.go:240` (`sentinel_addresses` of another type, which gave a single node). The three
    `DeviceInstanceType` switches (`login_system.go:646`, `:706`, `:941`) are guarded once in
    `InstanceRegisterWithTTL`, which refuses an unknown type before anything is written. The other 95 correctly do
    nothing for a value they do not handle, or are guarded before them, and are left as they are (5 + 3 + 95 =
    103). The root `.sonarcloud.properties` ignores the rule on every file (`sonar.issue.ignore.multicriteria`,
    `e1`, rule `go:S131`, resource `**/*`; commit c7c035b). The analysis of `b467cdc` still lists 113 `go:S131`
    issues, so the automatic analysis does not read `sonar.issue.ignore.multicriteria`: the rule has to be
    turned off in the project's quality profile (Awaiting, below).
  - `websocket/gorillaws` (BUG-009) is not edited: its 29 Go files are added to `sonar.exclusions` by exact path,
    beside the two U+FFFD files, which stay (c7c035b). Confirmed read: the analysis of `b467cdc` lists no issue
    in `websocket/gorillaws`.
  - Fixed in code, no change in behaviour: `go:S117` (`api/api_error_response.go`, parameter `statusCode_` named
    `httpStatus`; local names only), `go:S1871` (three pairs of identical branches merged), `go:S1940` (two
    `multipleOf` checks written as `<= 0`, NaN still refused), `go:S108` (the race test counts what it reads),
    `go:S1186` (the empty release function says why), all in c7c035b; `go:S3776` (`api/openapi_read.go:1226`,
    complexity 111): 15 tests for every refusal of the check first (fb92f84), then the check split into
    `operationParameters`, `operationRequestBody` and `operationResponses` (abf5581), with the same coverage;
    `shell:S7679` (the two integration `run.sh` scripts name their positional parameters, dadc3bf), both scripts
    run once after the change and pass. Confirmed: the analysis of `b467cdc` lists none of these rules.
- **SonarCloud analysis warnings (1)**: `api/ce/component` reports `warningCount` 1 for the analysis of
  `b467cdc` (task `2cbf013f`, submitted 2026-12-07T00:32:20Z), the same count as for `cbd8a66` and down from 2
  for `96af626`. The analysis of `cbd8a66` already read the two U+FFFD exclusions (632296a), so the encoding
  warning is probably the one that went. The text of the warning that stays is on the project's warnings page,
  which needs a login (`api/ce/task` with `additionalFields=warnings` answers "Project doesn't exist" without
  one); the owner reads it there.
  - "There are problems with file encoding in the source code". Locally every tracked text file is valid
    UTF-8 without a byte-order mark; the only suspect bytes are U+FFFD characters, which the scanner
    reports for any decoded replacement character. Two Go sources held one literally and now write the same
    string as `\uFFFD` (commit 63217e1). Two files cannot change: the golden
    `utils/xlsx/testdata/utilsxlsx-writer.golden.json` (lines 31 and 61, made by `testdata/goldens/run.sh`)
    and the vendored `js/k6/libs/crypto-js-4.2.0/docs/QuickStartGuide.wiki` (line 116, upstream text). The
    root `.sonarcloud.properties` (read by automatic analysis from the default branch) sets
    `sonar.exclusions` to those two exact paths (632296a).
  - "Architecture analysis executed with errors. Analysis results may be incomplete or invalid." It may
    affect how complete the issue count is. The cause is in the scanner log, which needs a login; it
    needs the owner to open the analysis log on SonarCloud and read the error, then an item for the cause.
- **Awaiting** (the entry stays here while any is open):
  - The owner registers the project at bestpractices.dev for the CII badge (Scorecard #98), with the answers in
    `docs/openssf-best-practices.md`.
  - The owner dismisses CodeQL #101 and #102 (`go/allocation-size-overflow`) on GitHub as false positives.
  - The owner turns `go:S131` off in the SonarCloud quality profile of `donnyhardyanto_dxlibv3`: the
    `.sonarcloud.properties` ignore is not read, and the 113 open issues are all of that rule. Then the
    `sonar.issue.ignore.multicriteria` lines in `.sonarcloud.properties` can go.
  - The owner opens the warnings page and the analysis log on SonarCloud: which warning stays (encoding or
    architecture), and the error of "Architecture analysis executed with errors"; an item for its cause follows.

## BUG-207: the upsert functions store a value of an encrypted column as plain text

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: `Upsert`, `TxUpsert` and their `WithAudit` forms of `tables` send a value of `EncryptionColumnDefs` as it is, to a
  column with its data name.
- **Where**: `tables/tables_raw_table.go`, `tables/tables_table.go`, `tables/tables_table_audit_only.go`: no upsert reads
  `EncryptionColumnDefs`. The creates and edits do since BUG-198.
- **Until it is fixed**: Use the `Auto` insert and update for such a table.

## BUG-208: `EncryptAES` can write over data of the caller

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: The padding goes into the bytes behind the slice that the caller gives, when that slice has spare capacity.
  `RemovePad` also accepts a padding of 0.
- **Where**: `utils/crypto/aes/aes.go`, `Pad`: `append` on the slice of the caller.
- **Until it is fixed**: Use `EncryptAESGCM`, or give a slice with no spare capacity.

## BUG-209: a lost connection is not seen, and a value can look like one

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: A wrapped PostgreSQL error of class 08 does not count as a lost connection. A refusal whose text holds a value
  such as `no connection` does count as one, so the UPDATE or DELETE is sent up to four times.
- **Where**: `databases/db/utils.go`, `IsConnectionError`: it tests the type of the outer error only, and searches its patterns
  in a text that holds the data.
- **Until it is fixed**: None.

## BUG-210: a download with `DownloadableOrderByFieldNames` does not decrypt an encrypted column

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: The statement selects the data name of the encrypted column, which is no column of the table, so the download
  fails.
- **Where**: `tables/tables_raw_table.go`, `DoRequestSearchPagingDownload` sets `OutFields` with no call of `listOutFields`.
- **Until it is fixed**: Leave encrypted columns out of `DownloadableOrderByFieldNames`, or let the view decrypt them.

## BUG-211: the `Auto` writes of `DXTableAuditOnly` record no audit fields

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: `InsertAuto`, `UpdateAuto`, `UpdateByIdAuto` and their `Tx` forms on a `DXTableAuditOnly` do not write who changed
  the row, and when.
- **Where**: `tables/tables_auto_insert.go`, `tables/tables_auto_updates.go`: the type has no methods of its own there, so those
  of `DXRawTable` run.
- **Until it is fixed**: Call `SetInsertAuditFields` or `SetUpdateAuditFields` first.

## BUG-212: the database of a table is set without a lock

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: The first calls on a table at the same time read and write its field `Database` together: a data race.
- **Where**: `tables/tables_raw_table.go`, `EnsureDatabase` and `GetDbType`.
- **Until it is fixed**: Call `EnsureDatabase` for each table at the start of the service.

## BUG-213: a field with two masking rules of equal length is masked in a random way

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: The log shows the value once under one rule and once under the other.
- **Where**: `utils/utils.go`, `piiRuleFor` takes the longest keyword from a map, with no order for equal lengths.
- **Until it is fixed**: Give a rule with the full field name.

## BUG-214: a stored JSON null counts as found in Redis

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: `MustGet` returns a nil value and no error for it.
- **Where**: `redis/redis.go`, `unmarshalValue`.
- **Until it is fixed**: Check the value for nil.

## BUG-215: `redis` `LoadFromConfiguration` ignores the name that it gets

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: The list of connections comes from the named configuration, but the settings of each one come from the
  configuration `redis`.
- **Where**: `redis/redis.go`, `ApplyFromConfiguration`.
- **Until it is fixed**: Name the configuration `redis`.

## BUG-216: wrong Redis settings are left out with no message

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: `sentinel_master_name` with no addresses, and `sentinel_password`, `is_connect_at_start` or `must_connected` of a
  wrong type, are ignored.
- **Where**: `redis/redis.go`, `LoadFromConfiguration` and `ApplyFromConfiguration`.
- **Until it is fixed**: None.

## BUG-217: a download of `DXTable` applies the search, the filters and the sort twice

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: Each condition is in the statement two times. The rows are correct.
- **Where**: `tables/tables_table.go`, `RequestSearchPagingDownload` applies them, and then `DoRequestSearchPagingDownload` does
  it again.
- **Until it is fixed**: None needed.

## BUG-218: a list of a `DXTable` fails when no list names `is_deleted`

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: The comment says that the filter on `is_deleted` works also then, but the request ends with an error.
- **Where**: `tables/tables_table.go`, `RequestSearchPagingList`: `Eq` checks the name against the lists.
- **Until it is fixed**: Name `is_deleted` in `FilterableFieldNames`.

## BUG-219: `DXDatabase.Insert` is not sent again after a lost connection

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: The loop with four tries always ends after the first one.
- **Where**: `databases/database_insert.go` compares the error with `ERROR_DB_NOT_CONNECTED`, but the text always has the detail
  of the driver behind it.
- **Until it is fixed**: None. A retry of an insert can write two rows, so the correction can also be to remove the loop.

## BUG-220: a deadline of the caller counts as a lost connection

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: A statement that ends at its deadline is reported as `ERROR_DB_NOT_CONNECTED`, and dxlib checks the connection.
- **Where**: `databases/database_error_checker.go`, `IsConnectionError`: `context.DeadlineExceeded` is a `net.Error`.
- **Until it is fixed**: Test the error with `errors.Is(err, context.DeadlineExceeded)`.

## BUG-221: the error of `ExecuteFile` does not name the file

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: A failed SQL file gives the error of the statement only.
- **Where**: `databases/database.go`, `ExecuteFile` and `ExecuteSQLContent` wrap the error and drop the result.
- **Until it is fixed**: Add the file name in the caller.

## BUG-222: a select of `DXTable` changes the condition map of the caller

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: The map gets the key `is_deleted`.
- **Where**: `tables`, `addNotDeletedFilter`.
- **Until it is fixed**: Give a new map to each call.

## BUG-223: an upsert binds a `SQLExpression` as a value

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: The driver refuses the statement. An insert and an update write the expression as SQL.
- **Where**: `databases/db/upsert.go`, `prepareUpsert`.
- **Until it is fixed**: Give a value, not an expression.

## BUG-224: the encrypted insert and update write `RETURNING` for every database type

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: The encrypted UPDATE with returned columns does not fit MariaDB, and neither statement fits SQL Server.
- **Where**: `tables/tables_encrypted_insert.go` and `tables/tables_encrypted_updates.go`.
- **Until it is fixed**: Ask for no returned columns there.

## BUG-225: a switch in the environment with an unknown value takes its default

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: `yes` or `on` gives the default with no message. `LoadEnvFile` also skips a wrong line with no message.
- **Where**: `utils/os/os.go`, `GetEnvDefaultValueAsBool`.
- **Until it is fixed**: Write `true`, `false`, `1` or `0`.

## BUG-226: `SnakeCaseToTitleCase` breaks a first letter that is not ASCII

- **Reported**: 2026-12-28, found by reading the package line by line; confirmed 2026-12-29 with a trial test that is not in the
  repository.
- **Effect**: The function changes the first byte of a word, not its first letter.
- **Where**: `utils/string_template`, `SnakeCaseToTitleCase`.
- **Until it is fixed**: None.

## BUG-227: a test of the built-in security fields fails now and then

- **Reported**: 2026-12-29. `TestOpenEndpointCannotSetBuiltInSecurityFields` failed in one full run. Repeated 300 times, it fails 16
  times at `c0fd5e1` and 7 times with the changes after it.
- **Effect**: a red test run with no fault in the library. The text of the failure is `the warning carries the value "666"` or `"667"`.
- **Where**: `tables/tables_builtin_security_fields_test.go`: the test looks for the digits in the whole log line, and the time in
  that line can hold them, for example `13:35:06.666`.
- **Until it is fixed**: Run the test again. The correction is to search the message only, not the time.

## BUG-235: `NotDeleted` of the query builders writes `is_deleted = false` on Oracle

- **Reported**: 2026-12-31, found by reading; not run on a database.
- **Effect**: The library makes the column as `NUMBER(1)`. A version of Oracle without a SQL boolean type has no word `false`, so the
  statement should fail with an error.
- **Where**: `tables/query_builder`, `NotDeleted` of `TableSelectQueryBuilder`, `TableUpdateQueryBuilder` and
  `TableDeleteQueryBuilder`.
- **Until it is fixed**: Write the condition in the caller with `And("is_deleted = 0")`.
