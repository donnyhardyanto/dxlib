# Open bugs

One `BUG-NNN` entry per bug; a fixed entry moves to [BUG_HISTORY.md](BUG_HISTORY.md) with the fixing
commit, which says `Fixes BUG-NNN`. The repository's GitHub issues are disabled.

## BUG-131: ModelDB and schema DDL panicked on an unknown engine and did not escape names

- **Reported**: 2026-12-04, in the audit of `databases/models/`. `ModelDB.CreateDDL` and
  `ModelDBSchema.CreateDDL` return an error but panicked ("unhandled default case") on an engine they do not
  handle. PostgreSQL extension names were written unquoted, so `uuid-ossp` failed. A `'` in a SQL Server
  schema name ended the string literals of the `sys.schemas` check and the `EXEC('CREATE SCHEMA ...')`.
- **Cause**: `databases/models/database_model_db.go`, `databases/models/database_model_schema.go`.

## BUG-130: ModelDBTable.SelectOne used LIMIT on Oracle

- **Reported**: 2026-12-04, in the audit of `databases/models/`. Oracle has no `LIMIT`; the query failed
  with ORA-00933.
- **Cause**: `databases/models/database_model_table.go` (`SelectOne`).

## BUG-129: a MariaDB trigger with several events kept the first one only

- **Reported**: 2026-12-04, in the audit of `databases/models/`. MariaDB allows one event per trigger; the
  DDL wrote `Events[0]` and dropped the others without a word, so an audit trigger on INSERT and UPDATE
  fired on INSERT only.
- **Cause**: `databases/models/database_model_trigger.go` (`createMariaDBDDL`).

## BUG-128: a PostgreSQL constraint trigger was written as a plain trigger

- **Reported**: 2026-12-04, in the audit of `databases/models/`. With `IsConstraint` the DDL was
  `CREATE TRIGGER ... DEFERRABLE ...`, a syntax error: DEFERRABLE and INITIALLY are only valid on
  `CREATE CONSTRAINT TRIGGER`.
- **Cause**: `databases/models/database_model_trigger.go` (`createPostgreSQLDDL`).

## BUG-127: a generated column's name was not quoted

- **Reported**: 2026-12-04, in the audit of `databases/models/`. Every column is written with `quoteIdent`
  except a generated one, so a generated column named with a reserved word (`order`) or a character that
  needs quoting failed on every engine.
- **Cause**: `databases/models/database_model_table.go` (`generatedColumnDDL`).

## BUG-126: MariaDB views, materialized views and triggers referred to a schema's table by the wrong name

- **Reported**: 2026-12-04, in the audit of `databases/models/`. On MariaDB a table of schema `sales` is
  created as the single identifier `` `sales.orders` `` in the current database (`qualifiedTableName`), but
  views, materialized views and triggers wrote `sales.orders`, which MariaDB reads as table `orders` of
  database `sales`: the DDL failed or targeted another database.
- **Cause**: `databases/models/database_model_view.go`, `database_model_materialized_view.go`,
  `database_model_trigger.go` (`FullTableName` used in DDL).

## BUG-096: state_diagram.StateDiagram does not implement StateDiagramInterface

- **Reported**: 2026-12-04, in the audit of `state_diagram/`. `StateDiagramInterface` declares `SetState` and
  `Action` with no return value, and `ActionTo`; `*StateDiagram` returns `error` from `SetState` and `Action`
  and has no `ActionTo`. The type does not satisfy its own interface, so a diagram cannot be held through
  it.
- **To do**: the owner's decision, since aligning them changes a public signature (a consumer type that
  implements the interface would need the `error` returns): align the interface with the type and add
  `ActionTo`, or leave both and document the gap. Asked on 2026-12-04.

## BUG-044: DXTable lets a request without a user set the audit identity

- **Reported**: 2026-12-03, from the review of BUG-042's fix. `DXTable.SetInsertAuditFields` and
  `SetUpdateAuditFields` (`tables/tables_table.go`) keep a caller-set `created_by_*` / `last_modified_by_*`
  whenever there is no request user, which includes a request with no signed-in user (an endpoint open to
  anyone). `RequestCreate` copies every request parameter into the row, so on such an endpoint a body that
  carries `created_by_user_id` or `last_modified_by_user_nameid` is recorded as given. The function's own
  comment (rule 2) keeps the identity only when the request is nil; `DXTableAuditOnly` follows that rule
  since BUG-042.
- **To do**: the owner's decision, since a consumer may set the identity on an open endpoint on purpose (a
  sign-up that records the new user as the creator): narrow the keep to a nil request, as `DXTableAuditOnly`
  does, or keep the current behaviour and correct the comment. Until then, an open endpoint that writes
  through `DXTable` should drop those keys from the request.

## BUG-024: utils.SQLBuildWhereInClauseStrings writes string values inline, open to injection on MariaDB

- **Reported**: 2026-12-03, from the line-by-line audit of `databases/`. It quotes each value and doubles only
  the quote, like the builder's `In` before BUG-023: on MariaDB and MySQL, where a backslash escapes inside a
  literal by default, `\' OR 1=1 -- ` closes the literal. It returns a bare string with no arguments and has
  no database type, so it can neither bind nor escape for the engine.
- **To do**: the owner's decision on a bound replacement (a new function returning SQL and arguments, the
  old one deprecated). Until then pass it no text a caller controls on MariaDB or MySQL.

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
- **Last checked**: 2026-12-02, newest tag v1.5.3.

## BUG-002: 15 open code-scanning alerts (CodeQL, Scorecard, SonarCloud)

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
- **Awaiting confirmation**: the entry moves to `BUG_HISTORY.md` once the scans after the push close the
  nine alerts the commits fix: CodeQL #100, #90, #88, #87; SonarCloud #99, #74; Scorecard #93, #92, #95.
