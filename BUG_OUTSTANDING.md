# Open bugs

One `BUG-NNN` entry per bug; a fixed entry moves to [BUG_HISTORY.md](BUG_HISTORY.md) with the fixing
commit, which says `Fixes BUG-NNN`. The repository's GitHub issues are disabled.

## BUG-147: SQL Server decrypt in `databases` and `databases/db` reads an NVARCHAR value as VARCHAR

- **Reported**: 2026-12-05, with BUG-133's fix. go-mssqldb sends a Go string as an NVARCHAR, so
  `ENCRYPTBYPASSPHRASE(key, @pN)` encrypts UTF-16 bytes, but `databases` (`decryptExpr`) and `databases/db`
  (`DecryptExpression`) read the result with `CONVERT(VARCHAR(MAX), DECRYPTBYPASSPHRASE(...))`, which gives
  every other byte as a NUL (`A\x00d\x00a\x00`). The model's views had the same conversion; BUG-133's fix
  made theirs `NVARCHAR(MAX)`, proven on a live SQL Server 2022. These two were not run live.
- **Cause**: `databases/database_encryption.go` (`decryptExpr`), `databases/db/encryption_expression.go`
  (`DecryptExpression`).
- **To do**: a live test on SQL Server for both, then the same `NVARCHAR(MAX)` conversion.

## BUG-146: a session setting made through a `*sql.DB` is lost on SQL Server and may land on another connection

- **Reported**: 2026-12-05, by `TestModelEncryptionRoundTripOnLiveEngines` on SQL Server 2022.
  `SetSessionConfig(db *sql.DB, ...)` runs `sp_set_session_context` on whichever pooled connection
  `database/sql` hands out. go-mssqldb resets the session (`sp_reset_connection`) each time the pool hands a
  connection out again, so the next statement reads `SESSION_CONTEXT(...)` as NULL and a model view
  decrypts every row to NULL. On any engine with more than one open connection the setting may also be made
  on a connection the next statement does not use. Inside a transaction (`TxSetSessionKey`) it holds.
- **Cause**: `databases/models/database_model.go` (`SetSessionConfig`, `GetSessionConfig` on a `*sql.DB`).
- **To do**: set the session on a held connection (`*sql.Conn` or a transaction) and run the statements
  that read it there; the live test reads through a held connection until then.

## BUG-145: key source Raw writes the key into the statement text

- **Reported**: 2026-12-05, with BUG-133's fix. For `ModelDBKeySourceRaw` `keyExpression` writes the
  configured value between quotes into the INSERT or UPDATE text (`AES_ENCRYPT(?, '<key>')`), on every
  engine. The key is then in statement logs and query stores, and a quote in it breaks the statement.
  BUG-133 binds the Env, Config and SecureMemory values; Raw was left as it is.
- **Cause**: `databases/models/database_model_table.go` (`keyExpression`, `ModelDBKeySourceRaw`).
- **To do**: the owner's decision: binding it changes nothing stored (the passphrase stays the same value),
  but a Raw key used as a salt on SQL Server would then be an NVARCHAR and hash differently.

## BUG-144: Oracle encrypted columns are not encrypted, and the model's views cannot read them

- **Reported**: 2026-12-05, with BUG-133's fix. On Oracle the model's insert and update store
  `UTL_RAW.CAST_TO_RAW(value)`: the plain value as bytes, the key never read. The model's views decrypt the
  column with `DBMS_CRYPTO.DECRYPT(... ENCRYPT_AES256 + CHAIN_CBC + PAD_PKCS5 ...)`, which fails on bytes
  that were never encrypted. Key source Config on Oracle reads `SYS_CONTEXT('USERENV', '<name>')`, a
  namespace that holds no application setting.
- **Cause**: `databases/models/database_model_table.go` (`encryptExpression`, `keyExpression`),
  `databases/models/database_model_view.go` (`buildDecryptExpr`).
- **To do**: the owner's decision: encrypting changes what is stored on Oracle, and rows written so far need
  a one-time encrypt step.

## BUG-143: PostgreSQL salted hash fails: CONCAT cannot type its bound value

- **Reported**: 2026-12-05, with BUG-133's fix, by `TestModelEncryptionRoundTripOnLiveEngines` on
  PostgreSQL 17. An encrypted column with a hash salt writes `digest(CONCAT(<salt>, $n), 'sha256')`;
  `CONCAT` takes `"any"`, so PostgreSQL cannot type `$n` and refuses the INSERT and UPDATE with `could not
  determine data type of parameter $n (SQLSTATE 42P18)`. Before and after BUG-133's fix alike, with every
  key source.
- **Cause**: `databases/models/database_model_table.go` (`concatExpression`, `hashExpression`).
- **To do**: cast the bound value (`$n::text`), with a live test; no stored data changes, since no such row
  could be written.

## BUG-136: MariaDB views and materialized views of a schema are created in a database named after it

- **Reported**: 2026-12-04, in the audit of `databases/models/`. `FullViewName` and
  `FullMaterializedViewName` give `sales.orders_v`, which MariaDB reads as view `orders_v` of database
  `sales`; under the virtual schema of `qualifiedTableName` that database does not exist, so CREATE VIEW
  fails although its FROM names the table correctly since BUG-126. The same names are used by
  `ModelDBViewRef`, DROP and the runtime queries of consumers, so they have to change together.
- **Cause**: `databases/models/database_model_view.go`, `databases/models/database_model_materialized_view.go`.
- **To do**: rename views on MariaDB everywhere the name is written (DDL, view references, consumers' list
  views), in an item of its own.

## BUG-134: BuildSetSessionConfigSQL and BuildGetSessionConfigSQL put an unchecked key into SQL on MariaDB

- **Reported**: 2026-12-04, in the audit of `databases/models/`. On MariaDB both write the key into the
  statement text as a user variable name (`SET @<key> = ?`, `SELECT @<key>`); the comment says the key is
  validated, but neither calls `ValidateSessionConfigKey`, so a key with a space or `;` becomes SQL.
- **Cause**: `databases/models/database_model.go`.
- **To do**: the owner's decision (asked 2026-12-04): validating needs an error return, which changes both
  public signatures.

## BUG-096: state_diagram.StateDiagram does not implement StateDiagramInterface

- **Reported**: 2026-12-04, in the audit of `state_diagram/`. `StateDiagramInterface` declares `SetState` and
  `Action` with no return value, and `ActionTo`; `*StateDiagram` returns `error` from `SetState` and `Action`
  and has no `ActionTo`. The type does not satisfy its own interface, so a diagram cannot be held through
  it.
- **To do**: the owner's decision, since aligning them changes a public signature (a consumer type that
  implements the interface would need the `error` returns): align the interface with the type and add
  `ActionTo`, or leave both and document the gap. Asked on 2026-12-04.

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
