# Open bugs

One `BUG-NNN` entry per bug; a fixed entry moves to [BUG_HISTORY.md](BUG_HISTORY.md) with the fixing
commit, which says `Fixes BUG-NNN`. The repository's GitHub issues are disabled.

## BUG-151: `databases` and `databases/db` store and read Oracle "encrypted" values as plain bytes

- **Reported**: 2026-12-06, with BUG-144's fix. On Oracle, `databases/database_encryption.go` encrypts with
  `UTL_RAW.CAST_TO_RAW(<value>)` and decrypts with `UTL_RAW.CAST_TO_VARCHAR2(<field>)`, and
  `db.DecryptExpression` (`databases/db/encryption_expression.go`) decrypts the same way: the key is never read,
  and the column holds the plain value. This is the shape BUG-144 fixed in `databases/models`.
- **Cause**: the Oracle branches of `databases/database_encryption.go` (encrypt and decrypt expressions) and of
  `db.DecryptExpression`.
- **To do**: the owner's decision, as for BUG-144: call `DXLIB_CRYPTO.ENCRYPT` and `DECRYPT`
  (`models.OracleCryptoSetupStatements`) so both packages share the model's format, with the same one-time step
  for rows written before.

## BUG-150: `databases.DXDatabaseTx.TxSetSessionKey` cannot set a key on Oracle

- **Reported**: 2026-12-06, with BUG-144's fix. On Oracle it runs `BEGIN DBMS_SESSION.SET_CONTEXT(:1, :2, :3);
  END;` from an anonymous block. Oracle lets only the package a context is bound to set it, so this fails with
  `ORA-01031: insufficient privileges`, with or without the context (seen on Oracle Free 23.26).
- **Cause**: `databases/database_tx_session.go` (`TxSetSessionKey`, the Oracle branch).
- **To do**: call `DXLIB_CRYPTO.SET_CONTEXT_VALUE(:1, :2, :3)`, as `models.BuildSetSessionConfigSQL` does since
  BUG-144, and add a live Oracle test.

## BUG-149: SQL Server key source DbSessionCurrentSetting in `databases/models` gives a sql_variant key

- **Reported**: 2026-12-06, with BUG-147's fix. For `ModelDBKeySourceDbSessionCurrentSetting` on SQL Server,
  `keyExpression` writes a bare `SESSION_CONTEXT(N'<key>')` as the key or salt expression. `SESSION_CONTEXT`
  returns a sql_variant, and SQL Server refuses it in both places the model uses it: `ENCRYPTBYPASSPHRASE`
  gives error 8116 (`Argument data type sql_variant is invalid for argument 1 of EncryptByPassPhrase
  function`), and `CONCAT` for the salted hash gives error 257 (`Implicit conversion from data type
  sql_variant to nvarchar is not allowed`). Both errors were seen on SQL Server 2022 for the same bare form
  in `databases` and `databases/db` (BUG-148).
- **Cause**: `databases/models/database_model_table.go` (`keyExpression`, the SQL Server branch of
  `ModelDBKeySourceDbSessionCurrentSetting`). `databases/models/salted_hash_text_test.go` pins the bare form,
  and the models live test leaves this key source out of its SQL Server list
  (`databases/models/encryption_integration_test.go`), so no run covers it.
- **To do**: write `CAST(SESSION_CONTEXT(N'<key>') AS NVARCHAR(MAX))`, as BUG-148 did for `databases` and
  `databases/db`, so one key gives the same bytes in every package; add the key source to the SQL Server
  list of the live test; update the text pin.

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
