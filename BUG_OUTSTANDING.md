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

## BUG-152: CI job "build, vet, test" fails on every push: `go.sum` is not tidy

- **Reported**: 2026-12-06, from the GitHub Actions run 47668928855 on `96af626` (found while re-checking
  BUG-002). The step "go.mod and go.sum are tidy" runs `go mod tidy` and diffs: `go.sum` differs. The diff
  drops lines for `fatih/color` v1.19.0 and `fsnotify` v1.5.4 and a `golang.org/x/sys` `go.mod` line, and
  adds `fatih/color` v1.18.0 and `fsnotify` v1.4.9. `go.mod` itself is tidy.
- **Cause**: not confirmed. `go.sum` was probably not regenerated after a dependency change
  (the last commits that touched it: `48491a1`, `23dcb8a`, `da237fc`); with `GOWORK` off, tidy resolves
  other versions of those two modules than the lines kept.
- **To do**: run `GOWORK=off go mod tidy`, check that `go build ./... && go vet ./... && go test -race ./...`
  still pass, commit `go.sum` with the SBOM scan result for any version that moved, and check the next run.

## BUG-002: open code-scanning alerts (CodeQL, Scorecard, SonarCloud): 4 open on GitHub, 152 code smells on SonarCloud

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
- **Checked**: 2026-12-06 against `96af626`, read only (`gh api .../code-scanning/alerts`, SonarCloud public
  web API, project `donnyhardyanto_dxlibv3`). Nothing was dismissed, reopened or changed on either service.
- **Fixed since the report (confirmed: `fixed` on GitHub on 2026-10-28, after the push)**: CodeQL #100, #90,
  #88, #87 (`go/incorrect-integer-conversion`); SonarCloud #99 (`githubactions:S8234`), #74 (`text:S8571`);
  Scorecard #93 (TokenPermissions), #92 (SecurityPolicy). Fixed by 32dc73c and 0819fd6.
- **Open on GitHub code scanning (4)**:
  - Scorecard #98 `CIIBestPracticesID`: still open; needs the owner to register the project at
    bestpractices.dev (answers in `docs/openssf-best-practices.md`).
  - Scorecard #95 `VulnerabilitiesID` (score 8): still open. It names GO-2026-6865 (`klauspost/compress`) and
    GO-2026-6278 (`gorilla/websocket`). Neither module is in the current `go.mod` (CHANGELOG records the
    `klauspost/compress` fix to v1.20.2; BUG-009 covers the gorilla copy). The source is the SBOM records
    under `sbom/`: the CycloneDX files hold `klauspost/compress` 1.20.1 in `v1.128.0` to `v1.134.0` (1.20.2
    from `v1.135.0`) and `gorilla/websocket` 1.5.3 in `v1.128.0` to `v1.135.0`. Each folder's
    `osv-scanner.toml` should name that release's own findings (CLAUDE.md). Only `v1.134.0` named
    GO-2026-6865, and no folder named GO-2026-6278. Fix made in this round: GO-2026-6865 is added to
    `v1.128.0`, `v1.129.0`, `v1.130.0`, `v1.131.0`, `v1.132.0`, `v1.132.1` and `v1.133.0`; GO-2026-6278 is
    added to `v1.128.0` to `v1.135.0` (nine folders). The alert closes when Scorecard next reads the
    pushed `main`; the Scorecard run output was not read, so that is not confirmed until then.
  - CodeQL #101 and #102 `go/allocation-size-overflow`: new (created 2026-12-04), in
    `databases/db/query/oracle_returning.go` lines 43 and 87, both
    `make([]any, 0, len(setArgs)+len(qb.OutFields))`. A sum of two lengths cannot overflow an int in
    practice, so these look like false positives. Needs the owner's decision: dismiss as false positive, or
    guard the sum.
- **Dismissed on GitHub (24, unchanged)**: Scorecard #97 CodeReview, #96 DependencyUpdateTool, #94 SAST, #91
  BranchProtection (won't fix, owner's decision 2026-10-28, reasons on the alerts); CodeQL #86
  `go/weak-crypto-key` (used in tests); CodeQL `go/clear-text-logging` #89, #83 to #76 and #18, #17, #16, #8,
  #5 to #1, and `go/unsafe-quoting` #13 (false positive). #89 and #83 to #76 give a reason; #8 says "Too
  general"; #18, #17, #16, #13 and #5 to #1 carry no comment.
- **Open on SonarCloud (152 issues, 0 hotspots, 0 bugs, 0 vulnerabilities; quality gate OK)**: all are code
  smells, none from BUG-002's list. By rule: `go:S131` 127 (switch without `default`; most in
  `login_system/login_system.go` 14, `utils/xlsx/numfmt.go` 11, `api/openapi_types.go` 8,
  `utils/xlsx/readsheet.go` 7), `shell:S7679` 7 (`databases/models/testdata/integration/run.sh`,
  `object_storage/testdata/integration/run.sh`), `go:S100` 5 and `go:S1135` 2 (in `websocket/gorillaws`, the
  upstream copy), `go:S117` 3 (`api/api_error_response.go`), `go:S1871` 3, `go:S1940` 2, and one each of
  `go:S108`, `go:S1186`, `go:S3776` (`api/openapi_read.go:1226`, complexity 111 of 100). None is a
  behaviour defect, so none has its own BUG entry; each needs an owner decision (fix, or mark won't fix).
- **SonarCloud analysis warnings (2)**: `api/ce/component` reports `warningCount` 2 for the last analysis
  (of `96af626`); the texts are on the project's warnings page, which needs a login (they are read there
  by the reviewer, not by this check).
  - "There are problems with file encoding in the source code". Locally every tracked text file is valid
    UTF-8 without a byte-order mark; the only suspect bytes are U+FFFD characters, which the scanner
    reports for any decoded replacement character. Two Go sources held one literally and now write the same
    string as `\uFFFD` (commit 66be895). Two files cannot change: the golden
    `utils/xlsx/testdata/utilsxlsx-writer.golden.json` (lines 31 and 61, made by `testdata/goldens/run.sh`)
    and the vendored `js/k6/libs/crypto-js-4.2.0/docs/QuickStartGuide.wiki` (line 116, upstream text).
    Fix made in this round: the root `.sonarcloud.properties` (read by automatic analysis from the default
    branch) sets `sonar.exclusions` to those two exact paths. Whether the warning is gone is known only
    after the next push is analysed.
  - "Architecture analysis executed with errors. Analysis results may be incomplete or invalid." It may
    affect how complete the 152-issue count is. The cause is in the scanner log, which needs a login; it
    needs the owner to open the analysis log on SonarCloud and read the error, then an item for the cause.
- **Awaiting**: CII badge (#98); the owner's decisions on #95, #101, #102 and the SonarCloud list; the next
  analysis for the encoding warning. The entry stays here while any is open.
