# SBOM of dxlib v1.141.0

- Tag: `v1.141.0`
- Commit scanned: `ab26c63cb779f7f69645eebda1386e4656c16d6c`
- Date: 2026-12-09 03:12 UTC
- Result: findings

SBOM: dxlib-1.141.0.cdx.json (CycloneDX, 169 components). Scan (syft 1.57.2, grype 0.122.1, osv-scanner 2.7.1, govulncheck v1.9.0, `trivy fs --scanners vuln --exit-code 1 .`): 1 finding not allowlisted: `trivy fs --scanners vuln --exit-code 1 .` ended 1: 3+07:00	WARN	Using severities from other vendors for some vulnerabilities. Read https://trivy.dev/docs/v0.77/guide/scanner/vulnerability#severity-selection for details. / 2026-12-09T10:12:23+07:00	INFO	Some vulnerabilities have been ignored/suppressed. Use the "--show-suppressed" flag to display them..

## Files
- `dxlib-1.141.0.cdx.json`: CycloneDX JSON, from syft
- `dxlib-1.141.0.spdx.json`: SPDX JSON, from the same syft run
- `reports/grype.json`: grype sbom:dxlib-1.141.0.cdx.json -o json
- `reports/osv-scanner.json`: osv-scanner scan source -r --allow-no-lockfiles --no-call-analysis=go --format json .
- `reports/osv-scanner.stderr.txt`: what osv-scanner wrote to stderr
- `reports/govulncheck-0.json`: govulncheck -format json ./... in .
- `reports/scanner-0.txt`: trivy fs --scanners vuln --exit-code 1 .
- `reports/scanner-0.stderr.txt`: what scanner-0 wrote to stderr
- `tools.json`: the tools and their versions, each step's command and exit status
- `allowlist-applied.json`: the .dependency-allowlist.json entries that applied, with their reasons
- `osv-scanner.toml`: osv-scanner's ignores for this folder: the root's entries and the findings of v1.141.0 recorded here, so a whole-tree osv-scanner run does not count this release's findings as the current tree's

## Left out of the scan

- `.build`
- `.worktrees`
- `references`
- `sbom` (the records of the earlier scans)

## Run it again

`sbom-record v1.141.0` from the repository's root scans the tag's tree again and replaces this folder (the same day, a step whose inputs, tools and database are unchanged is taken from the scan cache; `AGENTQ_SCAN_CACHE=off` runs every step).
