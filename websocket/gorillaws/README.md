# gorillaws: patched copy of gorilla/websocket

This folder is a copy of [github.com/gorilla/websocket](https://github.com/gorilla/websocket)
with one security fix applied. It exists only until upstream tags a release that carries the fix.

- **Base**: tag `v1.5.3`, commit `ce903f6d1d961af3a8602f2842c8b1c3fca58c4d`, the library's newest tag on
  2026-12-02.
- **Fix**: upstream commit `d67f41855da42d7bccd9ef050c49f7e54e783b95` ("Use crypto/rand for mask key"), its
  `conn.go` and `prepared_test.go` changes only. That commit sits on upstream's `main` after about 16 commits
  that `v1.5.3` does not carry (Go 1.20 minimum, `http.ResponseController`, the HTTPS proxy, `x/net/proxy` as
  a dependency); none of those are taken.
- **Advisory**: GO-2026-6278 / GHSA-w67g-5rqw-f597, "Gorilla WebSocket Uses Cryptographically Weak PRNG for
  WebSocket Mask Key". v1.5.3 drew client frame mask keys from `math/rand`; the fix draws them from
  `crypto/rand`. The advisory names the fixed version `v1.5.4-0.20240701034025-d67f41855da4`, a pseudo-version
  with no tag, which is why dxlib carries this copy instead of pinning it.
- **Licence**: BSD-2-Clause, upstream's `LICENSE` and `AUTHORS` kept beside the code; each file keeps its
  copyright header.

## What differs from upstream v1.5.3

1. `conn.go`: the fix (`maskRand = crypto/rand.Reader`, `newMaskKey` reads 4 bytes from it).
2. `prepared_test.go`: the fix's test change (the test swaps `maskRand` for a seeded `math/rand` source).
3. `mask_key_test.go`: new, dxlib's. Checks `maskRand` is `crypto/rand.Reader`, that consecutive keys differ,
   and that a client frame carries the key read from `maskRand`.
4. `client_server_test.go`: `TestProxyDial` and `TestProxyAuthorizationDial` are skipped. They use the test
   server as a CONNECT proxy that answers 200 without hijacking the connection; current `net/http` closes
   such a connection, so both fail with `Dial: unexpected EOF` on upstream v1.5.3 as well (Go 1.27.4).
5. `client_server_test.go`: the test server's handler (`cstHandler`) logs through its test only while the
   test runs, and through the `log` package after it. The handler of a hijacked connection can outlive the
   test (`httptest.Server.Close` does not wait for it), and its late `t.Logf` was a data race under
   `go test -race` (about 1 run in 15 on Go 1.27.4; 0 in 60 after the change).
6. `example_test.go`: imports this folder's path instead of `github.com/gorilla/websocket`.
7. `doc.go`: reformatted by `gofmt` (doc comment headings and code blocks), which dxlib's CI requires; no text changed.
8. `proxy.go`: a CONNECT reply whose status line has no reason phrase (`HTTP/1.1 407`) returned an index
   out of range panic from the dial; the status code is returned as the error instead (dxlib BUG-110).
   `proxy_status_test.go` is dxlib's and covers it.
9. Not copied: `examples/`, `.github/`, `.circleci/`, `go.mod`, `go.sum`, `README.md`, `.gitignore`.

The package keeps its upstream name, `websocket`, so dxlib's code changed only its import paths
(`websocket "github.com/donnyhardyanto/dxlib/websocket/gorillaws"`). Its types are not
`github.com/gorilla/websocket`'s: a consumer that passes dxlib's `*websocket.Conn` or `*websocket.Dialer`
to code typed against the upstream module imports this path instead.

## Scanners do not see this copy

Removing the module from `go.mod` is what cleared GO-2026-6278 from syft, grype, osv-scanner and govulncheck.
The same holds for any later advisory: no scanner reports a gorilla/websocket finding against this folder.
Until the copy is retired, check the Go vulnerability database or osv.dev for `github.com/gorilla/websocket`
at each dxlib release.

## Retiring the copy

When upstream tags a release newer than v1.5.3 that contains `d67f418`, delete this folder, go back to the
module (`go get github.com/gorilla/websocket@<tag>`), point the imports back, and close BUG-009. To check:

    go list -m -versions github.com/gorilla/websocket
    git ls-remote --tags https://github.com/gorilla/websocket

and, for a new tag, `git merge-base --is-ancestor d67f418 <tag>` in a clone.
