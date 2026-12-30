package client

import (
	"crypto/x509"
	"net/url"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/log"
	utilsTLS "github.com/donnyhardyanto/dxlib/utils/tls"
)

// A GET carries its parameters in the query, an access token or an API key
// among them. The handshake-failure warning (forwarded to the alarm channels)
// names the host and path, never a query value or a password in the URL,
// including the copy of the URL inside Go's *url.Error.
func TestLogHandshakeFailureKeepsQueryValuesOut(t *testing.T) {
	prevTLS := ClientTLS
	ClientTLS = &utilsTLS.DXClientTLS{}
	t.Cleanup(func() { ClientTLS = prevTLS })
	var logged []string
	prevOnError := log.OnError
	log.OnError = func(_ *log.DXLog, _ error, _ log.DXLogLevel, _ string, text string, _ string) error {
		logged = append(logged, text)
		return nil
	}
	t.Cleanup(func() { log.OnError = prevOnError })

	raw := "https://user:PASSWORD1@api.example.test/v1/items?access_token=SECRET1&page=2"
	LogHandshakeFailure(nil, raw, &url.Error{Op: "Get", URL: raw, Err: x509.UnknownAuthorityError{}})
	all := strings.Join(logged, "\n")
	if !strings.Contains(all, "TLS_CLIENT_HANDSHAKE_FAILED:TRUST") {
		t.Fatalf("no handshake warning logged: %q", all)
	}
	for _, secret := range []string{"SECRET1", "PASSWORD1"} {
		if strings.Contains(all, secret) {
			t.Errorf("the warning carries %s: %s", secret, all)
		}
	}
	if !strings.Contains(all, "api.example.test/v1/items") || !strings.Contains(all, "access_token=") {
		t.Errorf("the warning lost the host, path or parameter names: %s", all)
	}
}

func TestRedactURLForLog(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"https://h.test/p?a=1&b=2", "https://h.test/p?a=REDACTED&b=REDACTED"},
		{"https://u:pw@h.test/p", "https://u:xxxxx@h.test/p"},
		{"https://TOKEN@h.test/p", "https://xxxxx@h.test/p"},
		{"https://h.test/p", "https://h.test/p"},
		{"https://h.test/p#frag", "https://h.test/p"},
		{"://bad url?x=SECRET", "(unparsable url)"},
	} {
		if got := redactURLForLog(c.in); got != c.want {
			t.Errorf("redactURLForLog(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}
