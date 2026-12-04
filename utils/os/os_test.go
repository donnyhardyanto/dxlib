package os

import (
	stdos "os"
	"path/filepath"
	"strings"
	"testing"
)

// A file saved with CRLF line ends gives the same values as one with LF, and
// comment and blank lines set nothing.
func TestLoadEnvFileCRLFAndComments(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.env")
	content := "# a comment with = inside\r\n" +
		"DXLIB_ENV_TEST_A=secret-value\r\n" +
		"\r\n" +
		"   # indented comment=x\r\n" +
		"DXLIB_ENV_TEST_B=b=c\n"
	if err := stdos.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"DXLIB_ENV_TEST_A", "DXLIB_ENV_TEST_B", "# a comment with ", "   # indented comment"} {
		t.Setenv(k, "")
		stdos.Unsetenv(k)
	}
	if err := LoadEnvFile(path); err != nil {
		t.Fatal(err)
	}
	if got := stdos.Getenv("DXLIB_ENV_TEST_A"); got != "secret-value" {
		t.Errorf("A = %q, want %q", got, "secret-value")
	}
	if got := stdos.Getenv("DXLIB_ENV_TEST_B"); got != "b=c" {
		t.Errorf("B = %q, want %q", got, "b=c")
	}
	for _, kv := range stdos.Environ() {
		if strings.Contains(kv, "comment") {
			t.Errorf("a comment line was set as a variable: %q", kv)
		}
	}
}

// A value that is not a number panics with the variable's name, so the
// operator knows which setting to fix; the value itself is left out.
func TestGetEnvDefaultValueAsIntNamesTheKey(t *testing.T) {
	t.Setenv("DXLIB_ENV_TEST_PORT", "80a")
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("no panic")
		}
		msg := ""
		if e, ok := r.(error); ok {
			msg = e.Error()
		} else if s, ok := r.(string); ok {
			msg = s
		}
		if !strings.Contains(msg, "DXLIB_ENV_TEST_PORT") {
			t.Errorf("panic %q does not name the variable", msg)
		}
	}()
	GetEnvDefaultValueAsInt("DXLIB_ENV_TEST_PORT", 1)
}

func TestGetEnvDefaultValueAsInt(t *testing.T) {
	t.Setenv("DXLIB_ENV_TEST_PORT", "8080")
	if got := GetEnvDefaultValueAsInt("DXLIB_ENV_TEST_PORT", 1); got != 8080 {
		t.Errorf("got %d", got)
	}
	if got := GetEnvDefaultValueAsInt("DXLIB_ENV_TEST_UNSET_X", 7); got != 7 {
		t.Errorf("unset: got %d", got)
	}
}
