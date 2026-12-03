package db

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-021: maskSensitiveArgs, which LogDBOperation runs before logging the
// arguments, copied them unchanged, so a password bound to a statement was
// logged in clear; and a sensitive key one level down in a JSON value was not
// masked either.
func TestLogMaskingHidesSensitiveValues(t *testing.T) {
	const secret = "hunter2-very-secret"
	got := formatArgsForLog(maskSensitiveArgs([]any{sql.Named("password", secret), sql.Named("id", 7)}))
	if strings.Contains(got, secret) {
		t.Errorf("named args logged as %s; the password must be masked", got)
	}
	if !strings.Contains(got, "7") {
		t.Errorf("named args logged as %s; the non-sensitive id should stay", got)
	}
	got = formatArgsForLog(maskSensitiveArgs([]any{"alice", secret}))
	if strings.Contains(got, secret) {
		t.Errorf("positional args logged as %s; a positional value has no name to judge it by, so it must not be logged", got)
	}
	got = formatJSONForLog(utils.JSON{"profile": utils.JSON{"password": secret}, "meta": map[string]any{"api_key": secret}})
	if strings.Contains(got, secret) {
		t.Errorf("nested JSON logged as %s; nested sensitive keys must be masked", got)
	}
}
