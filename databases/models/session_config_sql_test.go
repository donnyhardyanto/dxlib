package models

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
)

// BUG-134: on MariaDB BuildSetSessionConfigSQL and BuildGetSessionConfigSQL
// write the key into the statement as a user variable name, and neither
// checked it, so a key with a space or ';' became SQL.
func TestSessionConfigSQLKeepsAnInvalidKeyOutOfTheStatement(t *testing.T) {
	const hostile = "app.key; DROP TABLE t"
	set, _ := BuildSetSessionConfigSQL(base.DXDatabaseTypeMariaDB, hostile, "v")
	get, _ := BuildGetSessionConfigSQL(base.DXDatabaseTypeMariaDB, hostile)
	for _, s := range []string{set, get} {
		if strings.Contains(s, "DROP TABLE") {
			t.Errorf("the key reached the statement: %q", s)
		}
	}
}
