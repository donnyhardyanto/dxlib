package models

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
)

var sessionConfigEngines = []base.DXDatabaseType{
	base.DXDatabaseTypePostgreSQL,
	base.DXDatabaseTypeSQLServer,
	base.DXDatabaseTypeOracle,
	base.DXDatabaseTypeMariaDB,
}

// BUG-134: on MariaDB BuildSetSessionConfigSQL and BuildGetSessionConfigSQL
// write the key into the statement as a user variable name, and neither
// checked it, so a key with a space or ';' became SQL. Both now refuse every
// key ValidateSessionConfigKey refuses, on every engine, and return no
// statement.
func TestSessionConfigSQLKeepsAnInvalidKeyOutOfTheStatement(t *testing.T) {
	for _, key := range []string{"app.key; DROP TABLE t", "app key", "app.key;", "", "1app.key", "app.key'--"} {
		if ValidateSessionConfigKey(key) == nil {
			t.Fatalf("ValidateSessionConfigKey(%q) accepts it; the test needs a refused key", key)
		}
		for _, engine := range sessionConfigEngines {
			set, setArgs, err := BuildSetSessionConfigSQL(engine, key, "v")
			if err == nil || set != "" || setArgs != nil {
				t.Errorf("%s: BuildSetSessionConfigSQL(%q) = %q, %v, %v; want an error and no statement", engine, key, set, setArgs, err)
			}
			get, getArgs, err := BuildGetSessionConfigSQL(engine, key)
			if err == nil || get != "" || getArgs != nil {
				t.Errorf("%s: BuildGetSessionConfigSQL(%q) = %q, %v, %v; want an error and no statement", engine, key, get, getArgs, err)
			}
		}
	}
}

// A valid key still gives the statement each engine used before.
func TestSessionConfigSQLForAValidKey(t *testing.T) {
	want := map[base.DXDatabaseType][2]string{
		base.DXDatabaseTypePostgreSQL: {"SELECT set_config($1, $2, false)", "SELECT current_setting($1)"},
		base.DXDatabaseTypeSQLServer:  {"EXEC sp_set_session_context @key = @p1, @value = @p2", "SELECT CAST(SESSION_CONTEXT(@p1) AS NVARCHAR(MAX))"},
		base.DXDatabaseTypeOracle:     {"BEGIN DXLIB_CRYPTO.SET_CONTEXT_VALUE(:1, :2, :3); END;", "SELECT SYS_CONTEXT(:1, :2, 4000) FROM DUAL"},
		base.DXDatabaseTypeMariaDB:    {"SET @app_encryption_key = ?", "SELECT @app_encryption_key"},
	}
	for _, engine := range sessionConfigEngines {
		set, _, err := BuildSetSessionConfigSQL(engine, "app.encryption_key", "v")
		if err != nil || set != want[engine][0] {
			t.Errorf("%s: BuildSetSessionConfigSQL = %q, %v; want %q", engine, set, err, want[engine][0])
		}
		get, _, err := BuildGetSessionConfigSQL(engine, "app.encryption_key")
		if err != nil || get != want[engine][1] {
			t.Errorf("%s: BuildGetSessionConfigSQL = %q, %v; want %q", engine, get, err, want[engine][1])
		}
	}
}

// An unknown database type is an error, not a statement that is only an SQL
// comment.
func TestSessionConfigSQLRefusesAnUnknownDatabaseType(t *testing.T) {
	unknown := base.UnknownDatabaseType
	if s, _, err := BuildSetSessionConfigSQL(unknown, "app.encryption_key", "v"); err == nil || s != "" {
		t.Errorf("BuildSetSessionConfigSQL = %q, %v; want an error", s, err)
	} else if !strings.Contains(err.Error(), "unsupported database type") {
		t.Errorf("error %q does not name the unsupported type", err)
	}
	if s, _, err := BuildGetSessionConfigSQL(unknown, "app.encryption_key"); err == nil || s != "" {
		t.Errorf("BuildGetSessionConfigSQL = %q, %v; want an error", s, err)
	}
}
