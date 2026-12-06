package db

import (
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
)

// ENCRYPTBYPASSPHRASE refuses a sql_variant passphrase (error 8116), and
// SESSION_CONTEXT returns one: the SQL Server key is cast to NVARCHAR(MAX),
// the type the models package binds its key as (BUG-148).
func TestSessionKeyExpressionSQLServerCastsToNVarchar(t *testing.T) {
	got := SessionKeyExpression(base.DXDatabaseTypeSQLServer, "app.encryption_key")
	want := "CAST(SESSION_CONTEXT(N'app.encryption_key') AS NVARCHAR(MAX))"
	if got != want {
		t.Errorf("SessionKeyExpression(SQLServer):\n got  %s\n want %s", got, want)
	}
}
