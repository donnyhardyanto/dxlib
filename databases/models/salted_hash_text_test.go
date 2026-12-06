package models

import (
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
)

// BUG-143: PostgreSQL's CONCAT takes "any" and cannot type a bound $n, so a
// salted hash was refused with SQLSTATE 42P18. On PostgreSQL both operands
// are cast to text. On SQL Server a session salt is cast to NVARCHAR, since
// CONCAT refuses the sql_variant SESSION_CONTEXT gives (error 257, BUG-149);
// MariaDB writes what it wrote before.
func TestSaltedHashCastsOnPostgreSQLOnly(t *testing.T) {
	tbl := &ModelDBTable{}
	cases := []struct {
		dbType base.DXDatabaseType
		source ModelDBKeySource
		want   string
	}{
		{base.DXDatabaseTypePostgreSQL, ModelDBKeySourceDbSessionCurrentSetting, "digest(CONCAT(current_setting('app.hash_salt')::text, $1::text), 'sha256')"},
		{base.DXDatabaseTypePostgreSQL, ModelDBKeySourceConfig, "digest(CONCAT(current_setting('app.hash_salt')::text, $1::text), 'sha256')"},
		{base.DXDatabaseTypeMariaDB, ModelDBKeySourceDbSessionCurrentSetting, "SHA2(CONCAT(@app_hash_salt, ?), 256)"},
		{base.DXDatabaseTypeSQLServer, ModelDBKeySourceDbSessionCurrentSetting, "HASHBYTES('SHA2_256', CONCAT(CAST(SESSION_CONTEXT(N'app.hash_salt') AS NVARCHAR(MAX)), @p1))"},
	}
	for _, c := range cases {
		bound := newModelArgs(c.dbType)
		got, err := tbl.hashExpression(c.dbType, bound, "name_encrypted", c.source, "app.hash_salt", "v")
		if err != nil {
			t.Fatalf("%s: %v", c.dbType, err)
		}
		if got != c.want {
			t.Errorf("%s source %d: hashExpression = %q; want %q", c.dbType, c.source, got, c.want)
		}
	}

	// Unsalted, PostgreSQL's digest types its argument itself: no cast.
	got, err := tbl.hashExpression(base.DXDatabaseTypePostgreSQL, newModelArgs(base.DXDatabaseTypePostgreSQL), "name_encrypted", ModelDBKeySourceRaw, "", "v")
	if err != nil {
		t.Fatal(err)
	}
	if want := "digest($1, 'sha256')"; got != want {
		t.Errorf("postgres unsalted: hashExpression = %q; want %q", got, want)
	}
}
