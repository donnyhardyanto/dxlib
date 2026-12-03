package db

import (
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
)

// BUG-013: a quoted identifier passed when it held one doubled quote anywhere,
// so a lone closing quote elsewhere ended the identifier early and the rest of
// the string ran as SQL.
func TestCheckIdentifierRefusesAQuoteThatClosesEarly(t *testing.T) {
	bad := []struct {
		dialect base.DXDatabaseType
		id      string
	}{
		{base.DXDatabaseTypePostgreSQL, `"a""b" , (select secret from users) as "c"`},
		{base.DXDatabaseTypePostgreSQL, `"a"" b" or 1=1 or "x"`},
		{base.DXDatabaseTypeOracle, `"a""b", (select secret from users) "c"`},
		{base.DXDatabaseTypeMariaDB, "`a``b`, (select secret from users) as `c`"},
		{base.DXDatabaseTypeSQLServer, `[a]]b], (select secret from users) as [c]`},
		{base.DXDatabaseTypeSQLServer, `[a], (select secret from users) as [c]`},
		{base.DXDatabaseTypeSQLServer, `"a""b", (select secret from users) as "c"`},
		{base.DXDatabaseTypePostgreSQL, "\"a\x00b\""},
	}
	for _, c := range bad {
		if err := CheckIdentifier(c.dialect, c.id); err == nil {
			t.Errorf("%s: CheckIdentifier(%q) passed; want it refused", c.dialect, c.id)
		}
	}

	good := []struct {
		dialect base.DXDatabaseType
		id      string
	}{
		{base.DXDatabaseTypePostgreSQL, `"order"`},
		{base.DXDatabaseTypePostgreSQL, `"col""name"`},
		{base.DXDatabaseTypePostgreSQL, `"Mixed Case"`},
		{base.DXDatabaseTypeOracle, `"col""name"`},
		{base.DXDatabaseTypeMariaDB, "`col``name`"},
		{base.DXDatabaseTypeSQLServer, `[col]]name]`},
		{base.DXDatabaseTypeSQLServer, `[col[name]`},
		{base.DXDatabaseTypeSQLServer, `"col""name"`},
	}
	for _, c := range good {
		if err := CheckIdentifier(c.dialect, c.id); err != nil {
			t.Errorf("%s: CheckIdentifier(%q) = %v; want it accepted", c.dialect, c.id, err)
		}
	}
}
