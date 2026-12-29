package databases

import (
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
)

// BUG-229: CONCAT of PostgreSQL takes any type, so the server could not type the
// bound value of a salted hash and refused the write.
func TestASaltedHashTypesItsValueOnPostgreSQLOnly(t *testing.T) {
	for dbType, want := range map[base.DXDatabaseType]string{
		base.DXDatabaseTypePostgreSQL: "digest(CONCAT(current_setting('app.salt'), CAST($2 AS text)), 'sha256')",
		base.DXDatabaseTypeMariaDB:    "SHA2(CONCAT(" + sessionKeyExpr(base.DXDatabaseTypeMariaDB, "app.salt") + ", ?), 256)",
		base.DXDatabaseTypeSQLServer:  "HASHBYTES('SHA2_256', CONCAT(" + sessionKeyExpr(base.DXDatabaseTypeSQLServer, "app.salt") + ", @p2))",
	} {
		if got := hashExpr(dbType, 2, "app.salt"); got != want {
			t.Errorf("%v: %s, want %s", dbType, got, want)
		}
	}
	if got := hashExpr(base.DXDatabaseTypePostgreSQL, 2, ""); got != "digest($2, 'sha256')" {
		t.Errorf("with no salt: %s", got)
	}
}
