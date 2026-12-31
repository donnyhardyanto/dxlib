package query_builder

import (
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-235: NotDeleted wrote is_deleted = false on Oracle, where the library
// makes the column as NUMBER(1), and a version without a SQL boolean type has
// no word false.
func TestNotDeletedWritesTheLiteralOfTheEngine(t *testing.T) {
	table := fakeTable{fields: []string{"name"}}
	for _, c := range []struct {
		dbType base.DXDatabaseType
		want   string
	}{
		{base.DXDatabaseTypePostgreSQL, "is_deleted = false"},
		{base.DXDatabaseTypeMariaDB, "is_deleted = false"},
		{base.DXDatabaseTypeSQLServer, "is_deleted = 0"},
		{base.DXDatabaseTypeOracle, "is_deleted = 0"},
	} {
		for _, b := range []struct {
			name  string
			where func() (string, utils.JSON, error)
		}{
			{"select", NewTableSelectQueryBuilderWithSource(c.dbType, "t", table).NotDeleted().Build},
			{"update", NewTableUpdateQueryBuilderWithSource(c.dbType, "t", table).NotDeleted().BuildWhereClause},
			{"delete", NewTableDeleteQueryBuilderWithSource(c.dbType, "t", table).NotDeleted().BuildWhereClause},
		} {
			got, _, err := b.where()
			if err != nil {
				t.Errorf("%s on %s: %v", b.name, c.dbType, err)
				continue
			}
			if got != c.want {
				t.Errorf("%s on %s: condition %q, want %q", b.name, c.dbType, got, c.want)
			}
		}
	}
}
