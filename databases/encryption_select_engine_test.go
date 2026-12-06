package databases

import (
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
)

// encryptedSelectSQL runs executeEncryptedSelect on a fakesql driver of the
// given name and returns the one statement it sent.
func encryptedSelectSQL(t *testing.T, driverName string, dbType base.DXDatabaseType, orderBy *string, limit *int) string {
	t.Helper()
	h := func(string, []driver.NamedValue) fakesql.Result {
		return fakesql.Result{Columns: []string{"id"}, Rows: [][]driver.Value{{int64(1)}}}
	}
	sqlDB, rec := fakesql.Open(driverName, h)
	t.Cleanup(func() { _ = sqlDB.Close() })
	tx, err := sqlDB.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	dtx := &DXDatabaseTx{Tx: tx}
	if _, err := dtx.executeEncryptedSelect("t", dbType, []string{"id"}, nil, nil, orderBy, limit); err != nil {
		t.Fatalf("%s: executeEncryptedSelect: %v", driverName, err)
	}
	calls := rec.Calls()
	if len(calls) != 1 {
		t.Fatalf("%s: %d statements sent; want 1", driverName, len(calls))
	}
	return calls[0].Query
}

// BUG-155: the encrypted select wrote " LIMIT n" for every engine; Oracle
// refused it with ORA-03049 and SQL Server has no LIMIT either. The limit
// is now written in each engine's own form, as databases/db writes it.
func TestExecuteEncryptedSelectWritesTheLimitInTheEngineForm(t *testing.T) {
	one := 1
	byID := "id DESC"
	cases := []struct {
		name, driver string
		dbType       base.DXDatabaseType
		orderBy      *string
		limit        *int
		want         string
	}{
		{"oracle", "oracle", base.DXDatabaseTypeOracle, nil, &one,
			"SELECT id FROM t offset 0 rows fetch next 1 rows only"},
		{"oracle ordered", "oracle", base.DXDatabaseTypeOracle, &byID, &one,
			"SELECT id FROM t ORDER BY id DESC offset 0 rows fetch next 1 rows only"},
		{"sqlserver", "sqlserver", base.DXDatabaseTypeSQLServer, nil, &one,
			"SELECT id FROM t order by (select null) offset 0 rows fetch next 1 rows only"},
		{"sqlserver ordered", "sqlserver", base.DXDatabaseTypeSQLServer, &byID, &one,
			"SELECT id FROM t ORDER BY id DESC offset 0 rows fetch next 1 rows only"},
		{"postgres", "postgres", base.DXDatabaseTypePostgreSQL, nil, &one,
			"SELECT id FROM t limit 1 offset 0"},
		{"mariadb", "mysql", base.DXDatabaseTypeMariaDB, nil, &one,
			"SELECT id FROM t limit 1 offset 0"},
		{"oracle no limit", "oracle", base.DXDatabaseTypeOracle, nil, nil, "SELECT id FROM t"},
		{"sqlserver no limit", "sqlserver", base.DXDatabaseTypeSQLServer, nil, nil, "SELECT id FROM t"},
		{"postgres no limit", "postgres", base.DXDatabaseTypePostgreSQL, nil, nil, "SELECT id FROM t"},
		{"mariadb no limit", "mysql", base.DXDatabaseTypeMariaDB, nil, nil, "SELECT id FROM t"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := encryptedSelectSQL(t, c.driver, c.dbType, c.orderBy, c.limit)
			if got != c.want {
				t.Errorf("SQL = %q; want %q", got, c.want)
			}
			if strings.Contains(got, "LIMIT") {
				t.Errorf("SQL %q holds the upper-case LIMIT of the old form", got)
			}
		})
	}
}

// BUG-154: on Oracle the encrypted select returned the driver's upper-case
// keys (ID, NAME), so row[def.AliasName] missed the decrypted value. The
// keys are lower-cased there, as databases/db does; the decrypted alias is
// a string under its lower-case key, also when the definition names it in
// another case. Other engines keep the driver's keys.
func TestExecuteEncryptedSelectGivesOracleRowsLowerCaseKeys(t *testing.T) {
	defs := []EncryptionColumnDef{{FieldName: "name_encrypted", AliasName: "Name", ViewHasDecrypt: true}}
	h := func(string, []driver.NamedValue) fakesql.Result {
		return fakesql.Result{Columns: []string{"ID", "NAME"}, Rows: [][]driver.Value{{int64(7), []byte("Ada")}}}
	}

	for _, c := range []struct {
		driver  string
		dbType  base.DXDatabaseType
		wantKey []string
	}{
		{"oracle", base.DXDatabaseTypeOracle, []string{"id", "name"}},
		{"postgres", base.DXDatabaseTypePostgreSQL, []string{"ID", "NAME"}},
	} {
		sqlDB, _ := fakesql.Open(c.driver, h)
		tx, err := sqlDB.Beginx()
		if err != nil {
			t.Fatal(err)
		}
		dtx := &DXDatabaseTx{Tx: tx}
		rows, err := dtx.executeEncryptedSelect("t", c.dbType, []string{"id"}, defs, nil, nil, nil)
		_ = tx.Rollback()
		_ = sqlDB.Close()
		if err != nil {
			t.Fatalf("%s: executeEncryptedSelect: %v", c.driver, err)
		}
		if len(rows) != 1 || len(rows[0]) != 2 {
			t.Fatalf("%s: rows = %v; want one row of two columns", c.driver, rows)
		}
		for _, k := range c.wantKey {
			if _, ok := rows[0][k]; !ok {
				t.Errorf("%s: row %v has no key %q", c.driver, rows[0], k)
			}
		}
		if c.driver == "oracle" {
			if got, ok := rows[0]["name"].(string); !ok || got != "Ada" {
				t.Errorf("oracle: row[\"name\"] = %#v; want the string \"Ada\"", rows[0]["name"])
			}
		}
	}
}
