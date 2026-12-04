package tables

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/databases/db"
	queryutils "github.com/donnyhardyanto/dxlib/databases/db/query/utils"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

var encryptedExpressionEngines = []struct {
	driverName string
	dbType     base.DXDatabaseType
}{
	{"postgres", base.DXDatabaseTypePostgreSQL},
	{"mysql", base.DXDatabaseTypeMariaDB},
	{"sqlserver", base.DXDatabaseTypeSQLServer},
	{"oracle", base.DXDatabaseTypeOracle},
}

// encryptedTestTxFor is encryptedNamesTestTx for the given driver.
func encryptedTestTxFor(t *testing.T, driverName string) (*databases.DXDatabaseTx, *fakesql.Recorder) {
	t.Helper()
	h := func(string, []driver.NamedValue) fakesql.Result {
		return fakesql.Result{Columns: []string{"id"}, Rows: [][]driver.Value{{int64(1)}}, RowsAffected: 1}
	}
	sqlDB, rec := fakesql.Open(driverName, h)
	t.Cleanup(func() { _ = sqlDB.Close() })
	tx, err := sqlDB.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	return &databases.DXDatabaseTx{Tx: tx}, rec
}

// encryptedBoundValues returns the values the driver received, unwrapped.
func encryptedBoundValues(c fakesql.Call) []any {
	out := []any{}
	for _, v := range c.ArgValues() {
		if nv, ok := v.(interface{ Value() (driver.Value, error) }); ok {
			v, _ = nv.Value()
		}
		out = append(out, v)
	}
	return out
}

func countValue(values []any, want any) int {
	n := 0
	for _, v := range values {
		if v == want {
			n++
		}
	}
	return n
}

// BUG-024: an expression in the encrypted select's where map brings its
// Arguments into the statement; the encrypted update binds by position and
// cannot, so it refuses one before anything is sent.
func TestEncryptedStatementsAndExpressionArguments(t *testing.T) {
	hostile := `\' OR 1=1 -- `
	for _, e := range encryptedExpressionEngines {
		t.Run(e.driverName, func(t *testing.T) {
			expr := db.SQLExpression{Expression: `"code" = :code_0`, Arguments: utils.JSON{"code_0": hostile}}

			dtx, rec := encryptedTestTxFor(t, e.driverName)
			if _, _, err := executeEncryptedSelect(context.Background(), dtx, "t", nil, e.dbType, []string{"id"}, nil,
				utils.JSON{"code": expr}, nil, nil, nil, nil); err != nil {
				t.Fatalf("select: %v", err)
			}
			calls := rec.Calls()
			c := calls[len(calls)-1]
			if strings.Contains(c.Query, "OR 1=1") {
				t.Errorf("select: value written into the statement: %s", c.Query)
			}
			if e.driverName != "oracle" && strings.Contains(c.Query, ":code_0") {
				t.Errorf("select: placeholder left unbound in %s", c.Query)
			}
			if countValue(encryptedBoundValues(c), hostile) != 1 {
				t.Errorf("select %s bound %v; want the expression's argument", c.Query, encryptedBoundValues(c))
			}

			dtx, rec = encryptedTestTxFor(t, e.driverName)
			_, _, err := executeEncryptedUpdate(dtx, "t", e.dbType, utils.JSON{"a": 1}, nil, utils.JSON{"code": expr}, nil)
			if err == nil || !strings.Contains(err.Error(), "ENCRYPTED_UPDATE_SQL_EXPRESSION_ARGUMENTS_NOT_SUPPORTED:code") {
				t.Errorf("update: %v; want the expression with Arguments refused", err)
			}
			if n := len(rec.Calls()); n != 0 {
				t.Errorf("update: %d statements sent", n)
			}
		})
	}
}

// The encrypted select's where map is walked in a fixed order, and a plain
// entry never takes a name an expression's Arguments hold. Walked in Go's map
// order, a plain "status" was named status_<number of arguments so far>, so
// next to an expression binding status_1 it either overwrote that value
// (sending P for both) or was refused as a clash, depending on which key came
// first. Each case runs often enough to meet both orders.
func TestEncryptedSelectWhereMapDoesNotDependOnMapOrder(t *testing.T) {
	for _, e := range encryptedExpressionEngines {
		t.Run(e.driverName, func(t *testing.T) {
			in, inArgs, err := queryutils.SQLBuildWhereInClauseStringsFor(e.dbType, "status", []string{"A", "B"}, "status")
			if err != nil {
				t.Fatal(err)
			}
			cases := []struct {
				name  string
				where func() utils.JSON
				want  []string
			}{
				{
					name: "expression binds status_1",
					where: func() utils.JSON {
						return utils.JSON{
							"status": "P",
							"a":      db.SQLExpression{Expression: `"a" = :status_1`, Arguments: utils.JSON{"status_1": "E"}},
						}
					},
					want: []string{"P", "E"},
				},
				{
					name: "IN clause prefixed status",
					where: func() utils.JSON {
						return utils.JSON{
							"status": "Z",
							"code":   db.SQLExpression{Expression: in, Arguments: inArgs},
						}
					},
					want: []string{"Z", "A", "B"},
				},
			}
			for _, tc := range cases {
				var firstQuery string
				for i := 0; i < 200; i++ {
					dtx, rec := encryptedTestTxFor(t, e.driverName)
					if _, _, err := executeEncryptedSelect(context.Background(), dtx, "t", nil, e.dbType, []string{"id"}, nil,
						tc.where(), nil, nil, nil, nil); err != nil {
						t.Fatalf("%s, run %d: %v", tc.name, i, err)
					}
					calls := rec.Calls()
					c := calls[len(calls)-1]
					values := encryptedBoundValues(c)
					for _, w := range tc.want {
						if countValue(values, w) != 1 {
							t.Fatalf("%s, run %d: %s bound %v; want %v each once", tc.name, i, c.Query, values, tc.want)
						}
					}
					if len(values) != len(tc.want) {
						t.Fatalf("%s, run %d: %s bound %v; want exactly %v", tc.name, i, c.Query, values, tc.want)
					}
					if i == 0 {
						firstQuery = c.Query
					} else if c.Query != firstQuery {
						t.Fatalf("%s, run %d: statement %q differs from the first run's %q", tc.name, i, c.Query, firstQuery)
					}
				}
			}
		})
	}
}
