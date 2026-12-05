package db

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	queryutils "github.com/donnyhardyanto/dxlib/databases/db/query/utils"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/jmoiron/sqlx"
)

var expressionArgumentEngines = []struct {
	driverName string
	dbType     base.DXDatabaseType
}{
	{"postgres", base.DXDatabaseTypePostgreSQL},
	{"mysql", base.DXDatabaseTypeMariaDB},
	{"sqlserver", base.DXDatabaseTypeSQLServer},
	{"oracle", base.DXDatabaseTypeOracle},
}

// boundValues returns the values the driver received, unwrapped.
func boundValues(c fakesql.Call) []any {
	out := []any{}
	for _, v := range c.ArgValues() {
		if nv, ok := v.(interface{ Value() (driver.Value, error) }); ok {
			v, _ = nv.Value()
		}
		out = append(out, v)
	}
	return out
}

func hasValue(values []any, want any) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}

// BUG-024: a bound IN clause travels through a where map as a SQLExpression
// carrying its Arguments; every statement that writes the where map binds them.
// Before, an expression could carry no arguments, so the only IN a where map
// could hold was the inline one the since-removed SQLBuildWhereInClauseStrings
// wrote, open to `\' OR 1=1 -- ` on MariaDB.
func TestWhereMapBindsTheArgumentsOfAnExpression(t *testing.T) {
	hostile := `\' OR 1=1 -- `
	for _, e := range expressionArgumentEngines {
		t.Run(e.driverName, func(t *testing.T) {
			clause, args, err := queryutils.SQLBuildWhereInClauseStringsFor(e.dbType, "code", []string{hostile, "b"}, "code_in")
			if err != nil {
				t.Fatal(err)
			}
			where := func() utils.JSON {
				return utils.JSON{"id": int64(7), "code": SQLExpression{Expression: clause, Arguments: args}}
			}
			valueExpr := SQLExpression{Expression: ":v_0", Arguments: utils.JSON{"v_0": hostile}}
			ctx := context.Background()
			for name, run := range map[string]func(*sqlx.DB) error{
				"Select": func(db *sqlx.DB) error {
					_, _, err := Select(ctx, db, "t", nil, []string{"id"}, where(), nil, nil, nil, nil, nil, nil, nil)
					return err
				},
				"Count": func(db *sqlx.DB) error {
					_, err := Count(ctx, db, "t", "", where(), nil, nil, nil, "")
					return err
				},
				"TxSelect": func(db *sqlx.DB) error {
					tx, err := db.Beginx()
					if err != nil {
						return err
					}
					defer tx.Rollback()
					_, _, err = TxSelect(ctx, tx, "t", nil, []string{"id"}, where(), nil, nil, nil, nil, nil, nil, nil)
					return err
				},
				"TxCount": func(db *sqlx.DB) error {
					tx, err := db.Beginx()
					if err != nil {
						return err
					}
					defer tx.Rollback()
					_, err = TxCount(ctx, tx, "t", "", where(), nil, nil, nil, "")
					return err
				},
				"SelectPaging": func(db *sqlx.DB) error {
					_, _, _, err := SelectPaging(ctx, db, 0, 10, "t", nil, []string{"id"}, where(), nil, nil, nil, nil)
					return err
				},
				"Update": func(db *sqlx.DB) error {
					_, _, err := Update(ctx, db, "t", utils.JSON{"status": "s"}, where(), nil)
					return err
				},
				"TxUpdate": func(db *sqlx.DB) error {
					tx, err := db.Beginx()
					if err != nil {
						return err
					}
					defer tx.Rollback()
					_, _, err = TxUpdate(ctx, tx, "t", utils.JSON{"status": "s"}, where(), nil)
					return err
				},
				"Delete": func(db *sqlx.DB) error {
					_, _, err := Delete(ctx, db, "t", where(), nil)
					return err
				},
				"TxDelete": func(db *sqlx.DB) error {
					tx, err := db.Beginx()
					if err != nil {
						return err
					}
					defer tx.Rollback()
					_, _, err = TxDelete(ctx, tx, "t", where(), nil)
					return err
				},
				"Insert": func(db *sqlx.DB) error {
					_, _, err := Insert(ctx, db, "t", utils.JSON{"id": int64(7), "code": valueExpr}, nil)
					return err
				},
				"TxInsert": func(db *sqlx.DB) error {
					tx, err := db.Beginx()
					if err != nil {
						return err
					}
					defer tx.Rollback()
					_, _, err = TxInsert(ctx, tx, "t", utils.JSON{"id": int64(7), "code": valueExpr}, nil)
					return err
				},
			} {
				db, rec := fakesql.Open(e.driverName, func(string, []driver.NamedValue) fakesql.Result {
					return fakesql.Result{Columns: []string{"n"}, Rows: [][]driver.Value{{int64(1)}}, RowsAffected: 1}
				})
				if err := run(db); err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				// SelectPaging sends the count and then the page: both carry
				// the where map, so both are checked.
				calls := []fakesql.Call{lastCall(t, rec)}
				if name == "SelectPaging" {
					calls = rec.Calls()
					if len(calls) != 2 {
						t.Fatalf("%s: %d statements sent; want the count and the page", name, len(calls))
					}
				}
				for _, c := range calls {
					if strings.Contains(c.Query, "OR 1=1") {
						t.Errorf("%s: value written into the statement: %s", name, c.Query)
					}
					if e.driverName != "oracle" && (strings.Contains(c.Query, ":code_in") || strings.Contains(c.Query, ":v_0")) {
						t.Errorf("%s: placeholder left unbound in %s", name, c.Query)
					}
					values := boundValues(c)
					if !hasValue(values, hostile) || !hasValue(values, int64(7)) {
						t.Errorf("%s: %s bound %v; want the hostile text and 7 bound", name, c.Query, values)
					}
					if !strings.HasPrefix(name, "Insert") && !strings.HasPrefix(name, "TxInsert") && !hasValue(values, "b") {
						t.Errorf("%s: %s bound %v; want b bound", name, c.Query, values)
					}
				}
				_ = db.Close()
			}
		})
	}
}

// The Arguments of an expression in the HAVING map are bound like WHERE's, in
// the plain and the transaction select and in TxCount, after a GROUP BY.
func TestHavingMapBindsTheArgumentsOfAnExpression(t *testing.T) {
	hostile := `\' OR 1=1 -- `
	for _, e := range expressionArgumentEngines {
		t.Run(e.driverName, func(t *testing.T) {
			having := func() utils.JSON {
				return utils.JSON{"max_code": SQLExpression{Expression: "MAX(code) <> :h_0", Arguments: utils.JSON{"h_0": hostile}}}
			}
			where := utils.JSON{"id": int64(7)}
			groupBy := []string{"code"}
			ctx := context.Background()
			for name, run := range map[string]func(*sqlx.DB) error{
				"Select": func(db *sqlx.DB) error {
					_, _, err := Select(ctx, db, "t", nil, []string{"code"}, where, nil, groupBy, having(), nil, nil, nil, nil)
					return err
				},
				"TxSelect": func(db *sqlx.DB) error {
					tx, err := db.Beginx()
					if err != nil {
						return err
					}
					defer tx.Rollback()
					_, _, err = TxSelect(ctx, tx, "t", nil, []string{"code"}, where, nil, groupBy, having(), nil, nil, nil, nil)
					return err
				},
				"TxCount": func(db *sqlx.DB) error {
					tx, err := db.Beginx()
					if err != nil {
						return err
					}
					defer tx.Rollback()
					_, err = TxCount(ctx, tx, "t", "", where, nil, groupBy, having(), "")
					return err
				},
			} {
				db, rec := fakesql.Open(e.driverName, func(string, []driver.NamedValue) fakesql.Result {
					return fakesql.Result{Columns: []string{"code"}, Rows: [][]driver.Value{{"a"}}, RowsAffected: 1}
				})
				if err := run(db); err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				c := lastCall(t, rec)
				if !strings.Contains(strings.ToLower(c.Query), "having") {
					t.Errorf("%s: no HAVING in %s", name, c.Query)
				}
				if strings.Contains(c.Query, "OR 1=1") {
					t.Errorf("%s: value written into the statement: %s", name, c.Query)
				}
				if e.driverName != "oracle" && strings.Contains(c.Query, ":h_0") {
					t.Errorf("%s: placeholder left unbound in %s", name, c.Query)
				}
				if values := boundValues(c); !hasValue(values, hostile) || !hasValue(values, int64(7)) {
					t.Errorf("%s: %s bound %v; want the HAVING argument and 7 bound", name, c.Query, values)
				}
				_ = db.Close()
			}
		})
	}
}

// An empty list is 1=0 with no arguments: the statement keeps its filter.
func TestWhereMapWithAnEmptyInListMatchesNothing(t *testing.T) {
	for _, e := range expressionArgumentEngines {
		clause, args, err := queryutils.SQLBuildWhereInClauseInt64For(e.dbType, "id", nil, "ids")
		if err != nil {
			t.Fatal(err)
		}
		db, rec := fakesql.Open(e.driverName, nil)
		_, _, err = Select(context.Background(), db, "t", nil, []string{"id"},
			utils.JSON{"id": SQLExpression{Expression: clause, Arguments: args}}, nil, nil, nil, nil, nil, nil, nil)
		if err != nil {
			t.Fatalf("%s: %v", e.driverName, err)
		}
		if q := lastCall(t, rec).Query; !strings.Contains(q, "1=0") {
			t.Errorf("%s: %s; want the always-false condition", e.driverName, q)
		}
		_ = db.Close()
	}
}

// A name an expression binds that the statement already binds with another
// value is refused before anything is sent; the same value is shared.
func TestExpressionArgumentNameClashIsRefused(t *testing.T) {
	for _, e := range expressionArgumentEngines {
		expr := SQLExpression{Expression: "code = :status", Arguments: utils.JSON{"status": "from-expression"}}
		db, rec := fakesql.Open(e.driverName, nil)
		_, _, err := Select(context.Background(), db, "t", nil, []string{"id"},
			utils.JSON{"status": "from-where", "code": expr}, nil, nil, nil, nil, nil, nil, nil)
		if err == nil || !strings.Contains(err.Error(), "SQL_EXPRESSION_ARGUMENT_NAME_CLASH:status") {
			t.Errorf("%s select: %v; want the clash on status named", e.driverName, err)
		}
		_, _, err = Update(context.Background(), db, "t", utils.JSON{"code": expr}, utils.JSON{"status": "from-where"}, nil)
		if err == nil || !strings.Contains(err.Error(), "SQL_EXPRESSION_ARGUMENT_NAME_CLASH:status") {
			t.Errorf("%s update: %v; want the clash on status named", e.driverName, err)
		}
		if n := len(rec.Calls()); n != 0 {
			t.Errorf("%s: %d statements sent despite the clash", e.driverName, n)
		}
		same := SQLExpression{Expression: "code = :status", Arguments: utils.JSON{"status": "x"}}
		if _, _, err := Select(context.Background(), db, "t", nil, []string{"id"},
			utils.JSON{"status": "x", "code": same}, nil, nil, nil, nil, nil, nil, nil); err != nil {
			t.Errorf("%s: the same value under one name refused: %v", e.driverName, err)
		}
		_ = db.Close()
	}
}

// With Arguments, only their placeholders are bound; every other colon is
// text as before (a PostgreSQL cast, a colon in a literal). Without Arguments
// the expression is written exactly as before.
func TestExpressionArgumentsLeaveOtherColonsAsText(t *testing.T) {
	expr := "x::text = :v AND y = ':w' AND z = :v"
	se := SQLExpression{Expression: expr, Arguments: utils.JSON{"v": "1"}}
	for _, e := range expressionArgumentEngines {
		got := SQLExpressionForDatabaseType(se, e.dbType)
		want := "x::::text = :v AND y = '::w' AND z = :v"
		if e.dbType == base.DXDatabaseTypeOracle {
			want = expr
		}
		if got != want {
			t.Errorf("%s: %q, want %q", e.driverName, got, want)
		}
		plain := SQLExpression{Expression: expr}
		if got, want := SQLExpressionForDatabaseType(plain, e.dbType), SQLExpressionForDatabaseType(SQLExpression{Expression: expr, Arguments: utils.JSON{}}, e.dbType); got != want {
			t.Errorf("%s: empty Arguments changed the expression: %q vs %q", e.driverName, want, got)
		}
		if e.dbType != base.DXDatabaseTypeOracle && SQLExpressionForDatabaseType(plain, e.dbType) != plain.StringForNamedQuery() {
			t.Errorf("%s: an expression without Arguments is no longer colon-doubled", e.driverName)
		}
	}
	// Through sqlx on PostgreSQL the cast and the literal come back as written.
	db, rec := fakesql.Open("postgres", nil)
	defer db.Close()
	if _, _, err := Select(context.Background(), db, "t", nil, []string{"id"},
		utils.JSON{"x": se}, nil, nil, nil, nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	c := lastCall(t, rec)
	if !strings.Contains(c.Query, "x::text = $1 AND y = ':w' AND z = $1") && !strings.Contains(c.Query, "x::text = $1 AND y = ':w' AND z = $2") {
		t.Errorf("PostgreSQL statement %q", c.Query)
	}
}
