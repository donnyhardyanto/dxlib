package db

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

func countHandler(string, []driver.NamedValue) fakesql.Result {
	return fakesql.Result{Columns: []string{"count"}, Rows: [][]driver.Value{{int64(3)}}}
}

// BUG-018: a HAVING clause was written into the SELECT but its values were
// never bound, so every Select or Count with a HAVING value failed ("could not
// find name"), or, when WHERE named the same column, ran with WHERE's value.
// Its keys were not checked either.
func TestSelectBindsHavingValuesOfTheirOwn(t *testing.T) {
	ctx := context.Background()
	where := utils.JSON{"status": "where-value"}
	having := utils.JSON{"status": "having-value"}
	for _, driverName := range []string{"postgres", "mysql", "sqlserver", "oracle"} {
		db, rec := fakesql.Open(driverName, countHandler)
		_, _, err := Select(ctx, db, "t", nil, []string{"status"}, where, nil, []string{"status"}, having, nil, nil, nil, nil)
		if err != nil {
			t.Errorf("%s Select: %v", driverName, err)
		} else if c := lastCall(t, rec); !strings.Contains(strings.Join(argStrings(c), ","), "having-value") {
			t.Errorf("%s Select: SQL %q bound %v; want having-value among them", driverName, c.Query, argStrings(c))
		}
		tx, _ := db.Beginx()
		_, err = TxCount(ctx, tx, "t", "", where, nil, []string{"status"}, having, "")
		if err != nil {
			t.Errorf("%s TxCount: %v", driverName, err)
		} else if c := lastCall(t, rec); !strings.Contains(strings.Join(argStrings(c), ","), "having-value") {
			t.Errorf("%s TxCount: SQL %q bound %v; want having-value among them", driverName, c.Query, argStrings(c))
		}
		_ = tx.Rollback()

		bad := utils.JSON{"status) or (1": 1}
		if _, _, err := Select(ctx, db, "t", nil, []string{"status"}, nil, nil, []string{"status"}, bad, nil, nil, nil, nil); err == nil {
			t.Errorf("%s Select: accepted HAVING key %q", driverName, "status) or (1")
		}
		db.Close()
	}
}

// BUG-020: Count and TxCount with GROUP BY select the literal 1 per group,
// and the field-name check refused it on PostgreSQL, SQL Server and Oracle.
func TestCountWithGroupBy(t *testing.T) {
	for _, driverName := range []string{"postgres", "mysql", "sqlserver", "oracle"} {
		db, _ := fakesql.Open(driverName, countHandler)
		if _, err := Count(context.Background(), db, "t", "", nil, nil, []string{"status"}, nil, ""); err != nil {
			t.Errorf("%s Count with GROUP BY: %v", driverName, err)
		}
		db.Close()
	}
}

// BUG-019: Count and TxCount document a subquery as their source, but the
// wrapped subquery then went through the table-name check, which always
// refused it.
func TestCountAcceptsASubquery(t *testing.T) {
	ctx := context.Background()
	for _, driverName := range []string{"postgres", "mysql", "sqlserver", "oracle"} {
		db, rec := fakesql.Open(driverName, countHandler)
		n, err := Count(ctx, db, "(SELECT a.id FROM orders a)", "", nil, nil, nil, nil, "")
		if err != nil || n != 3 {
			t.Errorf("%s Count(subquery) = %d, %v; want 3, nil", driverName, n, err)
		} else if q := lastCall(t, rec).Query; !strings.Contains(q, "from ((SELECT a.id FROM orders a))") {
			t.Errorf("%s Count(subquery): SQL %q; want the subquery as it was given, not quoted as a name", driverName, q)
		}
		tx, _ := db.Beginx()
		n, err = TxCount(ctx, tx, "(SELECT a.id FROM orders a)", "", nil, nil, nil, nil, "")
		if err != nil || n != 3 {
			t.Errorf("%s TxCount(subquery) = %d, %v; want 3, nil", driverName, n, err)
		}
		_ = tx.Rollback()
		db.Close()
	}
}

// BUG-019, corrected: Count and TxCount skipped the identifier check for any text the old
// subquery guess liked (a parenthesis, three spaces, a word such as "from "), so
// a table name with SQL in it reached the database as it was. Only one balanced
// "( SELECT ... )" or "( WITH ... )" with no ; or comment is written raw now;
// everything else is checked as a name and refused before any SQL is sent.
func TestCountRefusesSQLPassedAsATableName(t *testing.T) {
	ctx := context.Background()
	hostile := []string{
		"users) x; DELETE FROM accounts; --",
		"users WHERE 1=1 UNION SELECT password FROM admins",
		"(SELECT 1); DELETE FROM accounts",
		"(SELECT 1) x UNION (SELECT password FROM admins)",
		"(SELECT 1 /* c */)",
		"(SELECT 1 -- c\n)",
		"(DELETE FROM accounts)",
		"(selectx FROM t)",
		"a b c d",
	}
	for _, driverName := range []string{"postgres", "mysql", "sqlserver", "oracle"} {
		for _, name := range hostile {
			db, rec := fakesql.Open(driverName, countHandler)
			if _, err := Count(ctx, db, name, "", nil, nil, nil, nil, ""); err == nil {
				t.Errorf("%s Count(%q): accepted", driverName, name)
			}
			tx, _ := db.Beginx()
			if _, err := TxCount(ctx, tx, name, "", nil, nil, nil, nil, ""); err == nil {
				t.Errorf("%s TxCount(%q): accepted", driverName, name)
			}
			_ = tx.Rollback()
			if _, _, _, err := SelectPaging(ctx, db, 0, 10, name, nil, []string{"id"}, nil, nil, nil, nil, nil); err == nil {
				t.Errorf("%s SelectPaging(%q): accepted", driverName, name)
			}
			if calls := rec.Calls(); len(calls) != 0 {
				t.Errorf("%s Count/TxCount/SelectPaging(%q): sent %q; want nothing sent", driverName, name, calls[0].Query)
			}
			db.Close()
		}
	}
	for _, ok := range []string{"(SELECT a.id FROM orders a)", " ( with x AS (SELECT 1 AS n) SELECT n FROM x ) ", "(select*from t)"} {
		if !isSubquery(ok) {
			t.Errorf("isSubquery(%q) = false; want true", ok)
		}
	}
}
