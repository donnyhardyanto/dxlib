package db

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

// havingFilterHandler answers a grouped count like a database holding three
// groups of which one passes the HAVING condition: three rows without HAVING,
// one row with it.
func havingFilterHandler(query string, _ []driver.NamedValue) fakesql.Result {
	if strings.Contains(strings.ToLower(query), " having ") {
		return fakesql.Result{Columns: []string{"x"}, Rows: [][]driver.Value{{int64(1)}}}
	}
	return fakesql.Result{Columns: []string{"x"}, Rows: [][]driver.Value{{int64(1)}, {int64(1)}, {int64(1)}}}
}

// BUG-142: Count took its HAVING as a string and never used it, so a grouped
// count counted every group; TxCount took a map and bound it. Count now takes
// the same map and binds it: the statement carries the HAVING condition and
// its value, and the count is the number of groups that pass.
func TestCountBindsHaving(t *testing.T) {
	ctx := context.Background()
	having := func() utils.JSON {
		return utils.JSON{"c": SQLExpression{Expression: "count(*) > :min_orders", Arguments: utils.JSON{"min_orders": int64(5)}}}
	}
	for _, driverName := range []string{"postgres", "mysql", "sqlserver", "oracle"} {
		t.Run(driverName, func(t *testing.T) {
			db, rec := fakesql.Open(driverName, havingFilterHandler)
			defer db.Close()

			n, err := Count(ctx, db, "orders", "", nil, nil, []string{"customer_id"}, nil, "")
			if err != nil || n != 3 {
				t.Fatalf("Count without HAVING = %d, %v; want 3 groups", n, err)
			}

			n, err = Count(ctx, db, "orders", "", nil, nil, []string{"customer_id"}, having(), "")
			if err != nil || n != 1 {
				t.Fatalf("Count with HAVING = %d, %v; want the 1 group that passes", n, err)
			}
			c := lastCall(t, rec)
			if !strings.Contains(strings.ToLower(c.Query), " having count(*) > ") {
				t.Errorf("Count: SQL %q; want the HAVING condition", c.Query)
			}
			if args := strings.Join(argStrings(c), ","); !strings.Contains(args, "5") {
				t.Errorf("Count: bound [%s]; want min_orders=5", args)
			}

			tx, err := db.Beginx()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			txN, err := TxCount(ctx, tx, "orders", "", nil, nil, []string{"customer_id"}, having(), "")
			if err != nil || txN != n {
				t.Errorf("TxCount with HAVING = %d, %v; want %d, as Count", txN, err, n)
			}
			if txQ := lastCall(t, rec).Query; txQ != c.Query {
				t.Errorf("TxCount SQL %q differs from Count SQL %q", txQ, c.Query)
			}
		})
	}
}
