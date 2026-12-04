package query

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	databaseDb "github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/databases/db/query/builder"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

// groupedHandler answers like a database: a COUNT over a GROUP BY that is not
// wrapped returns one row per group (sizes 5, 2, 1); a wrapped one returns the
// number of groups.
func groupedHandler(q string, _ []driver.NamedValue) fakesql.Result {
	if strings.HasPrefix(q, "SELECT COUNT(*) AS count FROM (") || !strings.Contains(q, "GROUP BY") {
		return fakesql.Result{Columns: []string{"count"}, Rows: [][]driver.Value{{int64(3)}}}
	}
	return fakesql.Result{Columns: []string{"count"}, Rows: [][]driver.Value{{int64(5)}, {int64(2)}, {int64(1)}}}
}

func groupedBuilder(driverName string) *builder.SelectQueryBuilder {
	return builder.NewSelectQueryBuilderWithSource(base.StringToDXDatabaseType(driverName), "orders").GroupBy("customer_id")
}

// BUG-026: CountWithSelectQueryBuilder2 with a GROUP BY returned the size of
// the first group instead of the number of groups, and the transaction
// variant, which wraps the grouped query, wrote "AS _grouped", which Oracle
// refuses twice (no AS before a table alias, no leading underscore).
func TestCountWithGroupByCountsTheGroups(t *testing.T) {
	ctx := context.Background()
	for _, driverName := range []string{"postgres", "mariadb", "sqlserver", "oracle"} {
		db, rec := fakesql.Open(driverName, groupedHandler)
		n, err := CountWithSelectQueryBuilder2(ctx, db, groupedBuilder(driverName))
		if err != nil || n != 3 {
			t.Errorf("%s Count: %d, %v; want 3 groups. SQL: %v", driverName, n, err, rec.Calls())
		}
		tx, err := db.Beginx()
		if err != nil {
			t.Fatal(err)
		}
		n, err = TxCountWithSelectQueryBuilder2(ctx, &databases.DXDatabaseTx{Tx: tx}, groupedBuilder(driverName))
		if err != nil || n != 3 {
			t.Errorf("%s TxCount: %d, %v; want 3 groups", driverName, n, err)
		}
		_ = tx.Rollback()
		if driverName == "oracle" {
			for _, c := range rec.Calls() {
				if strings.Contains(c.Query, "AS _grouped") || strings.Contains(c.Query, ") AS grouped_count") {
					t.Errorf("oracle: table alias written with AS: %q", c.Query)
				}
			}
		}
		_ = db.Close()
	}
}

// BUG-027: WithCTE stored its WITH clause, but no select or count built from
// the builder ever wrote it, so a query over the CTE name ran against a table
// of that name, or failed.
func TestSelectAndCountWriteTheirCTEs(t *testing.T) {
	ctx := context.Background()
	db, rec := fakesql.Open("postgres", groupedHandler)
	defer db.Close()
	qb := func() *builder.SelectQueryBuilder {
		return builder.NewSelectQueryBuilderWithSource(base.DXDatabaseTypePostgreSQL, "recent").
			WithCTE("recent", nil, "SELECT * FROM orders WHERE created_at > now() - interval '1 day'")
	}
	if _, _, err := SelectWithSelectQueryBuilder2(ctx, db, qb(), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := CountWithSelectQueryBuilder2(ctx, db, qb()); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	dtx := &databases.DXDatabaseTx{Tx: tx}
	if _, _, err := TxSelectWithSelectQueryBuilder2(ctx, dtx, qb(), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := TxCountWithSelectQueryBuilder2(ctx, dtx, qb()); err != nil {
		t.Fatal(err)
	}
	calls := rec.Calls()
	if len(calls) != 4 {
		t.Fatalf("%d statements, want 4: %v", len(calls), calls)
	}
	for _, c := range calls {
		if !strings.HasPrefix(c.Query, `WITH "recent" AS (`) {
			t.Errorf("CTE not written: %q", c.Query)
		}
	}
}

// BUG-024: an expression set by the update and insert builders brings its
// Arguments into the statement, and a name the statement already binds with
// another value is refused.
func TestBuilderExpressionArgumentsAreBound(t *testing.T) {
	for _, driverName := range []string{"postgres", "mariadb", "sqlserver", "oracle"} {
		dbType := base.StringToDXDatabaseType(driverName)
		expr := databaseDb.SQLExpression{Expression: "UPPER(:v_0)", Arguments: utils.JSON{"v_0": "x"}}

		u := builder.NewUpdateQueryBuilderWithSource(dbType, "t").Set("code", expr).Where("id", 1)
		query, args, err := buildUpdateSQL(driverName, u)
		if err != nil {
			t.Fatalf("%s update: %v", driverName, err)
		}
		if args["v_0"] != "x" || !strings.Contains(query, ":v_0") {
			t.Errorf("%s update: %s %v; want v_0 bound", driverName, query, args)
		}

		i := builder.NewInsertQueryBuilderWithSource(dbType, "t").Set("code", expr).Set("id", 1)
		query, args, err = buildInsertSQL(driverName, i)
		if err != nil {
			t.Fatalf("%s insert: %v", driverName, err)
		}
		if args["v_0"] != "x" || !strings.Contains(query, ":v_0") {
			t.Errorf("%s insert: %s %v; want v_0 bound", driverName, query, args)
		}

		clash := databaseDb.SQLExpression{Expression: "UPPER(:id)", Arguments: utils.JSON{"id": "other"}}
		i = builder.NewInsertQueryBuilderWithSource(dbType, "t").Set("code", clash).Set("id", 1)
		if _, _, err = buildInsertSQL(driverName, i); err == nil || !strings.Contains(err.Error(), "SQL_EXPRESSION_ARGUMENT_NAME_CLASH:id") {
			t.Errorf("%s insert clash: %v; want it refused", driverName, err)
		}
	}
}
