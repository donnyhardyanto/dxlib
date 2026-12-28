package query

import (
	"context"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/databases/db/query/builder"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
)

// A DeleteQueryBuilder with no WHERE condition must be refused before anything
// is sent, as the update builder and db.Delete refuse it (BUG-141): the
// statement would delete every row of the table.
func TestBuilderDeleteRefusesAnEmptyWhere(t *testing.T) {
	ctx := context.Background()
	for _, driverName := range []string{"postgres", "mariadb", "sqlserver", "oracle"} {
		dbType := base.StringToDXDatabaseType(driverName)
		qb := func() *builder.DeleteQueryBuilder {
			return builder.NewDeleteQueryBuilderWithSource(dbType, "orders")
		}
		// Oracle sends a SELECT before a DELETE with returning fields.
		returning := func() *builder.DeleteQueryBuilder { return qb().Returning("id") }
		db, rec := fakesql.Open(driverName, nil)
		check := func(name string, err error) {
			t.Helper()
			if err == nil || !strings.Contains(err.Error(), "table=orders") {
				t.Errorf("%s %s: error %v; want a refusal naming table=orders", driverName, name, err)
			}
		}
		_, _, err := DeleteWithDeleteQueryBuilder2(ctx, db, qb())
		check("DeleteWithDeleteQueryBuilder2", err)
		_, _, err = DeleteWithDeleteQueryBuilder2(ctx, db, returning())
		check("DeleteWithDeleteQueryBuilder2 with returning fields", err)
		tx, err := db.Beginx()
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = TxDeleteWithDeleteQueryBuilder2(ctx, &databases.DXDatabaseTx{Tx: tx}, qb())
		check("TxDeleteWithDeleteQueryBuilder2", err)
		_, _, err = TxDeleteWithDeleteQueryBuilder2(ctx, &databases.DXDatabaseTx{Tx: tx}, returning())
		check("TxDeleteWithDeleteQueryBuilder2 with returning fields", err)
		_ = tx.Rollback()
		for _, c := range rec.Calls() {
			t.Errorf("%s: sent %q; want nothing sent", driverName, c.Query)
		}
		_ = db.Close()
	}
}
