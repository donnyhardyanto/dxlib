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

// BUG-141: an UpdateQueryBuilder with no WHERE condition wrote an UPDATE with
// no WHERE clause and changed every row. UpdateWithUpdateQueryBuilder2 and its
// transaction twin now refuse it, naming the table, before anything is sent:
// on Oracle with returning fields that includes the SELECT before the update.
func TestBuilderUpdateRefusesAnEmptyWhere(t *testing.T) {
	ctx := context.Background()
	for _, driverName := range []string{"postgres", "mariadb", "sqlserver", "oracle"} {
		dbType := base.StringToDXDatabaseType(driverName)
		for _, returning := range [][]string{nil, {"status"}} {
			qb := func() *builder.UpdateQueryBuilder {
				u := builder.NewUpdateQueryBuilderWithSource(dbType, "orders").Set("status", "new")
				if returning != nil {
					u.Returning(returning...)
				}
				return u
			}
			db, rec := fakesql.Open(driverName, nil)
			_, _, err := UpdateWithUpdateQueryBuilder2(ctx, db, qb())
			check := func(name string, err error) {
				t.Helper()
				if err == nil || !strings.Contains(err.Error(), "UPDATE without WHERE clause is not allowed: table=orders") {
					t.Errorf("%s %s returning=%v: %v; want the refusal naming table=orders", driverName, name, returning, err)
				}
			}
			check("UpdateWithUpdateQueryBuilder2", err)
			tx, err := db.Beginx()
			if err != nil {
				t.Fatal(err)
			}
			_, _, err = TxUpdateWithUpdateQueryBuilder2(ctx, &databases.DXDatabaseTx{Tx: tx}, qb())
			check("TxUpdateWithUpdateQueryBuilder2", err)
			_ = tx.Rollback()
			if calls := rec.Calls(); len(calls) != 0 {
				t.Errorf("%s returning=%v: sent %q; want nothing sent", driverName, returning, calls[0].Query)
			}
			db.Close()

			if _, _, err := buildUpdateSQL(driverName, qb()); err == nil {
				t.Errorf("%s buildUpdateSQL: built an UPDATE with no WHERE", driverName)
			}
		}
	}
}

// BUG-140: the builder's SQL Server update returns the values after the
// update, OUTPUT INSERTED, between SET and WHERE, like Update in package db.
func TestBuilderUpdateOutputsInsertedOnSQLServer(t *testing.T) {
	qb := builder.NewUpdateQueryBuilderWithSource(base.DXDatabaseTypeSQLServer, "orders").
		Set("status", "new").Where("id", 1).Returning("status")
	query, _, err := buildUpdateSQL("sqlserver", qb)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(query, "OUTPUT INSERTED.") || strings.Contains(query, "DELETED.") {
		t.Errorf("SQL %q; want OUTPUT INSERTED and no DELETED", query)
	}
	if strings.Index(query, "OUTPUT") > strings.Index(query, " WHERE ") {
		t.Errorf("SQL %q; want OUTPUT before WHERE", query)
	}
}
