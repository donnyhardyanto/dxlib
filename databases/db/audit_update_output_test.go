package db

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/jmoiron/sqlx"
)

// rowAfterOrBeforeUpdate answers an UPDATE that returns rows the way the
// engine would: on SQL Server OUTPUT INSERTED.<col> gives the value after the
// update and OUTPUT DELETED.<col> the value before; RETURNING on PostgreSQL
// and MariaDB gives the value after.
func rowAfterOrBeforeUpdate(query string, _ []driver.NamedValue) fakesql.Result {
	status := "new"
	if strings.Contains(query, "DELETED.") {
		status = "old"
	}
	return fakesql.Result{Columns: []string{"status"}, Rows: [][]driver.Value{{status}}, RowsAffected: 1}
}

// BUG-140: Update and TxUpdate with returning fields wrote OUTPUT DELETED.* on
// SQL Server, so they gave the values before the update while RETURNING on
// PostgreSQL and MariaDB gives the values after. Every engine that returns rows
// now returns the row as the update left it; Oracle still refuses returning
// fields on an update, by name.
func TestUpdateReturnsTheValuesAfterTheUpdate(t *testing.T) {
	ctx := context.Background()
	set := utils.JSON{"status": "new"}
	where := utils.JSON{"id": 1}
	for _, driverName := range []string{"postgres", "mysql", "sqlserver", "oracle"} {
		t.Run(driverName, func(t *testing.T) {
			run := map[string]func(*sqlx.DB) ([]utils.JSON, error){
				"Update": func(db *sqlx.DB) ([]utils.JSON, error) {
					_, rows, err := Update(ctx, db, "t", set, where, []string{"status"})
					return rows, err
				},
				"TxUpdate": func(db *sqlx.DB) ([]utils.JSON, error) {
					tx, err := db.Beginx()
					if err != nil {
						return nil, err
					}
					defer tx.Rollback()
					_, rows, err := TxUpdate(ctx, tx, "t", set, where, []string{"status"})
					return rows, err
				},
			}
			for name, call := range run {
				db, rec := fakesql.Open(driverName, rowAfterOrBeforeUpdate)
				rows, err := call(db)
				db.Close()
				if driverName == "oracle" {
					if err == nil || !strings.Contains(err.Error(), "Oracle RETURNING INTO for UPDATE not implemented") {
						t.Errorf("%s: %v; want the named refusal of returning fields on Oracle", name, err)
					}
					continue
				}
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				q := lastCall(t, rec).Query
				if driverName == "sqlserver" && !strings.Contains(q, "OUTPUT INSERTED.status") {
					t.Errorf("%s: SQL %q; want OUTPUT INSERTED.status", name, q)
				}
				if strings.Contains(q, "DELETED.") {
					t.Errorf("%s: SQL %q returns the values before the update", name, q)
				}
				if len(rows) != 1 || rows[0]["status"] != "new" {
					t.Errorf("%s: returned %v; want the value after the update, status=new", name, rows)
				}
			}
		})
	}
}
