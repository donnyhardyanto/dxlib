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

func upsertHandler(q string, _ []driver.NamedValue) fakesql.Result {
	if strings.Contains(q, "was_inserted") {
		return fakesql.Result{Columns: []string{"id", "was_inserted"}, Rows: [][]driver.Value{{int64(7), true}}}
	}
	if strings.Contains(q, "MERGE") {
		return fakesql.Result{Columns: []string{"id", "action"}, Rows: [][]driver.Value{{int64(7), "INSERT"}}}
	}
	return fakesql.Result{RowsAffected: 1, LastInsertID: 7}
}

// BUG-017: Upsert merged insertData, updateData and whereKeys into one
// parameter map. The INSERT took updateData's value for a column in both, the
// UPDATE took the INSERT's value (EXCLUDED/VALUES/src) instead of updateData's,
// and a column only in updateData was set to NULL (PostgreSQL, MariaDB) or
// named a column the MERGE source does not have (SQL Server).
func TestUpsertBindsInsertAndUpdateValuesApart(t *testing.T) {
	insert := utils.JSON{"code": "A", "name": "name-on-insert"}
	update := utils.JSON{"name": "name-on-update", "note": "note-on-update"}
	where := utils.JSON{"code": "A"}
	for _, driverName := range []string{"postgres", "mysql", "sqlserver", "oracle"} {
		t.Run(driverName, func(t *testing.T) {
			for _, viaTx := range []bool{false, true} {
				db, rec := fakesql.Open(driverName, upsertHandler)
				var err error
				if viaTx {
					var tx *sqlx.Tx
					tx, err = db.Beginx()
					if err != nil {
						t.Fatal(err)
					}
					_, _, _, err = TxUpsert(context.Background(), tx, "t", insert, update, where, "id")
					_ = tx.Rollback()
				} else {
					_, _, _, err = Upsert(context.Background(), db, "t", insert, update, where, "id")
				}
				if err != nil {
					t.Fatalf("tx=%v: %v", viaTx, err)
				}
				c := lastCall(t, rec)
				args := strings.Join(argStrings(c), ",")
				for _, want := range []string{"name-on-insert", "name-on-update", "note-on-update"} {
					if !strings.Contains(args, want) {
						t.Errorf("tx=%v: SQL %q bound [%s]; want %s among them", viaTx, c.Query, args, want)
					}
				}
				db.Close()
			}
		})
	}
}
