package tables

import (
	"context"
	"database/sql/driver"
	"testing"

	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
)

// BUG-040: the insert paths that hand back the new row id read it with the
// error discarded, so a RETURNING row without a readable id (Oracle answers an
// empty string where the driver reported no value) gave the caller id 0 and a
// nil error, as InsertReturningId did before bfbef7f.
func TestReturningIdReportsAnIdItCouldNotRead(t *testing.T) {
	h := func(string, []driver.NamedValue) fakesql.Result {
		return fakesql.Result{Columns: []string{"id"}, Rows: [][]driver.Value{{""}}}
	}
	tbl := &DXRawTable{TableNameDirect: "t", FieldNameForRowId: "id"}
	for name, insert := range map[string]func(dtx *databases.DXDatabaseTx) (int64, error){
		"TxInsertAutoReturningId": func(dtx *databases.DXDatabaseTx) (int64, error) {
			return tbl.TxInsertAutoReturningId(dtx, map[string]any{"a": 1})
		},
	} {
		db, _ := fakesql.Open("postgres", h)
		tx, err := db.Beginx()
		if err != nil {
			t.Fatal(err)
		}
		id, err := insert(&databases.DXDatabaseTx{Tx: tx, Ctx: context.Background()})
		if err == nil {
			t.Errorf("%s: id %d with a nil error; want the read error", name, id)
		}
		_ = tx.Rollback()
		_ = db.Close()
	}
}
