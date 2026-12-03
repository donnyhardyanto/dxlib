package tables

import (
	"context"
	"database/sql/driver"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
)

// BUG-038: executeEncryptedPaging divided the row count by rowPerPage, so a
// request with row_per_page 0 panicked with an integer divide by zero. It now
// answers as the plain paging path does: every row, total pages 0.
func TestEncryptedPagingWithZeroRowsPerPage(t *testing.T) {
	h := func(string, []driver.NamedValue) fakesql.Result {
		return fakesql.Result{Columns: []string{"count"}, Rows: [][]driver.Value{{int64(5)}}}
	}
	db, _ := fakesql.Open("postgres", h)
	defer db.Close()
	tx, err := db.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	dtx := &databases.DXDatabaseTx{Tx: tx}

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panicked: %v", r)
		}
	}()
	r, err := executeEncryptedPaging(context.Background(), dtx, "t", base.DXDatabaseTypePostgreSQL, []string{"id"}, nil, "", nil, "", 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if r.TotalPages != 0 || r.TotalRows != 5 {
		t.Errorf("got %+v; want TotalRows 5, TotalPages 0", r)
	}
}
