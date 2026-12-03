package base

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
)

// BUG-012: a result set that broke after its first rows came back as a
// complete, successful result.
func TestBaseQueryRows2ReportsAnErrorRaisedMidStream(t *testing.T) {
	midStream := errors.New("connection reset by peer")
	h := func(string, []driver.NamedValue) fakesql.Result {
		return fakesql.Result{Columns: []string{"id"}, Rows: [][]driver.Value{{int64(1)}}, RowsErr: midStream}
	}
	db, _ := fakesql.Open("postgres", h)
	defer db.Close()

	for _, arg := range []any{nil, []any{}, []any{1}} {
		_, r, err := BaseQueryRows2(context.Background(), db, "SELECT id FROM t", arg, nil)
		if err == nil || !strings.Contains(err.Error(), midStream.Error()) {
			t.Fatalf("BaseQueryRows2(arg %v): err = %v, rows = %v; want the mid-stream error", arg, err, r)
		}
	}

	tx, err := db.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	dtx := &databases.DXDatabaseTx{Tx: tx}
	_, r, err := TxBaseQueryRows2(context.Background(), dtx, "SELECT id FROM t", nil, nil)
	if err == nil || !strings.Contains(err.Error(), midStream.Error()) {
		t.Fatalf("TxBaseQueryRows2: err = %v, rows = %v; want the mid-stream error", err, r)
	}
}
