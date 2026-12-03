package databases

import (
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
)

// BUG-012: the encrypted select read a result set that broke mid-stream as a
// complete, successful result.
func TestExecuteEncryptedSelectReportsAnErrorRaisedMidStream(t *testing.T) {
	midStream := errors.New("connection reset by peer")
	h := func(string, []driver.NamedValue) fakesql.Result {
		return fakesql.Result{Columns: []string{"id"}, Rows: [][]driver.Value{{int64(1)}}, RowsErr: midStream}
	}
	db, _ := fakesql.Open("postgres", h)
	defer db.Close()
	tx, err := db.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	dtx := &DXDatabaseTx{Tx: tx}

	r, err := dtx.executeEncryptedSelect("t", base.DXDatabaseTypePostgreSQL, []string{"id"}, nil, nil, nil, nil)
	if err == nil || !strings.Contains(err.Error(), midStream.Error()) {
		t.Fatalf("executeEncryptedSelect: err = %v, rows = %v; want the mid-stream error", err, r)
	}
}
