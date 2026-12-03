package db

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/internal/fakesql"
)

var errMidStream = errors.New("connection reset by peer")

// BUG-012: a result set that broke after its first rows came back as a
// complete, successful result.
func TestRawQueryRowsReportsAnErrorRaisedMidStream(t *testing.T) {
	h := func(string, []driver.NamedValue) fakesql.Result {
		return fakesql.Result{Columns: []string{"id"}, Rows: [][]driver.Value{{int64(1)}}, RowsErr: errMidStream}
	}
	db, _ := fakesql.Open("postgres", h)
	defer db.Close()

	_, r, err := RawQueryRows(context.Background(), db, nil, "SELECT id FROM t", nil)
	if err == nil || !strings.Contains(err.Error(), errMidStream.Error()) {
		t.Fatalf("RawQueryRows: err = %v, rows = %v; want the mid-stream error", err, r)
	}

	tx, err := db.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	_, r, err = RawTxQueryRows(context.Background(), tx, nil, "SELECT id FROM t", nil)
	if err == nil || !strings.Contains(err.Error(), errMidStream.Error()) {
		t.Fatalf("RawTxQueryRows: err = %v, rows = %v; want the mid-stream error", err, r)
	}
}

// BUG-011: SelectPaging called err.Error() on a nil error when the commit
// failed, which panicked, and the commit error never reached the caller.
func TestSelectPagingReturnsTheCommitError(t *testing.T) {
	h := func(q string, _ []driver.NamedValue) fakesql.Result {
		if strings.Contains(strings.ToLower(q), "count(") {
			return fakesql.Result{Columns: []string{"count"}, Rows: [][]driver.Value{{int64(1)}}}
		}
		return fakesql.Result{Columns: []string{"id"}, Rows: [][]driver.Value{{int64(1)}}}
	}
	db, rec := fakesql.Open("postgres", h)
	defer db.Close()
	rec.CommitErr = errors.New("commit refused: serialization failure")

	var err error
	func() {
		defer func() {
			if p := recover(); p != nil {
				t.Fatalf("SelectPaging panicked: %v", p)
			}
		}()
		_, _, _, err = SelectPaging(context.Background(), db, 0, 10, "t", nil, []string{"id"}, nil, nil, nil, nil, map[string]string{"id": "asc"})
	}()
	if err == nil || !strings.Contains(err.Error(), "serialization failure") {
		t.Fatalf("SelectPaging: err = %v; want the commit error", err)
	}
}
