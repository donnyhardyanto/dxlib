package databases

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/internal/fakesql"
)

func txDeleteOn(t *testing.T, h fakesql.Handler) *DXDatabaseTx {
	t.Helper()
	db, _ := fakesql.Open("postgres", h)
	t.Cleanup(func() { _ = db.Close() })
	tx, err := db.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	return &DXDatabaseTx{Tx: tx}
}

// A delete in a transaction that succeeds hands back its result. It handed
// back nil, so a caller asking how many rows went (login_system's unregister,
// on every logout and expiry) panicked on a nil sql.Result.
func TestTxDeleteReturnsTheResultOfADelete(t *testing.T) {
	dtx := txDeleteOn(t, func(string, []driver.NamedValue) fakesql.Result {
		return fakesql.Result{RowsAffected: 1}
	})
	result, _, err := dtx.TxDelete(context.Background(), "t", map[string]any{"id": int64(1)}, nil)
	if err != nil {
		t.Fatalf("TxDelete: %v", err)
	}
	if result == nil {
		t.Fatal("TxDelete returned a nil result for a delete that succeeded")
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		t.Errorf("RowsAffected = %d, %v; want 1, nil", n, err)
	}
}

// A delete that fails returns its error. It was dropped, so the transaction
// went on and committed as if the row were gone.
func TestTxDeleteReturnsTheErrorOfAFailedDelete(t *testing.T) {
	refused := errors.New("delete refused by the test")
	dtx := txDeleteOn(t, func(string, []driver.NamedValue) fakesql.Result {
		return fakesql.Result{Err: refused}
	})
	_, _, err := dtx.TxDelete(context.Background(), "t", map[string]any{"id": int64(1)}, nil)
	if err == nil || !strings.Contains(err.Error(), refused.Error()) {
		t.Fatalf("TxDelete = %v, want the driver's error %q", err, refused)
	}
}
