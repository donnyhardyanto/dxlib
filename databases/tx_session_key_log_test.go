package databases

import (
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/models"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/log"
)

// For key source Raw the source value is the key itself. TxSetSessionKey
// logged the source value on every call, so a raw key reached the log; no
// log line may hold it.
func TestTxSetSessionKeyDoesNotLogARawKey(t *testing.T) {
	const rawKey = "raw-key-that-must-not-be-logged"
	prev := log.OnError
	t.Cleanup(func() { log.OnError = prev })
	var logged []string
	log.OnError = func(l *log.DXLog, errPrev error, severity log.DXLogLevel, location string, text string, stack string) error {
		logged = append(logged, text+" "+stack)
		return nil
	}

	for _, dbType := range []base.DXDatabaseType{base.DXDatabaseTypePostgreSQL, base.DXDatabaseTypeOracle} {
		h := func(string, []driver.NamedValue) fakesql.Result { return fakesql.Result{RowsAffected: 1} }
		sqldb, _ := fakesql.Open("oracle", h)
		tx, err := sqldb.Beginx()
		if err != nil {
			t.Fatal(err)
		}
		dtx := &DXDatabaseTx{Tx: tx}
		if err := dtx.TxSetSessionKey(dbType, models.ModelDBKeySourceRaw, rawKey, "app.encryption_key"); err != nil {
			t.Fatalf("%s: TxSetSessionKey: %v", dbType, err)
		}
		_ = tx.Rollback()
		_ = sqldb.Close()
	}
	if len(logged) == 0 {
		t.Fatal("no log line was written; the test does not see the log")
	}
	for _, line := range logged {
		if strings.Contains(line, rawKey) {
			t.Errorf("a log line holds the raw key: %q", line)
		}
	}
}
