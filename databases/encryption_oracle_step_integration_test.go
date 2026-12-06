//go:build integration

package databases

import (
	"bytes"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-151's one-time step on a live Oracle, as the application user dxapp:
// a row the old statements wrote (the plain value's bytes) is encrypted once
// by TxEncryptOraclePlainRows, a row already encrypted and a NULL row are
// left alone, a second run encrypts nothing, and a run with a wrong key
// changes nothing and names neither key.
func TestDatabasesOracleEncryptPlainRowsOnLive(t *testing.T) {
	app, _ := oracleITPeopleSetup(t)
	defs := oracleITDefs(oracleITKeyEntry)
	const plainValue, newValue = "Ada Lovelace 1815", "Grace Hopper 1906 é"

	write := oracleITTx(t, app)
	// Row 1 as the old statements wrote it.
	if _, err := write.Tx.Exec("INSERT INTO "+oracleITTable+" (id, name_encrypted) VALUES (:1, UTL_RAW.CAST_TO_RAW(:2))", int64(1), plainValue); err != nil {
		t.Fatalf("old-shape insert: %v", err)
	}
	if _, _, err := write.InsertWithEncryption(oracleITTable, utils.JSON{"id": int64(2), "name": newValue}, defs, nil); err != nil {
		t.Fatalf("InsertWithEncryption: %v", err)
	}
	if _, err := write.Tx.Exec("INSERT INTO "+oracleITTable+" (id) VALUES (:1)", int64(3)); err != nil {
		t.Fatalf("NULL row insert: %v", err)
	}
	if err := write.Tx.Commit(); err != nil {
		t.Fatal(err)
	}

	stored := func(id int64) []byte {
		t.Helper()
		var b []byte
		if err := app.QueryRow("SELECT name_encrypted FROM "+oracleITTable+" WHERE id = :1", id).Scan(&b); err != nil {
			t.Fatalf("read row %d: %v", id, err)
		}
		return b
	}
	row2 := stored(2)

	// The plain row makes a read fail with the package's own error.
	read := oracleITTx(t, app)
	if _, err := read.SelectWithEncryption(oracleITTable, []string{"id"}, defs, nil, nil, nil); err == nil || !strings.Contains(err.Error(), "ORA-20145") {
		t.Fatalf("a read over a plain row: %v; want ORA-20145", err)
	}

	// A wrong key changes nothing, and its error names neither key.
	wrong := oracleITTx(t, app)
	n, err := wrong.TxEncryptOraclePlainRows(oracleITTable, oracleITDefs(oracleITWrongEnt))
	if err == nil || !strings.Contains(err.Error(), "MODEL_ORACLE_ENCRYPTED_ROWS_DO_NOT_VERIFY") || !strings.Contains(err.Error(), "1 rows") {
		t.Fatalf("the step with a wrong key: %d, %v; want the refusal naming 1 row", n, err)
	}
	if strings.Contains(err.Error(), oracleITWrongKey) || strings.Contains(err.Error(), oracleITKey) {
		t.Errorf("the refusal holds a key: %v", err)
	}
	t.Logf("the step with a wrong key: %v", err)
	_ = wrong.Tx.Rollback()
	if !bytes.Equal(stored(1), []byte(plainValue)) || !bytes.Equal(stored(2), row2) {
		t.Fatal("the refused step changed a row")
	}

	// The step encrypts the plain row once.
	step := oracleITTx(t, app)
	n, err = step.TxEncryptOraclePlainRows(oracleITTable, defs)
	if err != nil || n != 1 {
		t.Fatalf("the one-time step: %d, %v; want 1 row", n, err)
	}
	if err := step.Tx.Commit(); err != nil {
		t.Fatal(err)
	}
	row1 := stored(1)
	if bytes.Contains(row1, []byte("Lovelace")) {
		t.Errorf("after the step row 1 holds the plain value: % x", row1)
	}
	if !bytes.Equal(stored(2), row2) {
		t.Error("the step changed a row already encrypted")
	}
	var nullRow []byte
	if err := app.QueryRow("SELECT name_encrypted FROM " + oracleITTable + " WHERE id = 3").Scan(&nullRow); err != nil || nullRow != nil {
		t.Errorf("the NULL row holds % x, %v; want NULL", nullRow, err)
	}

	again := oracleITTx(t, app)
	if n, err := again.TxEncryptOraclePlainRows(oracleITTable, defs); err != nil || n != 0 {
		t.Fatalf("the second run of the step: %d, %v; want 0 rows", n, err)
	}
	_ = again.Tx.Rollback()
	if !bytes.Equal(stored(1), row1) || !bytes.Equal(stored(2), row2) {
		t.Error("the second run of the step changed a row")
	}

	// Every row reads back with the key.
	check := oracleITTx(t, app)
	rows, err := check.SelectWithEncryption(oracleITTable, []string{"id"}, defs, nil, nil, nil)
	if err != nil {
		t.Fatalf("read after the step: %v", err)
	}
	got := map[string]sql.NullString{}
	for _, r := range rows {
		v := oracleITField(r, "name")
		s, ok := v.(string)
		got[fmt.Sprint(oracleITField(r, "id"))] = sql.NullString{String: s, Valid: ok}
	}
	for id, want := range map[string]sql.NullString{"1": {String: plainValue, Valid: true}, "2": {String: newValue, Valid: true}, "3": {}} {
		if got[id] != want {
			t.Errorf("row %s reads %q (valid %v); want %q (valid %v)", id, got[id].String, got[id].Valid, want.String, want.Valid)
		}
	}
}
