//go:build integration

package databases

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-156 on a live Oracle, as the application user dxapp: InsertWithEncryption
// and UpdateWithEncryption with RETURNING field names give back the values of
// the row they wrote, the generated hash included, and the row is stored.
func TestDatabasesOracleEncryptedReturningOnLive(t *testing.T) {
	app, _ := oracleITPeopleSetup(t)
	defs := oracleITDefs(oracleITKeyEntry)
	const first, second = "Ada Lovelace 1815", "Grace Hopper 1906 é"
	dtx := oracleITTx(t, app)

	_, inserted, err := dtx.InsertWithEncryption(oracleITTable, utils.JSON{"id": int64(7), "name": first}, defs, []string{"id", "name_hash"})
	if err != nil {
		t.Fatalf("InsertWithEncryption with RETURNING id, name_hash: %v", err)
	}
	if got := fmt.Sprint(oracleITReturnField(inserted, "id")); got != "7" {
		t.Errorf("InsertWithEncryption returned id %q (row %v); want 7", got, inserted)
	}
	if want := sha256.Sum256([]byte(oracleITSalt + first)); !bytes.Equal(oracleITBytes(oracleITReturnField(inserted, "name_hash")), want[:]) {
		t.Errorf("InsertWithEncryption returned name_hash %v; want %x, the salted hash", oracleITReturnField(inserted, "name_hash"), want)
	}

	_, updated, err := dtx.UpdateWithEncryption(oracleITTable, utils.JSON{"name": second}, defs, utils.JSON{"id": int64(7)}, []string{"id", "name_hash"})
	if err != nil {
		t.Fatalf("UpdateWithEncryption with RETURNING id, name_hash: %v", err)
	}
	if len(updated) != 1 {
		t.Fatalf("UpdateWithEncryption returned %d rows (%v); want 1", len(updated), updated)
	}
	if got := fmt.Sprint(oracleITReturnField(updated[0], "id")); got != "7" {
		t.Errorf("UpdateWithEncryption returned id %q (row %v); want 7", got, updated[0])
	}
	if want := sha256.Sum256([]byte(oracleITSalt + second)); !bytes.Equal(oracleITBytes(oracleITReturnField(updated[0], "name_hash")), want[:]) {
		t.Errorf("UpdateWithEncryption returned name_hash %v; want %x, the salted hash", oracleITReturnField(updated[0], "name_hash"), want)
	}

	// An update that matches no row returns no row and no error.
	if _, none, err := dtx.UpdateWithEncryption(oracleITTable, utils.JSON{"name": second}, defs, utils.JSON{"id": int64(8)}, []string{"id"}); err != nil || len(none) != 0 {
		t.Errorf("UpdateWithEncryption of no row = %v, %v; want no rows and no error", none, err)
	}

	rows, err := dtx.SelectWithEncryption(oracleITTable, []string{"id"}, defs, utils.JSON{"id": int64(7)}, nil, nil)
	if err != nil || len(rows) != 1 || fmt.Sprint(oracleITReturnField(rows[0], "name")) != second {
		t.Errorf("SelectWithEncryption after the update = %v, %v; want one row with name %q", rows, err, second)
	}
}

// oracleITBytes reads a RAW value as the driver gives it.
func oracleITBytes(v any) []byte {
	switch b := v.(type) {
	case []byte:
		return b
	case string:
		return []byte(b)
	}
	return nil
}

// oracleITReturnField reads a column of a returned row by its name in any
// case: the RETURNING row is not lower-cased on Oracle.
func oracleITReturnField(row utils.JSON, name string) any {
	for k, v := range row {
		if strings.EqualFold(k, name) {
			return v
		}
	}
	return nil
}
