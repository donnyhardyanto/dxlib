//go:build integration

package databases

import (
	"fmt"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-156 on a live Oracle, as the application user dxapp. Before the fix,
// InsertWithEncryption and UpdateWithEncryption with RETURNING field names
// appended " RETURNING <fields>" and read a result row, and both failed in the
// driver with "incorrect array type". Oracle returns DML values only into
// typed out binds, one row per statement, so both now refuse RETURNING fields
// on Oracle before anything is sent; without them both work.
func TestDatabasesOracleEncryptedReturningOnLive(t *testing.T) {
	app, _ := oracleITPeopleSetup(t)
	defs := oracleITDefs(oracleITKeyEntry)
	const first, second = "Ada Lovelace 1815", "Grace Hopper 1906 é"
	dtx := oracleITTx(t, app)

	count := func(id int64) int {
		t.Helper()
		var n int
		if err := dtx.Tx.QueryRow("SELECT COUNT(*) FROM "+oracleITTable+" WHERE id = :1", id).Scan(&n); err != nil {
			t.Fatalf("count row %d: %v", id, err)
		}
		return n
	}
	refused := func(what string, err error) {
		t.Helper()
		for _, want := range []string{"RETURNING_NOT_SUPPORTED_ON_ORACLE", `"` + oracleITTable + `"`, "engine oracle"} {
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("%s with RETURNING id, name_hash: %v; want a refusal naming %s", what, err, want)
			}
		}
	}

	_, inserted, err := dtx.InsertWithEncryption(oracleITTable, utils.JSON{"id": int64(7), "name": first}, defs, []string{"id", "name_hash"})
	refused("InsertWithEncryption", err)
	if inserted != nil || count(7) != 0 {
		t.Errorf("the refused insert returned %v and left %d rows; want nothing written", inserted, count(7))
	}

	if _, _, err := dtx.InsertWithEncryption(oracleITTable, utils.JSON{"id": int64(7), "name": first}, defs, nil); err != nil {
		t.Fatalf("InsertWithEncryption without RETURNING: %v", err)
	}

	_, updated, err := dtx.UpdateWithEncryption(oracleITTable, utils.JSON{"name": second}, defs, utils.JSON{"id": int64(7)}, []string{"id", "name_hash"})
	refused("UpdateWithEncryption", err)
	if updated != nil {
		t.Errorf("the refused update returned %v", updated)
	}
	read := func(want string) {
		t.Helper()
		rows, err := dtx.SelectWithEncryption(oracleITTable, []string{"id"}, defs, utils.JSON{"id": int64(7)}, nil, nil)
		if err != nil || len(rows) != 1 || fmt.Sprint(rows[0]["name"]) != want {
			t.Errorf("SelectWithEncryption = %v, %v; want one row with name %q", rows, err, want)
		}
	}
	read(first) // the refused update changed nothing

	if _, _, err := dtx.UpdateWithEncryption(oracleITTable, utils.JSON{"name": second}, defs, utils.JSON{"id": int64(7)}, nil); err != nil {
		t.Fatalf("UpdateWithEncryption without RETURNING: %v", err)
	}
	read(second)
}
