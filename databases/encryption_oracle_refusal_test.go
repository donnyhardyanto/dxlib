package databases

import (
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-151: until the Oracle expressions encrypt, the encrypted statements
// refuse an encrypted column on Oracle, naming the table, the column and the
// engine, and send nothing.
func TestOracleEncryptedColumnsAreRefused(t *testing.T) {
	ora := base.DXDatabaseTypeOracle
	sqldb, rec := fakesql.Open("oracle", func(string, []driver.NamedValue) fakesql.Result { return fakesql.Result{RowsAffected: 1} })
	defer func() { _ = sqldb.Close() }()
	tx, err := sqldb.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	dtx := &DXDatabaseTx{Tx: tx}
	defs := []EncryptionColumnDef{{FieldName: "name_enc", DataFieldName: "name", AliasName: "name", EncryptionKeyDef: &EncryptionKeyDef{SessionKey: "app.encryption_key"}}}

	_, _, insErr := dtx.executeEncryptedInsert("sales.people", ora, utils.JSON{"id": 1, "name": "n"}, defs, nil)
	_, _, updErr := dtx.executeEncryptedUpdate("sales.people", ora, utils.JSON{"name": "n"}, defs, utils.JSON{"id": 1}, nil)
	_, selErr := dtx.executeEncryptedSelect("sales.people", ora, nil, defs, nil, nil, nil)
	for name, err := range map[string]error{"insert": insErr, "update": updErr, "select": selErr} {
		if err == nil {
			t.Errorf("%s: no error; want the refusal", name)
			continue
		}
		for _, want := range []string{"ENCRYPTED_COLUMN_NOT_SUPPORTED", "table=sales.people", "column=name_enc", "engine=oracle"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: %v; want it to name %q", name, err, want)
			}
		}
	}
	if calls := rec.Calls(); len(calls) != 0 {
		t.Errorf("the refused statements sent %v", calls)
	}
	// A row without an encrypted value is not refused.
	if _, _, err := dtx.executeEncryptedInsert("sales.people", ora, utils.JSON{"id": 2}, defs, nil); err != nil {
		t.Errorf("insert without an encrypted value: %v", err)
	}
}
