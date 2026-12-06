package models

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-144: until the model encrypts on Oracle, an encrypted column there is
// refused, naming the table, the column and the engine, before anything is
// sent: the old insert and update stored the plain value, and the old view
// decrypt could not run.
func TestModelRefusesAnOracleEncryptedColumn(t *testing.T) {
	table := customersTable(ModelDBKeySourceRaw, "k", ModelDBKeySourceRaw, "s")
	want := []string{"MODEL_ENCRYPTED_COLUMN_NOT_SUPPORTED", "sales.customers", "name_encrypted", "engine=oracle"}
	check := func(what string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: no error; want the refusal", what)
		}
		for _, w := range want {
			if !strings.Contains(err.Error(), w) {
				t.Errorf("%s: %v; want it to name %q", what, err, w)
			}
		}
	}
	_, _, _, err := table.buildInsertData(base.DXDatabaseTypeOracle, utils.JSON{"id": int64(1), "name": "Ada"})
	check("insert", err)
	_, _, err = table.buildUpdateData(base.DXDatabaseTypeOracle, utils.JSON{"name": "Ada"})
	check("update", err)

	view := NewModelDBView(table.Schema, "customers_v", table).
		AddDecryptedColumn("name_encrypted", "name", "app.encryption_key")
	_, err = view.CreateDDL(base.DXDatabaseTypeOracle)
	check("view", err)
}
