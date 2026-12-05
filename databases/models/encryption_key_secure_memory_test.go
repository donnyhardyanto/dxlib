package models

import (
	"fmt"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/secure_memory"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-133: key source SecureMemory fell to the default of keyExpression on
// every engine, PostgreSQL included, so the passphrase and the salt were the
// names of the secure memory entries, written into the statement. They must
// be the entries' values, bound as arguments.
func TestModelEncryptsWithTheSecureMemoryValueBound(t *testing.T) {
	const keyEntry, saltEntry = "dxlib-test-model-db-key", "dxlib-test-model-hash-salt"
	const keyValue, saltValue = "sm-key-value-'3;", "sm-salt-value-'5;"
	if err := secure_memory.Manager.Store(keyEntry, []byte(keyValue)); err != nil {
		t.Fatal(err)
	}
	if err := secure_memory.Manager.Store(saltEntry, []byte(saltValue)); err != nil {
		t.Fatal(err)
	}
	defer secure_memory.Manager.Delete(keyEntry)
	defer secure_memory.Manager.Delete(saltEntry)

	for _, c := range []struct {
		dbType   base.DXDatabaseType
		keyBound bool // Oracle's column "encryption" is a cast and takes no key
	}{
		{base.DXDatabaseTypePostgreSQL, true},
		{base.DXDatabaseTypeMariaDB, true},
		{base.DXDatabaseTypeSQLServer, true},
		{base.DXDatabaseTypeOracle, false},
	} {
		name := fmt.Sprintf("%s/secure-memory", c.dbType)
		table := customersTable(ModelDBKeySourceSecureMemory, keyEntry, ModelDBKeySourceSecureMemory, saltEntry)
		_, values, insertArgs, err := table.buildInsertData(c.dbType, utils.JSON{"id": int64(1), "name": "Ada"})
		if err != nil {
			t.Fatalf("%s insert: %v", name, err)
		}
		set, updateArgs, err := table.buildUpdateData(c.dbType, utils.JSON{"name": "Ada"})
		if err != nil {
			t.Fatalf("%s update: %v", name, err)
		}
		for what, s := range map[string]struct {
			text string
			args []any
		}{"insert": {values, insertArgs}, "update": {set, updateArgs}} {
			for _, leak := range []string{keyEntry, saltEntry, keyValue, saltValue} {
				if strings.Contains(s.text, leak) {
					t.Errorf("%s %s: statement text %q holds %q; the key and salt must be bound", name, what, s.text, leak)
				}
			}
			if c.keyBound && !containsArg(s.args, keyValue) {
				t.Errorf("%s %s: the key's value is not among the %d bound arguments", name, what, len(s.args))
			}
			if !containsArg(s.args, saltValue) {
				t.Errorf("%s %s: the salt's value is not among the %d bound arguments", name, what, len(s.args))
			}
		}
	}

	// An entry that is not there is refused, naming the field and the entry.
	table := customersTable(ModelDBKeySourceSecureMemory, "dxlib-test-model-missing", ModelDBKeySourceRaw, "")
	_, _, _, err := table.buildInsertData(base.DXDatabaseTypeMariaDB, utils.JSON{"id": int64(1), "name": "Ada"})
	if err == nil || !strings.Contains(err.Error(), "dxlib-test-model-missing") || !strings.Contains(err.Error(), "name_encrypted") {
		t.Errorf("missing entry: err = %v; want a refusal naming name_encrypted and dxlib-test-model-missing", err)
	}
}
