package models

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-145: key source Raw wrote the key and the salt between quotes into the
// INSERT and UPDATE text, on every engine, so they showed in statement logs
// and query stores, and a quote in either broke the statement. They must be
// bound like the values of the other sources, on every engine.
func TestModelBindsTheRawKeyAndSalt(t *testing.T) {
	const keyValue, saltValue = "raw-key-'7;", "raw-salt-'9;"
	for _, c := range []struct {
		dbType   base.DXDatabaseType
		keyBound bool // Oracle's column "encryption" is a cast and takes no key (BUG-144)
	}{
		{base.DXDatabaseTypePostgreSQL, true},
		{base.DXDatabaseTypeMariaDB, true},
		{base.DXDatabaseTypeSQLServer, true},
		{base.DXDatabaseTypeOracle, false},
	} {
		table := customersTable(ModelDBKeySourceRaw, keyValue, ModelDBKeySourceRaw, saltValue)
		_, values, insertArgs, err := table.buildInsertData(c.dbType, utils.JSON{"id": int64(1), "name": "Ada"})
		if err != nil {
			t.Fatalf("%s insert: %v", c.dbType, err)
		}
		set, updateArgs, err := table.buildUpdateData(c.dbType, utils.JSON{"name": "Ada"})
		if err != nil {
			t.Fatalf("%s update: %v", c.dbType, err)
		}
		for what, s := range map[string]struct {
			text string
			args []any
		}{"insert": {values, insertArgs}, "update": {set, updateArgs}} {
			for _, leak := range []string{keyValue, saltValue, "raw-key", "raw-salt"} {
				if strings.Contains(s.text, leak) {
					t.Errorf("%s %s: statement text %q holds %q; a Raw key and salt must be bound", c.dbType, what, s.text, leak)
				}
			}
			if c.keyBound && !containsArg(s.args, keyValue) {
				t.Errorf("%s %s: the Raw key is not among the %d bound arguments", c.dbType, what, len(s.args))
			}
			if !containsArg(s.args, saltValue) {
				t.Errorf("%s %s: the Raw salt is not among the %d bound arguments", c.dbType, what, len(s.args))
			}
		}
	}
}
