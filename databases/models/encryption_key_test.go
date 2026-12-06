package models

import (
	"database/sql"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/configuration"
	"github.com/donnyhardyanto/dxlib/types"
	"github.com/donnyhardyanto/dxlib/utils"
)

// customersTable is a table with one encrypted column and its salted hash,
// the key and the salt taken from the sources given.
func customersTable(keySource ModelDBKeySource, keyValue string, saltSource ModelDBKeySource, saltValue string) *ModelDBTable {
	db := NewModelDB("shop", nil)
	sales := NewModelDBSchema(db, "sales", 1)
	return NewModelDBTable(sales, "customers", 1, map[string]*ModelDBField{
		"id": {Order: 1, Type: types.DataTypeInt64, IsPrimaryKey: true},
		"name_encrypted": {Order: 2, Type: types.DataTypeEncryptedBlob,
			DecryptedFieldName: "name", EncryptionKeySource: keySource, EncryptionKeyValue: keyValue,
			HashFieldName: "name_hash", HashSaltKeySource: saltSource, HashSaltKeyValue: saltValue},
		"name_hash": {Order: 3, Type: types.DataTypeBlob},
	}, ModelDBTDEConfig{})
}

// argValues returns the bound values, a sql.NamedArg as its value.
func argValues(args []any) []any {
	out := make([]any, 0, len(args))
	for _, a := range args {
		if n, ok := a.(sql.NamedArg); ok {
			out = append(out, n.Value)
			continue
		}
		out = append(out, a)
	}
	return out
}

func containsArg(args []any, want string) bool {
	for _, a := range argValues(args) {
		if s, ok := a.(string); ok && s == want {
			return true
		}
	}
	return false
}

var mariaDBSetVariable = regexp.MustCompile(`^SET (@[A-Za-z0-9_.]+) = \?$`)

// BUG-132: on MariaDB the model's encrypt and hash expressions read the key
// and the salt from @app.encryption_key and @app.hash_salt, while
// BuildSetSessionConfigSQL (and so SetSessionConfig and TxSetSessionKey) sets
// @app_encryption_key and @app_hash_salt. They are two variables in MariaDB,
// so the key was NULL and AES_ENCRYPT stored NULL. Every writer and reader
// must name the same variable.
func TestMariaDBModelReadsTheVariableTheSessionSets(t *testing.T) {
	setKey, _, err := BuildSetSessionConfigSQL(base.DXDatabaseTypeMariaDB, "app.encryption_key", "k")
	if err != nil {
		t.Fatal(err)
	}
	setSalt, _, err := BuildSetSessionConfigSQL(base.DXDatabaseTypeMariaDB, "app.hash_salt", "s")
	if err != nil {
		t.Fatal(err)
	}
	keyVar := mariaDBSetVariable.FindStringSubmatch(setKey)
	saltVar := mariaDBSetVariable.FindStringSubmatch(setSalt)
	if keyVar == nil || saltVar == nil {
		t.Fatalf("BuildSetSessionConfigSQL wrote %q and %q; want SET @<name> = ?", setKey, setSalt)
	}
	readKey, err := BuildGetSessionConfigExpr(base.DXDatabaseTypeMariaDB, "app.encryption_key")
	if err != nil {
		t.Fatal(err)
	}
	if readKey != keyVar[1] {
		t.Errorf("view reads %s, session sets %s", readKey, keyVar[1])
	}

	for _, source := range []ModelDBKeySource{ModelDBKeySourceDbSessionCurrentSetting, ModelDBKeySourceConfig} {
		table := customersTable(source, "app.encryption_key", source, "app.hash_salt")
		data := utils.JSON{"id": int64(1), "name": "Ada"}
		_, values, _, err := table.buildInsertData(base.DXDatabaseTypeMariaDB, data)
		if err != nil {
			t.Fatalf("source %d insert: %v", source, err)
		}
		set, _, err := table.buildUpdateData(base.DXDatabaseTypeMariaDB, utils.JSON{"name": "Ada"})
		if err != nil {
			t.Fatalf("source %d update: %v", source, err)
		}
		for what, sqlText := range map[string]string{"insert": values, "update": set} {
			if !strings.Contains(sqlText, keyVar[1]) || !strings.Contains(sqlText, saltVar[1]) {
				t.Errorf("source %d %s: %q does not read %s and %s, the variables the session sets", source, what, sqlText, keyVar[1], saltVar[1])
			}
			if strings.Contains(sqlText, "@app.") {
				t.Errorf("source %d %s: %q reads a dotted variable nothing sets", source, what, sqlText)
			}
		}
	}
}

// BUG-133: for key source Env (every engine but PostgreSQL) and Config (SQL
// Server) the model wrote the setting's name as the passphrase literal, so
// every row was encrypted with a string anyone could read in the code. The
// passphrase must be the configured value, bound as an argument, and neither
// the value nor the name may appear in the statement text.
func TestModelEncryptsWithTheConfiguredValueBound(t *testing.T) {
	const keyEnv, saltEnv = "DXLIB_TEST_MODEL_DB_KEY", "DXLIB_TEST_MODEL_HASH_SALT"
	const keyValue, saltValue = "key-value-'7;", "salt-value-'9;"
	t.Setenv(keyEnv, keyValue)
	t.Setenv(saltEnv, saltValue)

	old, had := configuration.Manager.Configurations["dxlibtestmodels"]
	configuration.Manager.Configurations["dxlibtestmodels"] = &configuration.DXConfiguration{NameId: "dxlibtestmodels", Data: &utils.JSON{"db_key": keyValue, "hash_salt": saltValue}}
	defer func() {
		if had {
			configuration.Manager.Configurations["dxlibtestmodels"] = old
		} else {
			delete(configuration.Manager.Configurations, "dxlibtestmodels")
		}
	}()

	type tc struct {
		dbType            base.DXDatabaseType
		source            ModelDBKeySource
		keyName, saltName string
		keyBound          bool
	}
	cases := []tc{
		{base.DXDatabaseTypeMariaDB, ModelDBKeySourceEnv, keyEnv, saltEnv, true},
		{base.DXDatabaseTypeSQLServer, ModelDBKeySourceEnv, keyEnv, saltEnv, true},
		{base.DXDatabaseTypeOracle, ModelDBKeySourceEnv, keyEnv, saltEnv, true},
		{base.DXDatabaseTypeSQLServer, ModelDBKeySourceConfig, "dxlibtestmodels.db_key", "dxlibtestmodels.hash_salt", true},
		{base.DXDatabaseTypeOracle, ModelDBKeySourceConfig, "dxlibtestmodels.db_key", "dxlibtestmodels.hash_salt", true},
	}
	for _, c := range cases {
		name := fmt.Sprintf("%s/source%d", c.dbType, c.source)
		table := customersTable(c.source, c.keyName, c.source, c.saltName)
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
			for _, leak := range []string{c.keyName, c.saltName, keyValue, saltValue} {
				if strings.Contains(s.text, leak) {
					t.Errorf("%s %s: statement text %q holds %q; the key and salt must be bound", name, what, s.text, leak)
				}
			}
			if c.keyBound && !containsArg(s.args, keyValue) {
				t.Errorf("%s %s: the key's value is not among the bound arguments %d", name, what, len(s.args))
			}
			if !containsArg(s.args, saltValue) {
				t.Errorf("%s %s: the salt's value is not among the bound arguments %d", name, what, len(s.args))
			}
		}
	}
}

// BUG-133: a key source that resolves to nothing (an environment variable not
// set, a configuration entry missing) is refused before anything is sent,
// naming the field and the setting; it never falls back to the setting's name.
func TestModelRefusesAKeyThatResolvesToNothing(t *testing.T) {
	t.Setenv("DXLIB_TEST_MODEL_UNSET_KEY", "")
	for _, c := range []struct {
		dbType  base.DXDatabaseType
		source  ModelDBKeySource
		setting string
	}{
		{base.DXDatabaseTypeMariaDB, ModelDBKeySourceEnv, "DXLIB_TEST_MODEL_UNSET_KEY"},
		{base.DXDatabaseTypeSQLServer, ModelDBKeySourceEnv, "DXLIB_TEST_MODEL_UNSET_KEY"},
		{base.DXDatabaseTypeSQLServer, ModelDBKeySourceConfig, "dxlibtestmissing.db_key"},
	} {
		table := customersTable(c.source, c.setting, ModelDBKeySourceRaw, "")
		_, _, _, err := table.buildInsertData(c.dbType, utils.JSON{"id": int64(1), "name": "Ada"})
		if err == nil || !strings.Contains(err.Error(), c.setting) || !strings.Contains(err.Error(), "name_encrypted") {
			t.Errorf("%s source %d insert: err = %v; want a refusal naming name_encrypted and %s", c.dbType, c.source, err, c.setting)
		}
		_, _, err = table.buildUpdateData(c.dbType, utils.JSON{"name": "Ada"})
		if err == nil || !strings.Contains(err.Error(), c.setting) {
			t.Errorf("%s source %d update: err = %v; want a refusal naming %s", c.dbType, c.source, err, c.setting)
		}
	}
}
