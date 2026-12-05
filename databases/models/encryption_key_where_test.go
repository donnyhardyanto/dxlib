package models

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/secure_memory"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-133: a key or salt bound on PostgreSQL took a $N among the SET values,
// so an Update caller's WHERE $N, numbered after the SET values, named the
// key instead (live: "function digest(bigint, unknown) does not exist"). On
// PostgreSQL and SQL Server the key and salt go after the WHERE arguments, and
// the caller's numbers name the caller's values.
func TestModelUpdateKeepsTheCallersWherePlaceholders(t *testing.T) {
	const keyEntry, saltEntry = "dxlib-test-where-db-key", "dxlib-test-where-hash-salt"
	const keyValue, saltValue = "where-key-value", "where-salt-value"
	if err := secure_memory.Manager.Store(keyEntry, []byte(keyValue)); err != nil {
		t.Fatal(err)
	}
	if err := secure_memory.Manager.Store(saltEntry, []byte(saltValue)); err != nil {
		t.Fatal(err)
	}
	defer secure_memory.Manager.Delete(keyEntry)
	defer secure_memory.Manager.Delete(saltEntry)
	table := customersTable(ModelDBKeySourceSecureMemory, keyEntry, ModelDBKeySourceSecureMemory, saltEntry)
	const id = int64(7)

	// PostgreSQL: two SET values, so the caller's WHERE is $3; the key and the
	// salt follow as $4 and $5.
	query, args, err := table.updateStatement(base.DXDatabaseTypePostgreSQL, utils.JSON{"name": "Ada"}, "id = $3", id)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"pgp_sym_encrypt($1, $4)", "CONCAT($5::text, $2::text)", "WHERE id = $3"} {
		if !strings.Contains(query, want) {
			t.Errorf("postgres: query %q lacks %q", query, want)
		}
	}
	if strings.ContainsRune(query, 0) {
		t.Errorf("postgres: query %q still holds a late-argument marker", query)
	}
	if want := []any{"Ada", "Ada", id, keyValue, saltValue}; !sameArgs(args, want) {
		t.Errorf("postgres: args %v; want %v", args, want)
	}

	// The same on Insert, with no WHERE: the key and salt are $3 and $4.
	_, values, insertArgs, err := table.buildInsertData(base.DXDatabaseTypePostgreSQL, utils.JSON{"id": id, "name": "Ada"})
	if err != nil {
		t.Fatal(err)
	}
	if want := "$1, pgp_sym_encrypt($2, $4), digest(CONCAT($5::text, $3::text), 'sha256')"; values != want {
		t.Errorf("postgres insert: VALUES %q; want %q", values, want)
	}
	if want := []any{id, "Ada", "Ada", keyValue, saltValue}; !sameArgs(insertArgs, want) {
		t.Errorf("postgres insert: args %v; want %v", insertArgs, want)
	}

	// SQL Server: the caller's @p3 is the third positional argument; the key
	// and the salt are named and come last.
	query, args, err = table.updateStatement(base.DXDatabaseTypeSQLServer, utils.JSON{"name": "Ada"}, "id = @p3", id)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(query, "WHERE id = @p3") {
		t.Errorf("sqlserver: query %q lacks WHERE id = @p3", query)
	}
	if len(args) != 5 || args[2] != id {
		t.Fatalf("sqlserver: args %v; want the WHERE value third of five", args)
	}
	for i, want := range []string{keyValue, saltValue} {
		n, ok := args[3+i].(sql.NamedArg)
		if !ok || n.Value != want {
			t.Errorf("sqlserver: args[%d] = %v; want the named %q", 3+i, args[3+i], want)
		}
	}
}

func sameArgs(got, want []any) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}
