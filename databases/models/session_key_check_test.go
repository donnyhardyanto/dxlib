package models

import (
	"context"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-149: on SQL Server, Insert and Update read each session setting the
// statement uses as its key or salt on the executor the statement runs on,
// and refuse the statement, naming the key source and the setting, when the
// session holds none; nothing is written then.
func TestSessionKeyNotSetIsRefusedOnSQLServer(t *testing.T) {
	ctx := context.Background()
	table := customersTable(ModelDBKeySourceDbSessionCurrentSetting, "app.encryption_key", ModelDBKeySourceDbSessionCurrentSetting, "app.hash_salt")
	writes := func(d *sessionDriver) int {
		n := 0
		for _, c := range d.calls {
			if strings.HasPrefix(c.query, "INSERT") || strings.HasPrefix(c.query, "UPDATE") {
				n++
			}
		}
		return n
	}

	d := &sessionDriver{nullRead: true}
	db := openSessionDB(t, d)
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	for op, err := range map[string]error{
		"Insert": table.Insert(conn, base.DXDatabaseTypeSQLServer, utils.JSON{"id": int64(1), "name": "Ada"}),
		"Update": table.Update(conn, base.DXDatabaseTypeSQLServer, utils.JSON{"name": "Ada"}, "id = @p3", int64(1)),
	} {
		if err == nil {
			t.Errorf("%s with the key not set in the session: no error; want a refusal", op)
			continue
		}
		for _, want := range []string{"MODEL_ENCRYPTION_KEY_NOT_SET", "table=sales.customers", "field=name_encrypted", "source=db-session", "setting=app.encryption_key"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: the error %q does not name %q", op, err, want)
			}
		}
	}
	if n := writes(d); n != 0 {
		t.Errorf("%d INSERT or UPDATE statements were sent; want none: %+v", n, d.calls)
	}

	// Both settings held: each is read once on the statement's connection,
	// then the statement runs.
	d = &sessionDriver{}
	db = openSessionDB(t, d)
	conn2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn2.Close() }()
	if err := table.Insert(conn2, base.DXDatabaseTypeSQLServer, utils.JSON{"id": int64(1), "name": "Ada"}); err != nil {
		t.Fatalf("Insert with both settings held: %v", err)
	}
	var reads []any
	for _, c := range d.calls {
		if strings.Contains(c.query, "SESSION_CONTEXT") && !strings.HasPrefix(c.query, "INSERT") {
			reads = append(reads, c.args...)
		}
	}
	if len(reads) != 2 || reads[0] != "app.encryption_key" || reads[1] != "app.hash_salt" {
		t.Errorf("the session reads were %v; want app.encryption_key then app.hash_salt", reads)
	}
	if n := writes(d); n != 1 {
		t.Errorf("%d INSERT statements were sent; want 1", n)
	}
}

// BUG-149: the check is SQL Server's alone; on the other engines Insert
// sends no read before the statement.
func TestSessionKeyCheckIsSQLServerOnly(t *testing.T) {
	table := customersTable(ModelDBKeySourceDbSessionCurrentSetting, "app.encryption_key", ModelDBKeySourceDbSessionCurrentSetting, "app.hash_salt")
	for _, dbType := range []base.DXDatabaseType{base.DXDatabaseTypePostgreSQL, base.DXDatabaseTypeMariaDB} {
		d := &sessionDriver{nullRead: true}
		db := openSessionDB(t, d)
		if err := table.Insert(db, dbType, utils.JSON{"id": int64(1), "name": "Ada"}); err != nil {
			t.Fatalf("%s: Insert: %v", dbType, err)
		}
		if len(d.calls) != 1 || !strings.HasPrefix(d.calls[0].query, "INSERT") {
			t.Errorf("%s: the statements were %+v; want the INSERT alone", dbType, d.calls)
		}
	}
}
