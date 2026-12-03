package tables

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/log"
)

// BUG-040: the insert paths that hand back the new row id read it with the
// error discarded, so a RETURNING row without a readable id (Oracle answers an
// empty string where the driver reported no value) gave the caller id 0 and a
// nil error, as InsertReturningId did before bfbef7f. One case per file the
// fix touched.
func TestReturningIdReportsAnIdItCouldNotRead(t *testing.T) {
	// A SELECT finds no row (so an upsert inserts); every other statement
	// returns a row whose id cannot be read as a number.
	h := func(q string, _ []driver.NamedValue) fakesql.Result {
		if strings.HasPrefix(strings.TrimSpace(strings.ToUpper(q)), "SELECT") {
			return fakesql.Result{Columns: []string{"id"}}
		}
		return fakesql.Result{Columns: []string{"id", "uid"}, Rows: [][]driver.Value{{"", "u"}}, RowsAffected: 1}
	}
	newDB := func() *databases.DXDatabase {
		conn, _ := fakesql.Open("postgres", h)
		t.Cleanup(func() { _ = conn.Close() })
		return &databases.DXDatabase{NameId: "fake", Connected: true, Connection: conn, DatabaseType: base.DXDatabaseTypePostgreSQL}
	}
	raw := func() DXRawTable {
		return DXRawTable{TableNameDirect: "t", FieldNameForRowId: "id", FieldNameForRowUid: "uid", Database: newDB()}
	}
	withTx := func(d *databases.DXDatabase, run func(dtx *databases.DXDatabaseTx) (int64, error)) (int64, error) {
		tx, err := d.Connection.Beginx()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		return run(&databases.DXDatabaseTx{Tx: tx, Ctx: context.Background()})
	}
	l := log.NewLog(nil, context.Background(), "returning-id-test")
	for name, insert := range map[string]func() (int64, error){
		// tables_auto_insert.go
		"DXRawTable.TxInsertAutoReturningId": func() (int64, error) {
			tbl := raw()
			return withTx(tbl.Database, func(dtx *databases.DXDatabaseTx) (int64, error) {
				return tbl.TxInsertAutoReturningId(dtx, map[string]any{"a": 1})
			})
		},
		// tables_encrypted_insert.go
		"DXRawTable.InsertWithEncryptionReturningId": func() (int64, error) {
			tbl := raw()
			return tbl.InsertWithEncryptionReturningId(context.Background(), &l, map[string]any{"a": 1}, nil)
		},
		// tables_table_insert.go
		"DXTable.DoCreateReturnId": func() (int64, error) {
			tbl := &DXTable{DXRawTable: raw()}
			aepr, _ := newCreateRequest()
			return tbl.DoCreateReturnId(aepr, map[string]any{"a": 1})
		},
		// tables_table_audit_only.go
		"DXTableAuditOnly.TxUpsert": func() (int64, error) {
			tbl := &DXTableAuditOnly{DXRawTable: raw()}
			return withTx(tbl.Database, func(dtx *databases.DXDatabaseTx) (int64, error) {
				_, id, err := tbl.TxUpsert(dtx, map[string]any{"a": 1}, map[string]any{"b": 2})
				return id, err
			})
		},
		// tables_raw_table_insert.go
		"DXRawTable.DoInsert": func() (int64, error) {
			tbl := raw()
			aepr, _ := newCreateRequest()
			return tbl.DoInsert(aepr, map[string]any{"a": 1})
		},
	} {
		var id int64
		var err error
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("%s: panicked: %v", name, r)
				}
			}()
			id, err = insert()
		}()
		if err == nil {
			t.Errorf("%s: id %d with a nil error; want the read error", name, id)
		}
	}
}
