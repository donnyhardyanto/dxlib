package tables

import (
	"database/sql/driver"
	"testing"

	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
)

// BUG-041: DoUpdate and DoUpdateWithValidation wrote the audit fields into the
// data map they were given; RequestEdit passes the request's "new" object,
// which is nil when the request leaves it out, and the write panicked.
func TestDoUpdateWithNoDataDoesNotPanic(t *testing.T) {
	h := func(string, []driver.NamedValue) fakesql.Result {
		return fakesql.Result{Columns: []string{"id", "is_deleted"}, Rows: [][]driver.Value{{int64(1), false}}, RowsAffected: 1}
	}
	newDB := func() *databases.DXDatabase {
		conn, _ := fakesql.Open("postgres", h)
		t.Cleanup(func() { _ = conn.Close() })
		return &databases.DXDatabase{NameId: "fake", Connected: true, Connection: conn}
	}
	raw := func() DXRawTable {
		return DXRawTable{TableNameDirect: "t", ListViewNameId: "t", FieldNameForRowId: "id", Database: newDB()}
	}
	for name, update := range map[string]func() error{
		"DXTable.DoUpdate": func() error {
			tbl := &DXTable{DXRawTable: raw()}
			aepr, _ := newCreateRequest()
			return tbl.DoUpdate(aepr, 1, nil)
		},
		"DXTable.DoUpdateWithValidation": func() error {
			tbl := &DXTable{DXRawTable: raw()}
			aepr, _ := newCreateRequest()
			return tbl.DoUpdateWithValidation(aepr, 1, nil)
		},
		"DXTableAuditOnly.DoUpdate": func() error {
			tbl := &DXTableAuditOnly{DXRawTable: raw()}
			aepr, _ := newCreateRequest()
			return tbl.DoUpdate(aepr, 1, nil)
		},
	} {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("%s: panicked: %v", name, r)
				}
			}()
			_ = update()
		}()
	}
}
