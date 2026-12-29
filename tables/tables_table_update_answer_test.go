package tables

import (
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-196: the answer of an update with validation was read from the table, so
// it held the columns that the view of the table leaves out. Every update of a
// table must answer the row of the view, as a read does.
func TestAnUpdateAnswersTheRowOfTheView(t *testing.T) {
	conn, _ := fakesql.Open("postgres", func(query string, _ []driver.NamedValue) fakesql.Result {
		if strings.Contains(query, "v_widget") {
			return fakesql.Result{Columns: []string{"id", "uid", "is_deleted"},
				Rows: [][]driver.Value{{int64(1), "u1", false}}}
		}
		return fakesql.Result{Columns: []string{"id", "uid", "is_deleted", "internal_note"}, RowsAffected: 1,
			Rows: [][]driver.Value{{int64(1), "u1", false, "only for staff"}}}
	})
	t.Cleanup(func() { _ = conn.Close() })
	raw := DXRawTable{TableNameDirect: "widget", ListViewNameId: "v_widget", FieldNameForRowId: "id", FieldNameForRowUid: "uid",
		ResponseEnvelopeObjectName: "widget", ResultObjectName: "widget",
		Database: &databases.DXDatabase{NameId: "fake", Connected: true, Connection: conn, DatabaseType: base.DXDatabaseTypePostgreSQL}}
	table, auditOnly := &DXTable{DXRawTable: raw}, &DXTableAuditOnly{DXRawTable: raw}

	for name, update := range map[string]func(*api.DXAPIEndPointRequest, int64, utils.JSON) error{
		"DXTable.DoUpdate":                        table.DoUpdate,
		"DXTable.DoUpdateWithValidation":          table.DoUpdateWithValidation,
		"DXRawTable.DoUpdate":                     raw.DoUpdate,
		"DXRawTable.DoUpdateWithValidation":       raw.DoUpdateWithValidation,
		"DXTableAuditOnly.DoUpdate":               auditOnly.DoUpdate,
		"DXTableAuditOnly.DoUpdateWithValidation": auditOnly.DoUpdateWithValidation,
	} {
		aepr, rec := newCreateRequest()
		if err := update(aepr, 1, utils.JSON{"name": "x"}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		body := rec.Body.String()
		if !strings.Contains(body, `"uid":"u1"`) || strings.Contains(body, "internal_note") {
			t.Errorf("%s: the answer is not the row of the view: %s", name, body)
		}
	}
}
