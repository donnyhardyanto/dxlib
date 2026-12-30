package tables

import (
	"database/sql/driver"
	"net/http"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

// updateOfRowWithIsDeleted runs an update of a DXTable on a database that
// answers each SELECT with one row whose is_deleted is the given value, also
// when the statement asks for rows that are not deleted. It gives the
// statements, the status of the answer and the error.
func updateOfRowWithIsDeleted(t *testing.T, driverName string, isDeleted driver.Value,
	update func(*DXTable, utils.JSON) (int, error)) (calls []fakesql.Call, status int, err error) {
	t.Helper()
	conn, rec := fakesql.Open(driverName, func(query string, _ []driver.NamedValue) fakesql.Result {
		return fakesql.Result{Columns: []string{"id", "is_deleted"}, Rows: [][]driver.Value{{int64(1), isDeleted}}, RowsAffected: 1}
	})
	t.Cleanup(func() { _ = conn.Close() })
	tbl := &DXTable{DXRawTable: DXRawTable{
		TableNameDirect: "widget", ListViewNameId: "widget", FieldNameForRowId: "id", ResultObjectName: "widget",
		Database: &databases.DXDatabase{NameId: "fake", Connected: true, Connection: conn},
	}}
	status, err = update(tbl, utils.JSON{"name": "new"})
	return rec.Calls(), status, err
}

func updateWithValidation(tbl *DXTable, data utils.JSON) (int, error) {
	aepr, rec := newCreateRequest()
	err := tbl.DoUpdateWithValidation(aepr, 1, data)
	return rec.Code, err
}

func hasUpdateStatement(calls []fakesql.Call) bool {
	for _, c := range calls {
		if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(c.Query)), "UPDATE") {
			return true
		}
	}
	return false
}

// BUG-234: DoUpdateWithValidation looks at is_deleted of the row it read, and
// took a deleted row for one that is not when the value was a number, as
// MariaDB and Oracle give it.
func TestDoUpdateWithValidationRefusesADeletedRow(t *testing.T) {
	for _, driverName := range []string{"postgres", "sqlserver", "mysql", "oracle"} {
		for _, c := range []struct {
			isDeleted driver.Value
			deleted   bool
		}{
			{true, true}, {int64(1), true},
			{false, false}, {int64(0), false},
		} {
			calls, status, err := updateOfRowWithIsDeleted(t, driverName, c.isDeleted, updateWithValidation)
			updated := hasUpdateStatement(calls)
			if c.deleted && (updated || status != http.StatusNotFound || err == nil || !strings.Contains(err.Error(), "RECORD_NOT_FOUND:1")) {
				t.Errorf("%s, is_deleted = %T(%v): updated %t, status %d, error %v; want no update, 404 and RECORD_NOT_FOUND:1",
					driverName, c.isDeleted, c.isDeleted, updated, status, err)
			}
			if !c.deleted && (!updated || status != http.StatusOK || err != nil) {
				t.Errorf("%s, is_deleted = %T(%v): updated %t, status %d, error %v; want an update and 200",
					driverName, c.isDeleted, c.isDeleted, updated, status, err)
			}
		}
	}
}

// A value that is no bool and no number does not say whether the row is
// deleted: the update stops. The error names the type and not the value.
func TestDoUpdateWithValidationRefusesAnUnknownIsDeleted(t *testing.T) {
	for _, isDeleted := range []driver.Value{nil, "secret-1", []byte{1}} {
		calls, _, err := updateOfRowWithIsDeleted(t, "mysql", isDeleted, updateWithValidation)
		if hasUpdateStatement(calls) {
			t.Errorf("is_deleted of type %T: the row was updated", isDeleted)
		}
		if err == nil || !strings.Contains(err.Error(), "is_deleted") || !strings.Contains(err.Error(), "widget") ||
			strings.Contains(err.Error(), "secret-1") {
			t.Errorf("is_deleted of type %T: error %v; want one that names the table and the column, without the value", isDeleted, err)
		}
	}
}

// Each update that takes a request reads the row with a condition on
// is_deleted, so the database itself leaves out a deleted row.
func TestDoUpdateReadsOnlyARowThatIsNotDeleted(t *testing.T) {
	for name, update := range map[string]func(*DXTable, utils.JSON) (int, error){
		"DoUpdateWithValidation": updateWithValidation,
		"DoUpdate": func(tbl *DXTable, data utils.JSON) (int, error) {
			aepr, rec := newCreateRequest()
			err := tbl.DoUpdate(aepr, 1, data)
			return rec.Code, err
		},
	} {
		calls, _, err := updateOfRowWithIsDeleted(t, "postgres", false, update)
		if err != nil || len(calls) == 0 {
			t.Errorf("%s: %d statements, error %v", name, len(calls), err)
			continue
		}
		_, where, _ := strings.Cut(strings.ToLower(calls[0].Query), "where")
		bound := false
		for _, v := range calls[0].ArgValues() {
			bound = bound || v == false
		}
		if !strings.Contains(where, "is_deleted") || !bound {
			t.Errorf("%s: the row is read without the condition is_deleted = false: %s %v", name, calls[0].Query, calls[0].ArgValues())
		}
	}
}

func TestRowIsDeleted(t *testing.T) {
	for _, c := range []struct {
		value any
		want  bool
	}{
		{true, true}, {false, false},
		{int(1), true}, {int(0), false},
		{int8(1), true}, {int8(0), false},
		{int32(1), true}, {int32(0), false},
		{int64(1), true}, {int64(0), false}, {int64(2), true}, {int64(-1), true},
		{uint8(1), true}, {uint8(0), false},
		{uint64(1), true}, {uint64(0), false},
		{float32(1), true}, {float32(0), false},
		{float64(1), true}, {float64(0), false},
	} {
		if got, err := rowIsDeleted("widget", utils.JSON{base.FieldNameIsDeleted: c.value}); err != nil || got != c.want {
			t.Errorf("%T(%v): %t, error %v; want %t", c.value, c.value, got, err, c.want)
		}
	}
	for name, row := range map[string]utils.JSON{
		"no row":       nil,
		"no column":    {"id": int64(1)},
		"NULL":         {base.FieldNameIsDeleted: nil},
		"empty text":   {base.FieldNameIsDeleted: ""},
		"text":         {base.FieldNameIsDeleted: "0"},
		"bytes":        {base.FieldNameIsDeleted: []byte{0}},
		"another type": {base.FieldNameIsDeleted: []int64{0}},
	} {
		if _, err := rowIsDeleted("widget", row); err == nil || !strings.Contains(err.Error(), "TABLE=widget:FIELD=is_deleted") {
			t.Errorf("%s: error %v; want one that names the table and the column", name, err)
		}
	}
}
