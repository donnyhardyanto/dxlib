package models

import (
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
)

// Fields with the same Order (0 when it is not set) must be read back under
// their own names. The fake database answers each column with its own name.
func TestSelectReadsFieldsOfEqualOrderUnderTheirOwnNames(t *testing.T) {
	fields := map[string]*ModelDBField{}
	for _, name := range []string{"id", "loginid", "fullname", "email", "status"} {
		fields[name] = &ModelDBField{}
	}
	table := NewModelDBTable(NewModelDBSchema(nil, "app", 1), "person", 1, fields, ModelDBTDEConfig{})

	db, _ := fakesql.Open("postgres", func(query string, _ []driver.NamedValue) fakesql.Result {
		list, _, _ := strings.Cut(strings.TrimPrefix(query, "SELECT "), " FROM ")
		columns := strings.Split(list, ", ")
		row := make([]driver.Value, len(columns))
		for i, c := range columns {
			row[i] = c
		}
		return fakesql.Result{Columns: columns, Rows: [][]driver.Value{row}}
	})
	defer db.Close()

	wrong := 0
	const reads = 50
	example := ""
	for range reads {
		row, err := table.SelectOne(db.DB, base.DXDatabaseTypePostgreSQL, "id = $1", 1)
		if err != nil {
			t.Fatal(err)
		}
		for name, value := range row {
			if value != name {
				wrong++
				example = "field " + name + " holds the value of column " + value.(string)
				break
			}
		}
	}
	if wrong > 0 {
		t.Errorf("%d of %d reads gave a value under the wrong name, for example: %s", wrong, reads, example)
	}
}
