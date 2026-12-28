package tables

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	tableQueryBuilder "github.com/donnyhardyanto/dxlib/tables/query_builder"
)

// BUG-034: a filter_key_values key was written raw into the statement as the
// bind name of the gt, gte, lt, lte, between and like_any operators. With no
// FilterableFieldNames the key was not checked against a list, so SQL in the
// key reached the statement. The sort list names the column that must pass.
func TestFilterKeyIsNotWrittenIntoTheStatement(t *testing.T) {
	tbl := &DXRawTable{OrderByFieldNames: []string{"t.amount"}}
	for _, op := range []string{"gt", "gte", "lt", "lte", "between", "like_any"} {
		value := any(1)
		switch op {
		case "between":
			value = []any{1, 2}
		case "like_any":
			value = []any{"a"}
		}
		qb := tableQueryBuilder.NewTableSelectQueryBuilderWithSource(base.DXDatabaseTypePostgreSQL, "t", tbl)
		err := tbl.ProcessFilterKeyValues(qb, map[string]any{
			"x OR 1=1 -- ": map[string]any{"op": op, "value": value},
		})
		if err == nil || !strings.Contains(err.Error(), "INVALID_FILTER_FIELD_NAME") {
			sql, _, _ := qb.Build()
			t.Errorf("%s: key with SQL not refused as a name: %v, %q", op, err, sql)
		}

		// A qualified column keeps a bind name the driver can read.
		qb = tableQueryBuilder.NewTableSelectQueryBuilderWithSource(base.DXDatabaseTypePostgreSQL, "t", tbl)
		if err := tbl.ProcessFilterKeyValues(qb, map[string]any{
			"t.amount": map[string]any{"op": op, "value": value},
		}); err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		sql, args, err := qb.Build()
		if err != nil {
			t.Fatal(err)
		}
		for k := range args {
			if strings.Contains(k, ".") || !strings.Contains(sql, ":"+k) {
				t.Errorf("%s: bind name %q in %q", op, k, sql)
			}
		}
	}
}
