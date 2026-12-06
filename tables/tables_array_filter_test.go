package tables

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/databases/db"
	dxlibTypes "github.com/donnyhardyanto/dxlib/types"
)

// A filter on an array-of-int64 column whose value had a type the switch did
// not read (a string, nil, a map) was dropped without a word, so the list
// answered every row instead of the filtered ones.

func arrayFilterTable() *DXRawTable {
	return &DXRawTable{
		FilterableFieldNames: []string{"tag_ids"},
		FieldTypeMapping: db.DXDatabaseTableFieldTypeMapping{
			"tag_ids": dxlibTypes.APIParameterTypeArrayInt64,
		},
	}
}

func TestArrayContainsFilterReadsNumbers(t *testing.T) {
	tbl := arrayFilterTable()
	for name, value := range map[string]any{
		"float64":   float64(3),
		"int64":     int64(3),
		"int":       3,
		"[]any":     []any{float64(1), int64(2), 3},
		"[]int64":   []int64{1, 2},
		"[]float64": []float64{1, 2},
	} {
		qb := tbl.NewTableSelectQueryBuilder()
		if err := tbl.processFilterKeyValues(qb, map[string]any{"tag_ids": value}); err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if qb.Error != nil || len(qb.Conditions) != 1 {
			t.Errorf("%s: %d conditions (builder error %v), want 1", name, len(qb.Conditions), qb.Error)
		}
	}
}

func TestArrayContainsFilterRefusesAnUnknownType(t *testing.T) {
	tbl := arrayFilterTable()
	for name, tc := range map[string]struct {
		value any
		want  []string
	}{
		"string":           {"5", []string{"field tag_ids", "type string"}},
		"nil":              {nil, []string{"field tag_ids", "type <nil>"}},
		"map":              {map[string]any{"x": 1}, []string{"field tag_ids", "map[string]interface {}"}},
		"string list item": {[]any{float64(1), "2"}, []string{"field tag_ids", "list item 1", "type string"}},
	} {
		qb := tbl.NewTableSelectQueryBuilder()
		err := tbl.processFilterKeyValues(qb, map[string]any{"tag_ids": tc.value})
		if err == nil {
			t.Errorf("%s: no error; the filter was dropped (%d conditions)", name, len(qb.Conditions))
			continue
		}
		for _, w := range append(tc.want, "ARRAY_FILTER_VALUE_TYPE_NOT_SUPPORTED", "allowed: a number or a list of numbers") {
			if !strings.Contains(err.Error(), w) {
				t.Errorf("%s: error %q does not name %q", name, err, w)
			}
		}
	}
}
