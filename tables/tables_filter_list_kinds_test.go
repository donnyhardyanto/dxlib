package tables

import (
	"slices"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db"
	tableQueryBuilder "github.com/donnyhardyanto/dxlib/tables/query_builder"
	"github.com/donnyhardyanto/dxlib/types"
)

// BUG-195: a fraction in a list was cut (2.5 asked for 2), a value of another
// type than the first one was left out, and a null became the text <nil>. The
// caller got other rows than the ones it asked for, and no error.
func TestAFilterListThatCannotBeAskedForIsRefused(t *testing.T) {
	tbl := &DXRawTable{OrderByFieldNames: []string{"f", "ids"},
		FieldTypeMapping: db.DXDatabaseTableFieldTypeMapping{"ids": types.APIParameterTypeArrayInt64}}
	for name, filter := range map[string]map[string]any{
		"a fraction":           {"f": []any{float64(1), 2.5}},
		"a fraction, op in":    {"f": map[string]any{"op": "in", "value": []any{float64(1), 2.5}}},
		"a fraction, []float":  {"f": []float64{1, 2.5}},
		"text, then number":    {"f": []any{"a", float64(5)}},
		"number, then text":    {"f": []any{float64(5), "a"}},
		"a null":               {"f": []any{nil, "a"}},
		"an object":            {"f": []any{map[string]any{"a": 1}}},
		"past 2^53":            {"f": []any{float64(1 << 60)}},
		"array field, list":    {"ids": []any{float64(1), 2.5}},
		"array field, a value": {"ids": 2.5},
	} {
		qb := tableQueryBuilder.NewTableSelectQueryBuilderWithSource(base.DXDatabaseTypePostgreSQL, "t", tbl)
		err := tbl.ProcessFilterKeyValues(qb, filter)
		if err == nil {
			err = qb.Error
		}
		if err == nil || !strings.Contains(err.Error(), "FILTER_VALUE") {
			t.Errorf("%s: got %q, %v, %v, want a refusal", name, qb.Conditions, qb.Args, err)
		}
	}
}

func TestAFilterListOfOneKindIsAccepted(t *testing.T) {
	tbl := &DXRawTable{OrderByFieldNames: []string{"f"}}
	for name, tc := range map[string]struct {
		value any
		want  string
	}{
		"texts":    {[]any{"a", "b"}, `"f" IN (:in__0, :in__1)`},
		"numbers":  {[]any{float64(1), int64(2), float64(-3)}, `"f" IN (1, 2, -3)`},
		"Go ints":  {[]any{1, int64(2), float64(3)}, `"f" IN (1, 2, 3)`},
		"booleans": {[]any{true, false}, `"f" IN (:in__0, :in__1)`},
		"[]float":  {[]float64{1, 2}, `"f" IN (1, 2)`},
		"a value":  {2.5, `"f" = :f`},
	} {
		qb := tableQueryBuilder.NewTableSelectQueryBuilderWithSource(base.DXDatabaseTypePostgreSQL, "t", tbl)
		if err := tbl.ProcessFilterKeyValues(qb, map[string]any{"f": tc.value}); err != nil || qb.Error != nil || !slices.Equal(qb.Conditions, []string{tc.want}) {
			t.Errorf("%s: got %q, %v, %v, want %s", name, qb.Conditions, err, qb.Error, tc.want)
		}
	}
}
