package tables

import (
	"slices"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	tableQueryBuilder "github.com/donnyhardyanto/dxlib/tables/query_builder"
)

// BUG-194: a list in a request arrives as []any, with float64 for a number. not_in
// refused every such list.
func TestNotInTakesTheListOfARequest(t *testing.T) {
	tbl := &DXRawTable{OrderByFieldNames: []string{"f"}}
	for name, tc := range map[string]struct {
		value []any
		want  string // "" for an error
		args  []any
	}{
		"texts":           {[]any{"a", "b"}, `"f" NOT IN (:in__0, :in__1)`, []any{"a", "b"}},
		"numbers":         {[]any{float64(1), float64(2)}, `"f" NOT IN (1, 2)`, nil},
		"empty":           {[]any{}, "-", nil},
		"a fraction":      {[]any{float64(1), 2.5}, "", nil},
		"text and number": {[]any{"a", float64(5)}, "", nil},
		"null":            {[]any{"a", nil}, "", nil},
	} {
		qb := tableQueryBuilder.NewTableSelectQueryBuilderWithSource(base.DXDatabaseTypePostgreSQL, "t", tbl)
		err := tbl.ProcessFilterKeyValues(qb, map[string]any{"f": map[string]any{"op": "not_in", "value": tc.value}})
		if err == nil {
			err = qb.Error
		}
		switch tc.want {
		case "":
			if err == nil || !strings.Contains(err.Error(), "NOT_IN_REQUIRES_INT64_OR_STRING_ARRAY") {
				t.Errorf("%s: got %q, %v, want a refusal", name, qb.Conditions, err)
			}
		case "-":
			if err != nil || len(qb.Conditions) != 0 {
				t.Errorf("%s: got %q, %v, want no condition", name, qb.Conditions, err)
			}
		default:
			if err != nil || !slices.Equal(qb.Conditions, []string{tc.want}) {
				t.Errorf("%s: got %q, %v, want %s", name, qb.Conditions, err, tc.want)
			}
			for _, a := range tc.args {
				found := false
				for _, v := range qb.Args {
					found = found || v == a
				}
				if !found {
					t.Errorf("%s: %v is not bound: %v", name, a, qb.Args)
				}
			}
		}
	}
}
