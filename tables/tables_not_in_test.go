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

// BUG-230: the filters in and not_in had each a reading of the list: not_in refused the
// booleans and the Go ints that in accepts, and named no value in its error.
func TestInAndNotInAcceptTheSameLists(t *testing.T) {
	tbl := &DXRawTable{OrderByFieldNames: []string{"f"}}
	for name, tc := range map[string]struct {
		value   any
		in      string // "" for a refusal
		refused string
	}{
		"texts":            {[]any{"a", "b"}, `"f" IN (:in__0, :in__1)`, ""},
		"whole numbers":    {[]any{float64(1), int64(2), 3}, `"f" IN (1, 2, 3)`, ""},
		"booleans":         {[]any{true, false}, `"f" IN (:in__0, :in__1)`, ""},
		"[]float64":        {[]float64{1, 2}, `"f" IN (1, 2)`, ""},
		"a fraction":       {[]any{float64(1), 2.5}, "", "field f: list item 1 is a number that is not whole"},
		"past 2^53":        {[]any{float64(1 << 60)}, "", "field f: list item 0 is a number that is not whole, or is past 2^53-1"},
		"[]float64, 2.5":   {[]float64{1, 2.5}, "", "field f: list item 1 is a number that is not whole"},
		"text and number":  {[]any{"a", float64(5)}, "", "field f: list item 1 is a number in a list that starts with a text"},
		"text and boolean": {[]any{"a", true}, "", "field f: list item 1 is a bool in a list that starts with a text"},
		"a null":           {[]any{"a", nil}, "", "field f: list item 1 is a null"},
		"a list":           {[]any{[]any{"a"}}, "", "field f: list item 0 is a value of type []interface {}"},
	} {
		for op, code := range map[string]string{"in": "FILTER_VALUE_NOT_SUPPORTED:", "not_in": "NOT_IN_REQUIRES_INT64_OR_STRING_ARRAY:"} {
			qb := tableQueryBuilder.NewTableSelectQueryBuilderWithSource(base.DXDatabaseTypePostgreSQL, "t", tbl)
			err := tbl.ProcessFilterKeyValues(qb, map[string]any{"f": map[string]any{"op": op, "value": tc.value}})
			if err == nil {
				err = qb.Error
			}
			if tc.in == "" {
				if err == nil || !strings.Contains(err.Error(), code+tc.refused) {
					t.Errorf("%s, %s: got %q, %v, want %s%s", op, name, qb.Conditions, err, code, tc.refused)
				}
				continue
			}
			want := tc.in
			if op == "not_in" {
				want = strings.Replace(want, " IN ", " NOT IN ", 1)
			}
			if err != nil || !slices.Equal(qb.Conditions, []string{want}) {
				t.Errorf("%s, %s: got %q, %v, want %s", op, name, qb.Conditions, err, want)
			}
		}
	}
}
