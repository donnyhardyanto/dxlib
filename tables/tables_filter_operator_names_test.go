package tables

import "testing"

// BUG-188: a table with no FilterableFieldNames refuses eq on a column that none of its
// lists names. Every other operator must refuse it too: with gt or like_any a
// caller could find out a hidden value step by step.
func TestEveryFilterOperatorRefusesAColumnNoListNames(t *testing.T) {
	values := map[string]any{
		"eq": "a", "ne": "a", "in": []any{"a"}, "not_in": []any{"a"}, "like": "a", "ilike": "a",
		"gt": "a", "gte": "a", "lt": "a", "lte": "a",
		"between": []any{"a", "b"}, "like_any": []any{"a"},
		"is_null": nil, "not_null": nil, "not_empty": nil, "not_null_and_not_empty": nil,
	}
	for op, value := range values {
		tbl := &DXRawTable{OrderByFieldNames: []string{"id"}}
		qb := tbl.NewTableSelectQueryBuilder()
		err := tbl.ProcessFilterKeyValues(qb, map[string]any{
			"password_hash": map[string]any{"op": op, "value": value},
		})
		if err == nil && qb.Error == nil {
			t.Errorf("%s: accepted on password_hash, which no list names: %v", op, qb.Conditions)
		}
	}
}

// A column that the search, sort or filter list names can be filtered with
// every operator, also when the table has no FilterableFieldNames.
func TestEveryFilterOperatorAcceptsAColumnAListNames(t *testing.T) {
	values := map[string]any{
		"eq": "a", "ne": "a", "in": []any{"a"}, "not_in": []string{"a"}, "like": "a", "ilike": "a",
		"gt": "a", "gte": "a", "lt": "a", "lte": "a",
		"between": []any{"a", "b"}, "like_any": []any{"a"},
		"is_null": nil, "not_null": nil, "not_empty": nil, "not_null_and_not_empty": nil,
	}
	tables := map[string]*DXRawTable{
		"search": {SearchTextFieldNames: []string{"name"}},
		"sort":   {OrderByFieldNames: []string{"name"}},
		"filter": {FilterableFieldNames: []string{"name"}},
	}
	for list, tbl := range tables {
		for op, value := range values {
			qb := tbl.NewTableSelectQueryBuilder()
			err := tbl.ProcessFilterKeyValues(qb, map[string]any{
				"name": map[string]any{"op": op, "value": value},
			})
			if err != nil || qb.Error != nil || len(qb.Conditions) != 1 {
				t.Errorf("%s: refused on a column of the %s list: %v, %v, %v", op, list, err, qb.Error, qb.Conditions)
			}
		}
	}
}
