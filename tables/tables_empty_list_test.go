package tables

import (
	"slices"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/databases/db/query/builder"
	tableQueryBuilder "github.com/donnyhardyanto/dxlib/tables/query_builder"
	"github.com/donnyhardyanto/dxlib/types"
)

// BUG-193: a column is in no value of an empty list, so no row fits. Without a
// condition every row came back, as if the caller had asked for no filter.
func TestAnEmptyListOfInGivesNoRows(t *testing.T) {
	tbl := &DXRawTable{OrderByFieldNames: []string{"owner_id", "name", "tag_ids"}}
	// A request gives a []any; the code of a service can give a typed list.
	opIn := func(list any) func(qb *tableQueryBuilder.TableSelectQueryBuilder) {
		return func(qb *tableQueryBuilder.TableSelectQueryBuilder) {
			if err := tbl.ProcessFilterKeyValues(qb, map[string]any{"owner_id": map[string]any{"op": "in", "value": list}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, add := range map[string]func(qb *tableQueryBuilder.TableSelectQueryBuilder){
		"In":                           func(qb *tableQueryBuilder.TableSelectQueryBuilder) { qb.In("owner_id", []int64{}) },
		"InInt64":                      func(qb *tableQueryBuilder.TableSelectQueryBuilder) { qb.InInt64("owner_id", nil) },
		"InStrings":                    func(qb *tableQueryBuilder.TableSelectQueryBuilder) { qb.InStrings("name", []string{}) },
		"ArrayContainsAnyInt64":        func(qb *tableQueryBuilder.TableSelectQueryBuilder) { qb.ArrayContainsAnyInt64("tag_ids", nil) },
		"filter with op in, []any":     opIn([]any{}),
		"filter with op in, []string":  opIn([]string{}),
		"filter with op in, []int64":   opIn([]int64{}),
		"filter with op in, []float64": opIn([]float64{}),
		"filter with op in, nil list":  opIn([]string(nil)),
	} {
		qb := tableQueryBuilder.NewTableSelectQueryBuilderWithSource(base.DXDatabaseTypePostgreSQL, "t", tbl)
		add(qb)
		if qb.Error != nil || !slices.Equal(qb.Conditions, []string{"1=0"}) {
			t.Errorf("%s: got %q, %v, want 1=0", name, qb.Conditions, qb.Error)
		}
	}

	for name, add := range map[string]func(cg *builder.ConditionGroup){
		"InInt64":     func(cg *builder.ConditionGroup) { cg.InInt64("owner_id", nil) },
		"InStrings":   func(cg *builder.ConditionGroup) { cg.InStrings("name", nil) },
		"OrInStrings": func(cg *builder.ConditionGroup) { cg.OrInStrings([]string{"a", "b"}, nil) },
	} {
		cg := builder.NewConditionGroup("p")
		add(cg)
		if !slices.Equal(cg.Conditions, []string{"1=0"}) {
			t.Errorf("ConditionGroup.%s: got %q, want 1=0", name, cg.Conditions)
		}
	}
}

// A filter with a plain empty list, and a not_in with an empty list, exclude
// nothing: a page that sends its empty selection sees every row, as before.
func TestAnEmptyListThatExcludesNothing(t *testing.T) {
	tbl := &DXRawTable{OrderByFieldNames: []string{"owner_id", "tag_ids"},
		FieldTypeMapping: db.DXDatabaseTableFieldTypeMapping{"tag_ids": types.APIParameterTypeArrayInt64}}
	for name, filter := range map[string]map[string]any{
		"plain list":  {"owner_id": []any{}},
		"plain texts": {"owner_id": []string{}},
		"array field": {"tag_ids": []any{}},
		"op not_in":   {"owner_id": map[string]any{"op": "not_in", "value": []int64{}}},
	} {
		qb := tableQueryBuilder.NewTableSelectQueryBuilderWithSource(base.DXDatabaseTypePostgreSQL, "t", tbl)
		if err := tbl.ProcessFilterKeyValues(qb, filter); err != nil || qb.Error != nil || len(qb.Conditions) != 0 {
			t.Errorf("%s: got %q, %v, %v, want no condition", name, qb.Conditions, err, qb.Error)
		}
	}
}
