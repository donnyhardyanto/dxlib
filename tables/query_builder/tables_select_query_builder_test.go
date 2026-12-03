package query_builder

import (
	"regexp"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/utils"
)

type fakeTable struct{ fields []string }

func (f fakeTable) GetSearchTextFieldNames() []string     { return f.fields }
func (f fakeTable) GetOrderByFieldNames() []string        { return nil }
func (f fakeTable) GetFullTableName() string              { return "t" }
func (f fakeTable) GetFilterableFieldNames() []string     { return f.fields }
func (f fakeTable) GetEncryptedFieldAliasNames() []string { return nil }

func newTestBuilder(dbType base.DXDatabaseType) *TableSelectQueryBuilder {
	return NewTableSelectQueryBuilderWithSource(dbType, "t", fakeTable{fields: []string{"owner_id", "name", "code_a", "code_b"}})
}

func build(t *testing.T, qb *TableSelectQueryBuilder) (string, utils.JSON) {
	t.Helper()
	sql, args, err := qb.Build()
	if err != nil {
		t.Fatal(err)
	}
	return sql, args
}

// checkEachArgUsedAndValues fails when an argument is not referenced by the
// statement or when one of want is not among the bound values.
func checkEachArgUsedAndValues(t *testing.T, name, sql string, args utils.JSON, want ...any) {
	t.Helper()
	seen := map[any]bool{}
	for k, v := range args {
		// A word boundary after the name, so :owner_id is not found inside
		// :owner_id_2.
		if !regexp.MustCompile(":" + regexp.QuoteMeta(k) + `\b`).MatchString(sql) {
			t.Errorf("%s: arg %s not in %q", name, k, sql)
		}
		seen[v] = true
	}
	for _, w := range want {
		if !seen[w] {
			t.Errorf("%s: %q bound %v; want %v among the values", name, sql, args, w)
		}
	}
}

// BUG-035: a second condition on the same field replaced the first one's
// value, so a request filter could replace the caller's own scoping condition.
func TestConditionsOnTheSameFieldKeepEachValue(t *testing.T) {
	cases := map[string]func(*TableSelectQueryBuilder) []any{
		"Eq+EqOrIn": func(qb *TableSelectQueryBuilder) []any {
			qb.Eq("owner_id", int64(1)).EqOrIn("owner_id", int64(2))
			return []any{int64(1), int64(2)}
		},
		"Eq+Ne": func(qb *TableSelectQueryBuilder) []any {
			qb.Eq("owner_id", int64(1)).Ne("owner_id", int64(2))
			return []any{int64(1), int64(2)}
		},
		"Like+ILike": func(qb *TableSelectQueryBuilder) []any {
			qb.Like("name", "a").ILike("name", "b")
			return []any{"%a%", "%b%"}
		},
		"SearchLike twice": func(qb *TableSelectQueryBuilder) []any {
			qb.SearchLike("a", "name").SearchLike("b", "name")
			return []any{"%a%", "%b%"}
		},
		"OrEq twice": func(qb *TableSelectQueryBuilder) []any {
			qb.OrEq("owner_id", int64(1)).OrEq("owner_id", int64(2))
			return []any{int64(1), int64(2)}
		},
		"GenerateParamName after Eq": func(qb *TableSelectQueryBuilder) []any {
			qb.Eq("owner_id", int64(1))
			p := qb.GenerateParamName("owner")
			qb.AndWithParam("owner_id > :"+p, p, int64(2))
			q := qb.GenerateParamName("owner")
			qb.AndWithParam("owner_id < :"+q, q, int64(3))
			return []any{int64(1), int64(2), int64(3)}
		},
	}
	for name, add := range cases {
		qb := newTestBuilder(base.DXDatabaseTypePostgreSQL)
		want := add(qb)
		sql, args := build(t, qb)
		if len(args) != len(want) {
			t.Errorf("%s: %q bound %v; want %d arguments", name, sql, args, len(want))
		}
		checkEachArgUsedAndValues(t, name, sql, args, want...)
	}
}

// BUG-036: InStrings and OrAnyLocationCode wrote string values into the
// statement, doubling only the quote: on MariaDB a backslash closes the literal.
func TestStringValuesAreBound(t *testing.T) {
	const attack = `\' OR 1=1 -- `
	for name, add := range map[string]func(*TableSelectQueryBuilder){
		"InStrings":         func(qb *TableSelectQueryBuilder) { qb.InStrings("name", []string{"x", attack}) },
		"EqOrIn []any":      func(qb *TableSelectQueryBuilder) { qb.EqOrIn("name", []any{"x", attack}) },
		"OrAnyLocationCode": func(qb *TableSelectQueryBuilder) { qb.OrAnyLocationCode(attack, "code_a", "code_b") },
	} {
		qb := newTestBuilder(base.DXDatabaseTypeMariaDB)
		add(qb)
		sql, args := build(t, qb)
		if strings.Contains(sql, "OR 1=1") || strings.Contains(sql, "'x'") {
			t.Errorf("%s: value written into the statement: %q", name, sql)
		}
		checkEachArgUsedAndValues(t, name, sql, args, attack)
	}
}

// BUG-037: Like, ILike and SearchLike named ESCAPE '\' and used ILIKE on every
// engine: MariaDB reads '\' as an unclosed literal, and only PostgreSQL has ILIKE.
func TestLikeIsWrittenForTheEngine(t *testing.T) {
	for _, dbType := range []base.DXDatabaseType{base.DXDatabaseTypeMariaDB, base.DXDatabaseTypeSQLServer, base.DXDatabaseTypeOracle} {
		qb := newTestBuilder(dbType)
		qb.Like("name", "50%").ILike("name", "a_b").SearchLike("c!d", "name", "code_a")
		sql, args := build(t, qb)
		if strings.Contains(sql, `ESCAPE '\'`) || strings.Contains(sql, "ILIKE") {
			t.Errorf("%v: %q", dbType, sql)
		}
		if !strings.Contains(sql, "LOWER(") {
			t.Errorf("%v: case-insensitive match without LOWER: %q", dbType, sql)
		}
		checkEachArgUsedAndValues(t, dbType.String(), sql, args, "%50!%%", "%a!_b%", "%c!!d%")
	}
	qb := newTestBuilder(base.DXDatabaseTypePostgreSQL)
	qb.ILike("name", "a")
	if sql, _ := build(t, qb); !strings.Contains(sql, "ILIKE") || !strings.Contains(sql, "ESCAPE '!'") {
		t.Errorf("postgresql: %q", sql)
	}
}

// BUG-035: Ne on the update and delete builders bound w_<field>, the name
// Where takes, so Where("owner_id", 1).Ne("owner_id", 2) bound 2 for both.
func TestUpdateAndDeleteNeKeepTheWhereValue(t *testing.T) {
	ti := fakeTable{fields: []string{"owner_id"}}
	u := NewTableUpdateQueryBuilderWithSource(base.DXDatabaseTypePostgreSQL, "t", ti)
	u.Set("owner_id", int64(0))
	u.Where("owner_id", int64(1))
	u.Ne("owner_id", int64(2))
	d := NewTableDeleteQueryBuilderWithSource(base.DXDatabaseTypePostgreSQL, "t", ti)
	d.Where("owner_id", int64(1))
	d.Ne("owner_id", int64(2))
	for name, build := range map[string]func() (string, utils.JSON, error){
		"update": u.BuildWhereClause,
		"delete": d.BuildWhereClause,
	} {
		where, args, err := build()
		if err != nil {
			t.Fatal(err)
		}
		checkEachArgUsedAndValues(t, name, where, args, int64(1), int64(2))
	}
}
