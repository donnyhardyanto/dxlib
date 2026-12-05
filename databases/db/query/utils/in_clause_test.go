package utils

import (
	"strconv"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
)

var inClauseEngines = []base.DXDatabaseType{base.DXDatabaseTypePostgreSQL, base.DXDatabaseTypeMariaDB, base.DXDatabaseTypeSQLServer, base.DXDatabaseTypeOracle}

// BUG-024: the removed SQLBuildWhereInClauseStrings wrote each value between
// quotes, so on MariaDB `\' OR 1=1 -- ` closed the literal. The For version
// binds every value.
func TestInClauseForBindsStringValues(t *testing.T) {
	hostile := `\' OR 1=1 -- `
	for _, dbType := range inClauseEngines {
		clause, args, err := SQLBuildWhereInClauseStringsFor(dbType, "t.code", []string{hostile, "b"}, "code_in")
		if err != nil {
			t.Fatalf("%v: %v", dbType, err)
		}
		if strings.Contains(clause, "OR 1=1") || strings.Contains(clause, "'") {
			t.Errorf("%v: value written into the statement: %q", dbType, clause)
		}
		if args["code_in_0"] != hostile || args["code_in_1"] != "b" || len(args) != 2 {
			t.Errorf("%v: args %v; want code_in_0 and code_in_1 bound", dbType, args)
		}
		for name := range args {
			if !strings.Contains(clause, ":"+name) {
				t.Errorf("%v: arg %s not referenced in %q", dbType, name, clause)
			}
		}
		field := QuoteFieldWithPrefixByDbType(dbType, "t.code")
		if want := "(" + field + " IN (:code_in_0,:code_in_1))"; clause != want {
			t.Errorf("%v: clause %q, want %q", dbType, clause, want)
		}
	}
}

func TestInClauseForInt64ValuesAreBound(t *testing.T) {
	for _, dbType := range inClauseEngines {
		clause, args, err := SQLBuildWhereInClauseInt64For(dbType, "id", []int64{3, 4}, "ids")
		if err != nil {
			t.Fatalf("%v: %v", dbType, err)
		}
		if want := "(" + QuoteIdentifierByDbType(dbType, "id") + " IN (:ids_0,:ids_1))"; clause != want {
			t.Errorf("%v: clause %q, want %q", dbType, clause, want)
		}
		if args["ids_0"] != int64(3) || args["ids_1"] != int64(4) {
			t.Errorf("%v: args %v", dbType, args)
		}
	}
}

func TestInClauseForOneValueIsAnEquality(t *testing.T) {
	for _, dbType := range inClauseEngines {
		clause, args, err := SQLBuildWhereInClauseStringsFor(dbType, "code", []string{"a"}, "p")
		if err != nil {
			t.Fatalf("%v: %v", dbType, err)
		}
		if want := QuoteIdentifierByDbType(dbType, "code") + " = :p_0"; clause != want || args["p_0"] != "a" || len(args) != 1 {
			t.Errorf("%v: %q %v; want %q with p_0=a", dbType, clause, args, want)
		}
	}
}

// An empty list matches nothing; the removed inline helpers returned "", which
// a caller joining conditions dropped, so the filter matched every row.
func TestInClauseForEmptyListMatchesNothing(t *testing.T) {
	for _, dbType := range inClauseEngines {
		for name, build := range map[string]func() (string, int, error){
			"strings": func() (string, int, error) {
				c, a, err := SQLBuildWhereInClauseStringsFor(dbType, "code", nil, "p")
				return c, len(a), err
			},
			"int64": func() (string, int, error) {
				c, a, err := SQLBuildWhereInClauseInt64For(dbType, "id", []int64{}, "p")
				return c, len(a), err
			},
		} {
			clause, n, err := build()
			if err != nil || clause != "1=0" || n != 0 {
				t.Errorf("%v %s: %q, %d args, %v; want 1=0 and no arguments", dbType, name, clause, n, err)
			}
		}
	}
}

// ORA-01795: an Oracle IN list takes at most 1000 expressions.
func TestInClauseForSplitsOracleListsAtAThousand(t *testing.T) {
	values := make([]int64, 1001)
	for i := range values {
		values[i] = int64(i)
	}
	clause, args, err := SQLBuildWhereInClauseInt64For(base.DXDatabaseTypeOracle, "id", values, "p")
	if err != nil {
		t.Fatal(err)
	}
	if len(args) != 1001 {
		t.Fatalf("%d args, want 1001", len(args))
	}
	if strings.Count(clause, " IN (") != 2 || strings.Count(clause, " OR ") != 1 {
		t.Fatalf("clause has %d lists and %d ORs, want 2 and 1", strings.Count(clause, " IN ("), strings.Count(clause, " OR "))
	}
	lists := strings.Split(strings.TrimSuffix(strings.TrimPrefix(clause, "("), ")"), " OR ")
	if n := strings.Count(lists[0], ":p_"); n != 1000 {
		t.Errorf("first list holds %d values, want 1000", n)
	}
	if !strings.HasSuffix(lists[1], `"ID" IN (:p_1000)`) {
		t.Errorf("second list %q, want the 1001st value alone", lists[1])
	}
	// The other engines take the list whole.
	clause, _, err = SQLBuildWhereInClauseInt64For(base.DXDatabaseTypePostgreSQL, "id", values, "p")
	if err != nil || strings.Count(clause, " IN (") != 1 {
		t.Errorf("PostgreSQL: %d lists, %v; want one", strings.Count(clause, " IN ("), err)
	}
}

func TestInClauseForRefusesMoreValuesThanTheEngineBinds(t *testing.T) {
	for _, dbType := range inClauseEngines {
		limit, err := SQLInClauseParameterLimit(dbType)
		if err != nil {
			t.Fatal(err)
		}
		at := make([]string, limit)
		if _, _, err := SQLBuildWhereInClauseStringsFor(dbType, "code", at, "p"); err != nil {
			t.Errorf("%v: %d values refused: %v", dbType, limit, err)
		}
		over := make([]string, limit+1)
		_, _, err = SQLBuildWhereInClauseStringsFor(dbType, "code", over, "p")
		if err == nil {
			t.Fatalf("%v: %d values accepted", dbType, limit+1)
		}
		for _, want := range []string{"SQL_IN_CLAUSE_TOO_MANY_VALUES", strconv.Itoa(limit + 1), strconv.Itoa(limit)} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%v: error %q does not name %s", dbType, err, want)
			}
		}
	}
	// 2100 per request, less sp_executesql's @stmt and @params.
	if limit, _ := SQLInClauseParameterLimit(base.DXDatabaseTypeSQLServer); limit != 2098 {
		t.Errorf("SQL Server limit %d, want 2098", limit)
	}
}

func TestInClauseForRefusesBadNames(t *testing.T) {
	for _, field := range []string{"", "a.b.c", "a..b", ".a", "a.", "code; DROP TABLE t", "1code", `co"de`} {
		if _, _, err := SQLBuildWhereInClauseStringsFor(base.DXDatabaseTypeMariaDB, field, []string{"x"}, "p"); err == nil || !strings.Contains(err.Error(), "SQL_IN_CLAUSE_INVALID_FIELD_NAME") {
			t.Errorf("field %q: %v; want it refused", field, err)
		}
	}
	for _, prefix := range []string{"", "1p", "p.q", "p-q", "p q", ":p"} {
		if _, _, err := SQLBuildWhereInClauseInt64For(base.DXDatabaseTypePostgreSQL, "id", []int64{1}, prefix); err == nil || !strings.Contains(err.Error(), "SQL_IN_CLAUSE_INVALID_ARGUMENT_PREFIX") {
			t.Errorf("prefix %q: %v; want it refused", prefix, err)
		}
	}
	if _, _, err := SQLBuildWhereInClauseInt64For(base.UnknownDatabaseType, "id", []int64{1}, "p"); err == nil {
		t.Error("an unknown database type was accepted")
	}
}

// The cases the removed inline helpers were tested with, through the For
// versions: a quote or a backslash in a value is bound as it is, never written
// into the statement.
func TestInClauseForBindsQuotesAndBackslashesAsTheyAre(t *testing.T) {
	values := []string{"a", "b'c", `d\`, `e\'f`}
	for _, dbType := range inClauseEngines {
		clause, args, err := SQLBuildWhereInClauseStringsFor(dbType, "code", values, "p")
		if err != nil {
			t.Fatalf("%v: %v", dbType, err)
		}
		if strings.ContainsAny(clause, `'\`) {
			t.Errorf("%v: a value was written into the statement: %q", dbType, clause)
		}
		if len(args) != len(values) {
			t.Fatalf("%v: %d args, want %d", dbType, len(args), len(values))
		}
		for i, v := range values {
			if got := args["p_"+strconv.Itoa(i)]; got != v {
				t.Errorf("%v: p_%d = %q, want %q", dbType, i, got, v)
			}
		}
	}
}
