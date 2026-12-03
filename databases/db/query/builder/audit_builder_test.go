package builder

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
)

// BUG-022: SearchLike escaped % and _ with a backslash but wrote no ESCAPE
// clause. SQL Server, Oracle and SQLite have no default LIKE escape, so there a
// search for "50%" matched "50\" followed by anything, and a backslash in the
// search text was doubled into the pattern.
func TestConditionGroupSearchLikeNamesItsEscape(t *testing.T) {
	cg := NewConditionGroup("p").SearchLike(`50%_a\b!`, "name", "code")
	sql := cg.Build()
	if strings.Count(sql, "ESCAPE '!'") != 2 {
		t.Fatalf("SQL %q: want ESCAPE '!' after each LIKE", sql)
	}
	var got string
	for _, v := range cg.Args {
		got = v.(string)
	}
	if want := `%50!%!_a\b!!%`; got != want {
		t.Fatalf("pattern %q, want %q", got, want)
	}
}

// BUG-023: In and NotIn wrote string values into the statement between quotes,
// doubling only the quote. MariaDB and MySQL treat a backslash in a string
// literal as an escape by default, so the value \' OR 1=1 -- closed the
// literal and ran the rest as SQL.
func TestInClauseBindsStringValues(t *testing.T) {
	hostile := `\' OR 1=1 -- `
	for _, dbType := range []base.DXDatabaseType{base.DXDatabaseTypePostgreSQL, base.DXDatabaseTypeMariaDB, base.DXDatabaseTypeSQLServer, base.DXDatabaseTypeOracle} {
		qb := NewSelectQueryBuilder(dbType)
		qb.Args["existing"] = 1
		qb.And(qb.BuildInClause("code", []string{hostile, "b"}))
		qb.NotIn("other", []string{hostile})
		qb.NotIn("other", []string{"c"})
		where, args, err := qb.Build()
		if err != nil {
			t.Fatalf("%v: %v", dbType, err)
		}
		if strings.Contains(where, "OR 1=1") || strings.Contains(where, "'") {
			t.Errorf("%v: value written into the statement: %q", dbType, where)
		}
		var bound []string
		for k, v := range args {
			if s, ok := v.(string); ok {
				if !strings.Contains(where, ":"+k) {
					t.Errorf("%v: arg %q not referenced in %q", dbType, k, where)
				}
				bound = append(bound, s)
			}
		}
		if len(bound) != 4 || args["existing"] != 1 {
			t.Errorf("%v: args %v; want the four strings bound and the existing arg kept", dbType, args)
		}
	}
}

// BUG-028: Where on the update and delete builders named its argument
// "w_<field>", so a second Where on the same field replaced the first one's
// value: Where("id", 1).Where("id", 2) deleted the rows with id 2, where the
// caller asked for none.
func TestWhereOnTheSameFieldKeepsEachValue(t *testing.T) {
	d := NewDeleteQueryBuilder(base.DXDatabaseTypePostgreSQL).Where("id", 1).Where("id", 2)
	u := NewUpdateQueryBuilder(base.DXDatabaseTypePostgreSQL).Set("a", 0).Where("id", 1).Where("id", 2)
	for name, build := range map[string]func() (string, map[string]any, error){
		"delete": func() (string, map[string]any, error) { w, a, err := d.BuildWhereClause(); return w, a, err },
		"update": func() (string, map[string]any, error) { w, a, err := u.BuildWhereClause(); return w, a, err },
	} {
		where, args, err := build()
		if err != nil {
			t.Fatal(err)
		}
		seen := map[any]bool{}
		for k, v := range args {
			if !strings.Contains(where, ":"+k) {
				t.Errorf("%s: arg %s not in %q", name, k, where)
			}
			seen[v] = true
		}
		if !seen[1] || !seen[2] {
			t.Errorf("%s: %q bound %v; want both 1 and 2", name, where, args)
		}
	}
}

// BUG-029: Returning on the insert, update and delete builders took any text.
// The Oracle path writes those names unquoted into RETURNING ... INTO and into
// the SELECT it runs before an update or delete, so SQL in a name ran.
func TestReturningRefusesWhatIsNotAnIdentifier(t *testing.T) {
	hostile := "id FROM users; --"
	o := base.DXDatabaseTypeOracle
	if NewInsertQueryBuilder(o).Set("a", 1).Returning(hostile).Error == nil {
		t.Error("insert: accepted")
	}
	if NewUpdateQueryBuilder(o).Set("a", 1).Returning(hostile).Error == nil {
		t.Error("update: accepted")
	}
	if NewDeleteQueryBuilder(o).Where("id", 1).Returning(hostile).Error == nil {
		t.Error("delete: accepted")
	}
	if NewInsertQueryBuilder(o).Returning("id", "t.created_at").Error != nil {
		t.Error("valid names refused")
	}
}
