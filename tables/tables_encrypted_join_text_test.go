package tables

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db/query/builder"
)

// BUG-197: the select of a table with encrypted columns reads a join given as
// text. A part that it did not know was left out with no error, so the
// condition in it was gone and the result held more rows.
func TestAJoinTextThatIsNotReadInFullIsRefused(t *testing.T) {
	const known = "INNER JOIN branch ON widget.branch_id = branch.id"
	for name, join := range map[string]any{
		"a second condition":   known + " AND branch.owner_id = 5",
		"another operator":     "INNER JOIN branch ON widget.branch_id = branch.id OR 1 = 1",
		"a where":              known + " WHERE branch.owner_id = 5",
		"an outer join behind": known + " LEFT OUTER JOIN city ON city.id = branch.city_id",
		"a join with no type":  known + " JOIN city ON city.id = branch.city_id",
		"a text before":        "NATURAL " + known,
		"no join at all":       "branch.owner_id = 5",
		"a value and no space": known + " branch.owner_id='Ani'",
		"another type":         []string{known},
	} {
		qb := builder.NewSelectQueryBuilder(base.DXDatabaseTypePostgreSQL)
		err := convertJoinToQueryBuilder(qb, join)
		if err == nil {
			t.Errorf("%s: no error, joins = %+v", name, qb.Joins)
		} else if strings.Contains(err.Error(), "= 5") || strings.Contains(err.Error(), "Ani") {
			t.Errorf("%s: the error holds a value of the condition: %v", name, err)
		}
	}
}

func TestAJoinTextThatIsReadInFullIsAccepted(t *testing.T) {
	for join, want := range map[any]int{
		nil: 0, "": 0, "  ": 0,
		" INNER JOIN branch b ON widget.branch_id = b.id ":                                                  1,
		"inner join branch as b on widget.branch_id=b.id\n\tLEFT JOIN app.city ON city.id = b.city_id":      2,
		"RIGHT JOIN a ON a.id = widget.a_id FULL JOIN b ON b.id = widget.b_id LEFT JOIN c ON c.id = b.c_id": 3,
	} {
		qb := builder.NewSelectQueryBuilder(base.DXDatabaseTypePostgreSQL)
		if err := convertJoinToQueryBuilder(qb, join); err != nil || len(qb.Joins) != want {
			t.Errorf("%q: %d joins, %v, want %d", join, len(qb.Joins), err, want)
		}
	}
}
