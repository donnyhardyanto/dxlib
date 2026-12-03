package databases

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-033: Select, Count, SelectPaging, Insert, Update and Delete retry a
// statement that failed on a connection error, reconnecting between tries, but
// stored the reconnect's result in the same err: when every try failed and the
// last reconnect succeeded they returned no rows, no result and a nil error, so
// a caller took a statement that never ran for one that did.
func TestRetriedStatementsReturnTheirLastError(t *testing.T) {
	ctx := context.Background()
	reset := func(string, []driver.NamedValue) fakesql.Result {
		return fakesql.Result{Err: errors.New("read tcp 10.0.0.1:5432: connection reset by peer")}
	}
	conn, rec := fakesql.Open("postgres", reset)
	defer conn.Close()
	d := &DXDatabase{NameId: "test", DatabaseType: base.DXDatabaseTypePostgreSQL, Connection: conn, Connected: true}
	where := utils.JSON{"id": 1}
	checks := map[string]func() error{
		"Select": func() error {
			_, _, err := d.Select(ctx, "t", nil, nil, where, nil, nil, nil, nil, nil, nil, nil)
			return err
		},
		"Count": func() error { _, err := d.Count(ctx, "t", where, nil); return err },
		"SelectPaging": func() error {
			_, _, _, err := d.SelectPaging(ctx, 0, 10, "t", nil, nil, where, nil, nil, nil, nil)
			return err
		},
		"Insert": func() error { _, _, err := d.Insert(ctx, "t", utils.JSON{"a": 1}, nil); return err },
		"Update": func() error { _, _, err := d.Update(ctx, "t", utils.JSON{"a": 1}, where, nil); return err },
		"Delete": func() error { _, _, err := d.Delete(ctx, "t", where, nil); return err },
	}
	for name, run := range checks {
		before := len(rec.Calls())
		if err := run(); err == nil {
			t.Errorf("%s: nil error after %d failed tries", name, len(rec.Calls())-before)
		}
	}
}
