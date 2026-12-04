package tables

import (
	"context"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-141: a table update with a nil or empty where changed every row of the
// table. DXRawTable's updates go through Update and TxUpdate of package db,
// its builder update through TxUpdateWithUpdateQueryBuilder2; both refuse it
// now, naming the table, and nothing is sent.
func TestTableUpdateRefusesAnEmptyWhere(t *testing.T) {
	d, rec := builtInFieldsDB(t)
	raw := builtInFieldsRaw(d)
	refused := func(name string, err error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), "UPDATE without WHERE clause is not allowed") || !strings.Contains(err.Error(), "widget") {
			t.Errorf("%s: %v; want the refusal naming the table", name, err)
		}
	}
	for name, where := range map[string]utils.JSON{"nil": nil, "empty": {}} {
		_, err := raw.UpdateSimple(context.Background(), utils.JSON{"name": "x"}, where)
		refused("DXRawTable.UpdateSimple where="+name, err)
		_, _, err = raw.UpdateAuto(context.Background(), nil, utils.JSON{"name": "x"}, where, nil)
		refused("DXRawTable.UpdateAuto where="+name, err)
	}
	tx, err := d.Connection.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	dtx := &databases.DXDatabaseTx{Tx: tx, Ctx: context.Background(), Database: d}
	tqb := raw.NewTableUpdateQueryBuilder()
	tqb.UpdateQueryBuilder.Set("name", "x")
	_, _, err = raw.TxUpdateWithBuilderAuto(dtx, tqb)
	refused("DXRawTable.TxUpdateWithBuilderAuto", err)
	if calls := rec.Calls(); len(calls) != 0 {
		t.Errorf("sent %q; want nothing sent", calls[0].Query)
	}
}
