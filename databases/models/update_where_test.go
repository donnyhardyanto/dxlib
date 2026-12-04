package models

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
)

// BUG-141: ModelDBTable.Update with an empty where wrote "UPDATE ... WHERE "
// and left the database to refuse the broken statement. It is refused now,
// naming the table, before anything is sent.
func TestModelUpdateRefusesAnEmptyWhere(t *testing.T) {
	db, err := sql.Open("dxlib-models-recorder", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	orders := ordersTable(t)
	for _, dbType := range []base.DXDatabaseType{base.DXDatabaseTypePostgreSQL, base.DXDatabaseTypeMariaDB, base.DXDatabaseTypeSQLServer, base.DXDatabaseTypeOracle} {
		for _, where := range []string{"", "   "} {
			recorder.mu.Lock()
			recorder.queries = nil
			recorder.mu.Unlock()
			err := orders.Update(db, dbType, map[string]any{"total": 3}, where)
			if err == nil || !strings.Contains(err.Error(), "UPDATE without WHERE clause is not allowed: table=") || !strings.Contains(err.Error(), "orders") {
				t.Errorf("%s Update where=%q: %v; want the refusal naming the table", dbType, where, err)
			}
			recorder.mu.Lock()
			sent := append([]string(nil), recorder.queries...)
			recorder.mu.Unlock()
			if len(sent) != 0 {
				t.Errorf("%s Update where=%q: sent %q; want nothing sent", dbType, where, sent)
			}
		}
	}
}
