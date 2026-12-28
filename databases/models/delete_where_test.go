package models

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
)

// ModelDBTable.Delete with an empty where must be refused before anything is
// sent, as Update is: it wrote "WHERE " with nothing after it.
func TestDeleteRefusesAnEmptyWhere(t *testing.T) {
	orders := NewModelDBTable(NewModelDBSchema(nil, "app", 1), "orders", 1, map[string]*ModelDBField{"id": {}}, ModelDBTDEConfig{})
	for _, driverName := range []string{"postgres", "mariadb", "sqlserver", "oracle"} {
		dbType := base.StringToDXDatabaseType(driverName)
		db, rec := fakesql.Open(driverName, nil)
		for _, where := range []string{"", " \n"} {
			if err := orders.Delete(db.DB, dbType, where); err == nil || !strings.Contains(err.Error(), "orders") {
				t.Errorf("%s where %q: error %v; want a refusal naming the table", driverName, where, err)
			}
		}
		for _, c := range rec.Calls() {
			t.Errorf("%s: sent %q; want nothing sent", driverName, c.Query)
		}
		if err := orders.Delete(db.DB, dbType, "id = 1"); err != nil || len(rec.Calls()) != 1 {
			t.Errorf("%s: a delete with a condition gave %v and sent %d statements; want 1", driverName, err, len(rec.Calls()))
		}
		_ = db.Close()
	}
}
