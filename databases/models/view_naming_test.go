package models

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/types"
)

type viewNaming struct {
	orders     *ModelDBTable
	view       *ModelDBView
	viewOfView *ModelDBView
	rawView    *ModelDBView
	mv         *ModelDBMaterializedView
	mvFromRef  *ModelDBMaterializedView
	index      *ModelDBIndex
}

func viewNamingModel() viewNaming {
	db := NewModelDB("shop", nil)
	sales := NewModelDBSchema(db, "sales", 1)
	var m viewNaming
	m.orders = NewModelDBTable(sales, "orders", 1, map[string]*ModelDBField{
		"id":    {Order: 1, Type: types.DataTypeInt64, IsPrimaryKey: true},
		"total": {Order: 2, Type: types.DataTypeInt64},
	}, ModelDBTDEConfig{})
	m.view = NewModelDBView(sales, "orders_v", m.orders).
		AddColumn(m.orders.Fields["id"], "id").
		AddColumn(m.orders.Fields["total"], "total")
	m.viewOfView = NewModelDBView(sales, "orders_vv", m.orders).
		AddColumn(m.orders.Fields["id"], "id").
		AddJoin(ModelDBJoinTypeInner, &m.view.ModelDBEntity, m.orders.Fields["id"], m.orders.Fields["id"])
	m.rawView = NewModelDBViewRawSQL(sales, "orders_raw_v", "SELECT 1 AS one")
	m.mv = NewModelDBMaterializedView(sales, "orders_mv", m.orders, false, []string{"id"}).
		AddColumn(m.orders.Fields["id"], "id")
	m.mvFromRef = NewModelDBMaterializedViewFromViewRef(sales, "orders_ref_mv",
		NewModelDBViewRefFromView(m.view, "ov"), false, nil).
		AddColumnExpr("ov.id AS id").
		AddJoinByName(ModelDBJoinTypeLeft, NewModelDBViewRef(sales, "orders_vv", "vv"), "ov.id", "vv.id")
	m.index = NewModelDBIndexForMaterializedView(m.mv, "orders_mv_total", 1, []ModelDBIndexColumn{{Name: "total"}}, false)
	return m
}

// viewNamingDDL is every statement the model writes that names a view or a
// materialized view.
func viewNamingDDL(t *testing.T, m viewNaming, dbType base.DXDatabaseType) []string {
	t.Helper()
	var out []string
	for _, v := range []*ModelDBView{m.view, m.viewOfView, m.rawView} {
		ddl, err := v.CreateDDL(dbType)
		if err != nil {
			t.Fatalf("%s %s: %v", dbType, v.Name, err)
		}
		out = append(out, ddl, v.DropDDL(dbType))
	}
	for _, mv := range []*ModelDBMaterializedView{m.mv, m.mvFromRef} {
		ddl, err := mv.CreateDDL(dbType)
		if err != nil {
			t.Fatalf("%s %s: %v", dbType, mv.Name, err)
		}
		refresh, err := mv.RefreshDDL(dbType, false)
		if err != nil {
			t.Fatalf("%s %s refresh: %v", dbType, mv.Name, err)
		}
		out = append(out, ddl, refresh, mv.DropDDL(dbType))
	}
	ddl, err := m.index.CreateDDL(dbType)
	if err != nil {
		t.Fatalf("%s index: %v", dbType, err)
	}
	return append(out, ddl)
}

// BUG-136: on MariaDB a schema's view and materialized view were written
// sales.orders_v, view orders_v of database sales, which the virtual schema
// does not create: CREATE VIEW failed (Error 1049). They are now the single
// identifier `sales.orders_v` in the current database, as tables are, in
// every statement that names them: create, the join to a view, a view
// reference, index, refresh and drop. The other engines' statements are
// pinned as they were before the fix.
func TestViewsAreNamedAsCreated(t *testing.T) {
	m := viewNamingModel()
	for _, dbType := range []base.DXDatabaseType{base.DXDatabaseTypeMariaDB, base.DXDatabaseTypePostgreSQL, base.DXDatabaseTypeSQLServer, base.DXDatabaseTypeOracle} {
		got := strings.Join(viewNamingDDL(t, m, dbType), "")
		file := filepath.Join("testdata", "view_names", dbType.String()+".sql")
		want, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if got != string(want) {
			t.Errorf("%s: the statements differ from %s; got:\n%s", dbType, file, got)
		}
	}
}
