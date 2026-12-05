//go:build integration

package models

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	databaseDb "github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/types"
	"github.com/jmoiron/sqlx"
)

// BUG-136: on a live engine, a model with schema "sales" creates its tables,
// views and materialized views, a consumer reads the views by their logical
// name (sales.orders_v, as a list view is named) through dxlib's runtime
// select, the materialized views are refreshed and everything is dropped.
// On MariaDB a view named sales.orders_v is view orders_v of database sales,
// which does not exist under the virtual schema (Error 1049); the views must
// be the single identifier `sales.orders_v`, as tables are (BUG-126).
//
// The engines and DSNs are those of encryption_integration_test.go; an engine
// whose DSN is not set is skipped.

type itViewModel struct {
	customers, orders              *ModelDBTable
	customersView, ordersView      *ModelDBView
	ordersOfCustomers              *ModelDBView // joins the view ordersView
	ordersMV, ordersFromViewMV     *ModelDBMaterializedView
	tables                         []*ModelDBTable
	views                          []*ModelDBView
	materializedViews              []*ModelDBMaterializedView
	logicalViewName, logicalMVName string
	logicalMVFromViewName          string
	physicalNames                  []string // as information_schema lists them on MariaDB
}

func itNewViewModel() *itViewModel {
	db := NewModelDB("shop", nil)
	sales := NewModelDBSchema(db, "sales", 1)
	m := &itViewModel{}
	m.customers = NewModelDBTable(sales, "customers", 1, map[string]*ModelDBField{
		"id":   {Order: 1, Type: types.DataTypeInt64, IsPrimaryKey: true},
		"name": {Order: 2, Type: types.DataTypeString},
	}, ModelDBTDEConfig{})
	m.orders = NewModelDBTable(sales, "orders", 2, map[string]*ModelDBField{
		"id":          {Order: 1, Type: types.DataTypeInt64, IsPrimaryKey: true},
		"customer_id": {Order: 2, Type: types.DataTypeInt64},
		"total":       {Order: 3, Type: types.DataTypeInt64},
	}, ModelDBTDEConfig{})
	m.tables = []*ModelDBTable{m.customers, m.orders}

	// A view of two tables, and a view of a view: the second joins the
	// first as a view entity.
	m.ordersView = NewModelDBView(sales, "orders_v", m.orders).
		AddColumn(m.orders.Fields["id"], "id").
		AddColumn(m.orders.Fields["customer_id"], "customer_id").
		AddColumn(m.orders.Fields["total"], "total").
		AddColumnFromTable(&m.customers.ModelDBEntity, m.customers.Fields["name"], "customer_name").
		AddJoin(ModelDBJoinTypeInner, &m.customers.ModelDBEntity, m.orders.Fields["customer_id"], m.customers.Fields["id"])
	m.customersView = NewModelDBView(sales, "customers_v", m.customers).
		AddColumn(m.customers.Fields["id"], "id").
		AddColumn(m.customers.Fields["name"], "name")
	m.ordersOfCustomers = NewModelDBView(sales, "customer_orders_v", m.customers).
		AddColumn(m.customers.Fields["id"], "customer_id").
		AddJoin(ModelDBJoinTypeInner, &m.ordersView.ModelDBEntity, m.customers.Fields["id"], m.orders.Fields["customer_id"])
	m.views = []*ModelDBView{m.ordersView, m.customersView, m.ordersOfCustomers}

	// A materialized view of a table, with its unique index, and one of a
	// view joined by name to another view.
	m.ordersMV = NewModelDBMaterializedView(sales, "orders_mv", m.orders, false, []string{"id"}).
		AddColumn(m.orders.Fields["id"], "id").
		AddColumn(m.orders.Fields["total"], "total")
	m.ordersFromViewMV = NewModelDBMaterializedViewFromViewRef(sales, "orders_named_mv",
		NewModelDBViewRefFromView(m.ordersView, "ov"), false, []string{"id"}).
		AddColumnExpr("ov.id AS id").
		AddColumnExpr("cv.name AS name").
		AddJoinByName(ModelDBJoinTypeInner, NewModelDBViewRefFromView(m.customersView, "cv"), "ov.customer_id", "cv.id")
	m.materializedViews = []*ModelDBMaterializedView{m.ordersMV, m.ordersFromViewMV}

	m.logicalViewName = m.ordersView.FullViewName()
	m.logicalMVName = m.ordersMV.FullMaterializedViewName()
	m.logicalMVFromViewName = m.ordersFromViewMV.FullMaterializedViewName()
	m.physicalNames = []string{"sales.orders_v", "sales.customers_v", "sales.customer_orders_v", "sales.orders_mv", "sales.orders_named_mv"}
	return m
}

// itStatements splits a model DDL into the statements one Exec runs.
func itStatements(ddl string) []string {
	var out []string
	for _, s := range strings.Split(ddl, ";\n") {
		s = strings.TrimSpace(s)
		body := s
		for strings.HasPrefix(body, "--") {
			if i := strings.Index(body, "\n"); i >= 0 {
				body = strings.TrimSpace(body[i+1:])
			} else {
				body = ""
			}
		}
		if body != "" {
			out = append(out, s)
		}
	}
	return out
}

func itExecDDL(t *testing.T, db *sql.DB, dbType base.DXDatabaseType, what, ddl string) {
	t.Helper()
	for _, s := range itStatements(ddl) {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %s failed: %v\nstatement:\n%s", dbType, what, err, s)
		}
	}
}

// itRuntimeDB wraps the connection as dxlib's runtime holds it: the driver
// name tells databases/db the engine ("pgx" names none; dxlib opens
// PostgreSQL as "postgres").
func itRuntimeDB(db *sql.DB, driver string) *sqlx.DB {
	if driver == "pgx" {
		driver = "postgres"
	}
	return sqlx.NewDb(db, driver)
}

// itRuntimeSelect reads a view the way a consumer's list view is read: by its
// logical name, through databases/db.Select.
func itRuntimeSelect(t *testing.T, db *sql.DB, driver string, dbType base.DXDatabaseType, name string, fields []string) []map[string]any {
	t.Helper()
	_, rows, err := databaseDb.Select(context.Background(), itRuntimeDB(db, driver), name, nil, fields,
		nil, nil, nil, nil, databaseDb.DXDatabaseTableFieldsOrderBy{"id": "asc"}, nil, nil, nil)
	if err != nil {
		t.Fatalf("%s: runtime select from %s failed: %v", dbType, name, err)
	}
	out := make([]map[string]any, len(rows))
	for i, r := range rows {
		lower := map[string]any{}
		for k, v := range r {
			lower[strings.ToLower(k)] = v
		}
		out[i] = lower
	}
	return out
}

func itInt(t *testing.T, v any) int64 {
	t.Helper()
	switch x := v.(type) {
	case int64:
		return x
	case int32:
		return int64(x)
	case int:
		return int64(x)
	case []byte:
		var n int64
		for _, c := range x {
			n = n*10 + int64(c-'0')
		}
		return n
	}
	t.Fatalf("not an integer: %T %v", v, v)
	return 0
}

func itString(v any) string {
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func TestModelViewsOnLiveEngines(t *testing.T) {
	for _, e := range itEngines {
		if e.dbType != base.DXDatabaseTypeMariaDB && e.dbType != base.DXDatabaseTypePostgreSQL {
			continue
		}
		e := e
		t.Run(e.dbType.String(), func(t *testing.T) {
			db := itOpen(t, e)
			m := itNewViewModel()

			dropAll := func() {
				for i := len(m.materializedViews) - 1; i >= 0; i-- {
					_, _ = db.Exec(strings.TrimSuffix(strings.TrimSpace(m.materializedViews[i].DropDDL(e.dbType)), ";"))
				}
				for i := len(m.views) - 1; i >= 0; i-- {
					_, _ = db.Exec(strings.TrimSuffix(strings.TrimSpace(m.views[i].DropDDL(e.dbType)), ";"))
				}
				for i := len(m.tables) - 1; i >= 0; i-- {
					_, _ = db.Exec("DROP TABLE IF EXISTS " + m.tables[i].referenceName(e.dbType))
				}
			}
			if e.dbType == base.DXDatabaseTypePostgreSQL {
				if _, err := db.Exec("CREATE SCHEMA IF NOT EXISTS sales"); err != nil {
					t.Fatalf("create schema sales: %v", err)
				}
			}
			dropAll()
			t.Cleanup(dropAll)

			// Create.
			for _, tbl := range m.tables {
				ddl, err := tbl.CreateDDL(e.dbType)
				if err != nil {
					t.Fatalf("%s: table %s DDL: %v", e.dbType, tbl.Name, err)
				}
				itExecDDL(t, db, e.dbType, "CREATE TABLE "+tbl.Name, ddl)
			}
			for _, v := range m.views {
				ddl, err := v.CreateDDL(e.dbType)
				if err != nil {
					t.Fatalf("%s: view %s DDL: %v", e.dbType, v.Name, err)
				}
				itExecDDL(t, db, e.dbType, "CREATE VIEW "+v.Name, ddl)
			}
			if err := m.customers.Insert(db, e.dbType, map[string]any{"id": 1, "name": "Ann"}); err != nil {
				t.Fatalf("%s: insert customer: %v", e.dbType, err)
			}
			if err := m.orders.Insert(db, e.dbType, map[string]any{"id": 10, "customer_id": 1, "total": 7}); err != nil {
				t.Fatalf("%s: insert order: %v", e.dbType, err)
			}
			for _, mv := range m.materializedViews {
				ddl, err := mv.CreateDDL(e.dbType)
				if err != nil {
					t.Fatalf("%s: materialized view %s DDL: %v", e.dbType, mv.Name, err)
				}
				itExecDDL(t, db, e.dbType, "CREATE MATERIALIZED VIEW "+mv.Name, ddl)
			}

			// On MariaDB each one is in the current database, under the
			// single name the runtime looks up.
			if e.dbType == base.DXDatabaseTypeMariaDB {
				for _, name := range m.physicalNames {
					var n int
					err := db.QueryRow("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?", name).Scan(&n)
					if err != nil || n != 1 {
						t.Errorf("%s: %q in the current database: count %d, err %v", e.dbType, name, n, err)
					}
				}
			}

			// Select, by the logical names a consumer's list view carries.
			rows := itRuntimeSelect(t, db, e.driver, e.dbType, m.logicalViewName, []string{"id", "customer_name", "total"})
			if len(rows) != 1 || itInt(t, rows[0]["id"]) != 10 || itString(rows[0]["customer_name"]) != "Ann" {
				t.Errorf("%s: %s rows: %v", e.dbType, m.logicalViewName, rows)
			}
			rows = itRuntimeSelect(t, db, e.driver, e.dbType, m.logicalMVFromViewName, []string{"id", "name"})
			if len(rows) != 1 || itString(rows[0]["name"]) != "Ann" {
				t.Errorf("%s: %s rows: %v", e.dbType, m.logicalMVFromViewName, rows)
			}
			n, err := databaseDb.Count(context.Background(), itRuntimeDB(db, e.driver), m.ordersOfCustomers.FullViewName(), "", nil, nil, nil, nil, "")
			if err != nil || n != 1 {
				t.Errorf("%s: count of %s: %d, %v", e.dbType, m.ordersOfCustomers.FullViewName(), n, err)
			}

			// Refresh: a new order shows in the materialized view after it.
			if err := m.orders.Insert(db, e.dbType, map[string]any{"id": 11, "customer_id": 1, "total": 9}); err != nil {
				t.Fatalf("%s: insert order: %v", e.dbType, err)
			}
			for _, mv := range m.materializedViews {
				ddl, err := mv.RefreshDDL(e.dbType, false)
				if err != nil {
					t.Fatalf("%s: refresh %s DDL: %v", e.dbType, mv.Name, err)
				}
				itExecDDL(t, db, e.dbType, "REFRESH "+mv.Name, ddl)
			}
			rows = itRuntimeSelect(t, db, e.driver, e.dbType, m.logicalMVName, []string{"id", "total"})
			if len(rows) != 2 || itInt(t, rows[1]["id"]) != 11 {
				t.Errorf("%s: %s after refresh: %v", e.dbType, m.logicalMVName, rows)
			}

			// Drop, with the model's own DDL, newest first.
			for i := len(m.materializedViews) - 1; i >= 0; i-- {
				itExecDDL(t, db, e.dbType, "DROP "+m.materializedViews[i].Name, m.materializedViews[i].DropDDL(e.dbType))
			}
			for i := len(m.views) - 1; i >= 0; i-- {
				itExecDDL(t, db, e.dbType, "DROP "+m.views[i].Name, m.views[i].DropDDL(e.dbType))
			}
			if e.dbType == base.DXDatabaseTypeMariaDB {
				for _, name := range m.physicalNames {
					var n int
					if err := db.QueryRow("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?", name).Scan(&n); err != nil || n != 0 {
						t.Errorf("%s: %q still there after DROP: count %d, err %v", e.dbType, name, n, err)
					}
				}
			}
		})
	}
}
