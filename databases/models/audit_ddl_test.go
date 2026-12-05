package models

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/types"
)

func ordersTable(t *testing.T) *ModelDBTable {
	t.Helper()
	db := NewModelDB("shop", nil)
	sales := NewModelDBSchema(db, "sales", 1)
	return NewModelDBTable(sales, "orders", 1, map[string]*ModelDBField{
		"id":    {Order: 1, Type: types.DataTypeInt64, IsPrimaryKey: true},
		"total": {Order: 2, Type: types.DataTypeInt64},
	}, ModelDBTDEConfig{})
}

// BUG-126: on MariaDB a table of schema "sales" is created as the single
// identifier `sales.orders` in the current database, but views, materialized
// views and triggers referred to it as sales.orders, which MariaDB reads as
// table orders of database sales.
func TestMariaDBReferencesTheTableAsCreated(t *testing.T) {
	orders := ordersTable(t)
	table, err := orders.CreateDDL(base.DXDatabaseTypeMariaDB)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(table, "`sales.orders`") {
		t.Fatalf("CREATE TABLE does not use `sales.orders`:\n%s", table)
	}
	view := NewModelDBView(orders.Schema, "orders_v", orders).AddColumn(orders.Fields["id"], "id")
	ddl, err := view.CreateDDL(base.DXDatabaseTypeMariaDB)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ddl, "FROM `sales.orders`") || !strings.Contains(ddl, "`sales.orders`.id") {
		t.Errorf("view does not refer to `sales.orders`:\n%s", ddl)
	}
	trigger := NewModelDBTrigger(orders, "orders_ai", 1, ModelDBTriggerTimingAfter,
		[]ModelDBTriggerEvent{ModelDBTriggerEventInsert}, ModelDBTriggerScopeRow, "log_order")
	ddl, err = trigger.CreateDDL(base.DXDatabaseTypeMariaDB)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ddl, "ON `sales.orders`") {
		t.Errorf("trigger does not refer to `sales.orders`:\n%s", ddl)
	}
}

// BUG-126 (joins): a joined table and its columns were written with the
// entity's schema.name, which on MariaDB is table "customers" of database
// "sales" and on every engine drops the table suffix or physical name.
func TestJoinedTableIsNamedAsCreated(t *testing.T) {
	db := NewModelDB("shop", nil)
	sales := NewModelDBSchema(db, "sales", 1)
	customers := NewModelDBTable(sales, "customers", 1, map[string]*ModelDBField{
		"id":   {Order: 1, Type: types.DataTypeInt64, IsPrimaryKey: true},
		"name": {Order: 2, Type: types.DataTypeString},
	}, ModelDBTDEConfig{})
	customers.UseTableSuffix = true
	orders := NewModelDBTable(sales, "orders", 2, map[string]*ModelDBField{
		"id":          {Order: 1, Type: types.DataTypeInt64, IsPrimaryKey: true},
		"customer_id": {Order: 2, Type: types.DataTypeInt64},
	}, ModelDBTDEConfig{})

	cases := []struct {
		dbType base.DXDatabaseType
		name   string
	}{
		{base.DXDatabaseTypeMariaDB, "`sales.customers_t`"},
		{base.DXDatabaseTypePostgreSQL, "sales.customers_t"},
	}
	for _, c := range cases {
		view := NewModelDBView(sales, "orders_v", orders).
			AddColumn(orders.Fields["id"], "id").
			AddColumnFromTable(&customers.ModelDBEntity, customers.Fields["name"], "customer_name").
			AddJoin(ModelDBJoinTypeInner, &customers.ModelDBEntity, orders.Fields["customer_id"], customers.Fields["id"])
		mv := NewModelDBMaterializedView(sales, "orders_mv", orders, false, nil).
			AddColumn(orders.Fields["id"], "id").
			AddColumnFromTable(&customers.ModelDBEntity, customers.Fields["name"], "customer_name").
			AddJoin(ModelDBJoinTypeInner, &customers.ModelDBEntity, orders.Fields["customer_id"], customers.Fields["id"])
		for kind, build := range map[string]func(base.DXDatabaseType) (string, error){"view": view.CreateDDL, "materialized view": mv.CreateDDL} {
			ddl, err := build(c.dbType)
			if err != nil {
				t.Fatalf("%s %s: %v", c.dbType, kind, err)
			}
			for _, want := range []string{
				"JOIN " + c.name + " ON ",
				"= " + c.name + ".id",
				c.name + ".name AS customer_name",
			} {
				if !strings.Contains(ddl, want) {
					t.Errorf("%s %s: want %q in:\n%s", c.dbType, kind, want, ddl)
				}
			}
		}
	}

	// A view as the join target is named as CREATE VIEW made it: on MariaDB
	// the single identifier `sales.orders_v` (BUG-136).
	ordersView := NewModelDBView(sales, "orders_v", orders).AddColumn(orders.Fields["id"], "id")
	view := NewModelDBView(sales, "customers_v", customers).
		AddColumn(customers.Fields["id"], "id").
		AddJoin(ModelDBJoinTypeLeft, &ordersView.ModelDBEntity, customers.Fields["id"], orders.Fields["id"])
	for dbType, want := range map[base.DXDatabaseType]string{
		base.DXDatabaseTypePostgreSQL: "JOIN sales.orders_v ON ",
		base.DXDatabaseTypeMariaDB:    "JOIN `sales.orders_v` ON ",
	} {
		ddl, err := view.CreateDDL(dbType)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(ddl, want) {
			t.Errorf("%s: want %q for the view join target in:\n%s", dbType, want, ddl)
		}
	}
}

// BUG-127: a generated column's name was written unquoted while every other
// column is quoted, so a generated column named with a reserved word failed.
func TestGeneratedColumnNameIsQuoted(t *testing.T) {
	db := NewModelDB("shop", nil)
	s := NewModelDBSchema(db, "public", 1)
	tbl := NewModelDBTable(s, "lines", 1, map[string]*ModelDBField{
		"qty":   {Order: 1, Type: types.DataTypeInt64},
		"order": {Order: 2, Type: types.DataTypeInt64, IsGenerated: true, GeneratedExpression: "qty * 2", IsStored: true},
	}, ModelDBTDEConfig{})
	for _, dbType := range []base.DXDatabaseType{base.DXDatabaseTypePostgreSQL, base.DXDatabaseTypeMariaDB, base.DXDatabaseTypeSQLServer, base.DXDatabaseTypeOracle} {
		ddl, err := tbl.CreateDDL(dbType)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(ddl, quoteIdent(dbType, "order")+" ") {
			t.Errorf("%s: generated column order is not quoted as %s:\n%s", dbType, quoteIdent(dbType, "order"), ddl)
		}
	}
}

// BUG-128: a PostgreSQL constraint trigger was written as CREATE TRIGGER ...
// DEFERRABLE, a syntax error: DEFERRABLE is only valid on CREATE CONSTRAINT
// TRIGGER.
func TestPostgresConstraintTrigger(t *testing.T) {
	trigger := NewModelDBTrigger(ordersTable(t), "orders_check", 1, ModelDBTriggerTimingAfter,
		[]ModelDBTriggerEvent{ModelDBTriggerEventInsert}, ModelDBTriggerScopeRow, "check_order")
	trigger.IsConstraint = true
	trigger.Deferrable = true
	trigger.InitiallyDeferred = true
	ddl, err := trigger.CreateDDL(base.DXDatabaseTypePostgreSQL)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(ddl, "CREATE CONSTRAINT TRIGGER ") {
		t.Errorf("constraint trigger DDL does not start with CREATE CONSTRAINT TRIGGER:\n%s", ddl)
	}
}

// BUG-129: a MariaDB trigger on INSERT and UPDATE was written for INSERT
// only; the other events were dropped without a word.
func TestMariaDBTriggerWithSeveralEvents(t *testing.T) {
	trigger := NewModelDBTrigger(ordersTable(t), "orders_audit", 1, ModelDBTriggerTimingAfter,
		[]ModelDBTriggerEvent{ModelDBTriggerEventInsert, ModelDBTriggerEventUpdate}, ModelDBTriggerScopeRow, "audit")
	if ddl, err := trigger.CreateDDL(base.DXDatabaseTypeMariaDB); err == nil {
		t.Errorf("MariaDB trigger with two events: no error, DDL covers one:\n%s", ddl)
	}
}

// queryRecorder is a database/sql driver that records each query and fails it.
type queryRecorder struct {
	mu      sync.Mutex
	queries []string
}

func (r *queryRecorder) Open(string) (driver.Conn, error) { return &recorderConn{r}, nil }

type recorderConn struct{ r *queryRecorder }

func (c *recorderConn) Prepare(q string) (driver.Stmt, error) {
	c.r.mu.Lock()
	c.r.queries = append(c.r.queries, q)
	c.r.mu.Unlock()
	return nil, errors.New("recorded")
}
func (c *recorderConn) Close() error              { return nil }
func (c *recorderConn) Begin() (driver.Tx, error) { return nil, errors.New("recorded") }
func (c *recorderConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	_, err := c.Prepare(q)
	return nil, err
}

var recorder = &queryRecorder{}

func init() { sql.Register("dxlib-models-recorder", recorder) }

// BUG-130: SelectOne wrote LIMIT 1 on Oracle, which has no LIMIT.
func TestSelectOneOnOracle(t *testing.T) {
	db, err := sql.Open("dxlib-models-recorder", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, _ = ordersTable(t).SelectOne(db, base.DXDatabaseTypeOracle, "id = :1", 1)
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	if len(recorder.queries) == 0 {
		t.Fatal("no query recorded")
	}
	q := recorder.queries[len(recorder.queries)-1]
	if strings.Contains(q, "LIMIT") || !strings.Contains(q, "FETCH FIRST 1 ROWS ONLY") {
		t.Errorf("Oracle SelectOne query: %s", q)
	}
}

// BUG-131: ModelDB.CreateDDL and ModelDBSchema.CreateDDL panicked on an
// engine they do not know, although both return an error; PostgreSQL
// extension names were unquoted (uuid-ossp fails), and a quote in a SQL
// Server schema name broke the generated string literals.
func TestDatabaseAndSchemaDDL(t *testing.T) {
	db := NewModelDB("shop", map[base.DXDatabaseType][]string{base.DXDatabaseTypePostgreSQL: {"uuid-ossp"}})
	ddl, err := db.CreateDDL(base.DXDatabaseTypePostgreSQL)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ddl, `CREATE EXTENSION IF NOT EXISTS "uuid-ossp";`) {
		t.Errorf("extension not quoted:\n%s", ddl)
	}

	s := NewModelDBSchema(NewModelDB("shop", nil), "o'neil", 1)
	ddl, err = s.CreateDDL(base.DXDatabaseTypeSQLServer)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ddl, "name = 'o''neil'") || !strings.Contains(ddl, "EXEC('CREATE SCHEMA [o''neil]')") {
		t.Errorf("SQL Server schema name not escaped in its string literals:\n%s", ddl)
	}

	for name, call := range map[string]func() error{
		"ModelDB": func() error {
			_, err := NewModelDB("x", map[base.DXDatabaseType][]string{base.UnknownDatabaseType: {"x"}}).CreateDDL(base.UnknownDatabaseType)
			return err
		},
		"ModelDBSchema": func() error { _, err := s.CreateDDL(base.UnknownDatabaseType); return err },
	} {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("%s.CreateDDL on an unknown engine panicked: %v", name, r)
				}
			}()
			if err := call(); err == nil {
				t.Errorf("%s.CreateDDL on an unknown engine: no error", name)
			}
		}()
	}
}

// BUG-135: the query helpers named a MariaDB schema table sales.orders
// (table orders of database sales), not the `sales.orders` CREATE TABLE made.
func TestMariaDBQueryHelpersUseTheTableAsCreated(t *testing.T) {
	db, err := sql.Open("dxlib-models-recorder", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	orders := ordersTable(t)
	maria := base.DXDatabaseTypeMariaDB
	calls := map[string]func(){
		"SelectOne":  func() { _, _ = orders.SelectOne(db, maria, "id = ?", 1) },
		"SelectMany": func() { _, _ = orders.SelectMany(db, maria, "id = ?", 1) },
		"Insert":     func() { _ = orders.Insert(db, maria, map[string]any{"id": 1, "total": 2}) },
		"Update":     func() { _ = orders.Update(db, maria, map[string]any{"total": 3}, "id = ?", 1) },
		"Delete":     func() { _ = orders.Delete(db, maria, "id = ?", 1) },
	}
	for name, call := range calls {
		recorder.mu.Lock()
		recorder.queries = nil
		recorder.mu.Unlock()
		call()
		recorder.mu.Lock()
		q := strings.Join(recorder.queries, "\n")
		recorder.mu.Unlock()
		if !strings.Contains(q, "`sales.orders`") {
			t.Errorf("%s on MariaDB does not name `sales.orders`: %q", name, q)
		}
	}
}

// BUG-137: MariaDB takes USING before ON or after the column list, never
// between the table and the columns; "ON t USING HASH (c)" is a syntax error.
func TestMariaDBIndexMethodPlacement(t *testing.T) {
	orders := ordersTable(t)
	idx := NewModelDBIndexForTable(orders, "orders_total_idx", 1,
		[]ModelDBIndexColumn{{Name: "total"}}, false).SetMethod(ModelDBIndexMethodHash)
	ddl, err := idx.CreateDDL(base.DXDatabaseTypeMariaDB)
	if err != nil {
		t.Fatal(err)
	}
	want := "CREATE INDEX `orders_total_idx` USING HASH ON `sales.orders` (`total`);\n"
	if ddl != want {
		t.Errorf("MariaDB index DDL:\n got %q\nwant %q", ddl, want)
	}
}

// BUG-138: INCLUDE columns were written bare while the indexed columns are
// quoted, so a mixed-case PostgreSQL column or a reserved word on SQL Server
// (the columns CREATE TABLE made quoted) did not resolve.
func TestIndexIncludeColumnsQuoted(t *testing.T) {
	orders := ordersTable(t)
	idx := NewModelDBIndexForTable(orders, "orders_id_idx", 1,
		[]ModelDBIndexColumn{{Name: "id"}}, false).SetInclude([]string{"Total", "order"})
	for dbType, want := range map[base.DXDatabaseType]string{
		base.DXDatabaseTypePostgreSQL: ` INCLUDE ("Total", "order")`,
		base.DXDatabaseTypeSQLServer:  ` INCLUDE ([Total], [order])`,
	} {
		ddl, err := idx.CreateDDL(dbType)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(ddl, want) {
			t.Errorf("%v index DDL does not hold %q:\n%s", dbType, want, ddl)
		}
	}
}

// BUG-139: Init resolves References by the model's table name, but the DDL
// wrote that name as the table, so a referenced table with a suffix or a
// physical name got a foreign key to a table that does not exist.
func TestReferencesNameThePhysicalTable(t *testing.T) {
	db := NewModelDB("shop", nil)
	sales := NewModelDBSchema(db, "sales", 1)
	customers := NewModelDBTable(sales, "customers", 1, map[string]*ModelDBField{
		"id": {Order: 1, Type: types.DataTypeInt64, IsPrimaryKey: true},
	}, ModelDBTDEConfig{})
	customers.UseTableSuffix = true
	orders := NewModelDBTable(sales, "orders", 2, map[string]*ModelDBField{
		"id":          {Order: 1, Type: types.DataTypeInt64, IsPrimaryKey: true},
		"customer_id": {Order: 2, Type: types.DataTypeInt64, References: "sales.customers.id"},
	}, ModelDBTDEConfig{})
	if err := db.Init(); err != nil {
		t.Fatalf("Init: %v", err)
	}
	for dbType, want := range map[base.DXDatabaseType]string{
		base.DXDatabaseTypePostgreSQL: `REFERENCES "sales"."customers_t" ("id")`,
		base.DXDatabaseTypeMariaDB:    "REFERENCES `sales.customers_t` (`id`)",
	} {
		ddl, err := orders.CreateDDL(dbType)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(ddl, want) {
			t.Errorf("%v: the foreign key does not name %q:\n%s", dbType, want, ddl)
		}
	}
}
