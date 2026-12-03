package db

import (
	"context"
	"database/sql"
	"testing"

	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

func boundExpression(c fakesql.Call) bool {
	for _, v := range c.ArgValues() {
		if nv, ok := v.(sql.NamedArg); ok {
			v = nv.Value
		}
		if _, ok := v.(SQLExpression); ok {
			return true
		}
	}
	return false
}

// BUG-016: on Oracle, Delete and Insert without RETURNING handed a
// SQLExpression value to the driver as a bind argument (it is already written
// into the SQL text), and go-ora refused the statement.
func TestOracleDeleteAndInsertBindNoSQLExpression(t *testing.T) {
	ctx := context.Background()
	where := utils.JSON{"id": 1, "expires_at": SQLExpression{Expression: "expires_at < SYSDATE"}}
	values := utils.JSON{"id": 1, "created_at": SQLExpression{Expression: "SYSDATE"}}

	db, rec := fakesql.Open("oracle", nil)
	defer db.Close()
	tx, err := db.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()

	runs := []struct {
		name string
		run  func() error
	}{
		{"Delete", func() error { _, _, err := Delete(ctx, db, "t", where, nil); return err }},
		{"TxDelete", func() error { _, _, err := TxDelete(ctx, tx, "t", where, nil); return err }},
		{"Insert", func() error { _, _, err := Insert(ctx, db, "t", values, nil); return err }},
		{"TxInsert", func() error { _, _, err := TxInsert(ctx, tx, "t", values, nil); return err }},
	}
	for _, r := range runs {
		if err := r.run(); err != nil {
			t.Fatalf("%s: %v", r.name, err)
		}
		if c := lastCall(t, rec); boundExpression(c) {
			t.Errorf("%s: SQL %q bound a SQLExpression among %v", r.name, c.Query, c.ArgValues())
		}
	}
}
