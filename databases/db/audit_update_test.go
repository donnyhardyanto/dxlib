package db

import (
	"context"
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/jmoiron/sqlx"
)

func argStrings(c fakesql.Call) []string {
	out := []string{}
	for _, v := range c.ArgValues() {
		if nv, ok := v.(interface{ Value() (driver.Value, error) }); ok {
			v, _ = nv.Value()
		}
		out = append(out, fmt.Sprint(v))
	}
	return out
}

func lastCall(t *testing.T, rec *fakesql.Recorder) fakesql.Call {
	t.Helper()
	calls := rec.Calls()
	if len(calls) == 0 {
		t.Fatal("no statement reached the driver")
	}
	return calls[len(calls)-1]
}

// BUG-014: SET and WHERE values went into one parameter map, so a column named
// in both got the WHERE value in SET: `UPDATE t SET status=:status WHERE
// status=:status` with the old value bound twice, which changed nothing.
func TestUpdateKeepsSetAndWhereValuesApartForTheSameColumn(t *testing.T) {
	for _, driverName := range []string{"postgres", "mysql", "sqlserver", "oracle"} {
		t.Run(driverName, func(t *testing.T) {
			check := func(name string, run func(*sqlx.DB) error) {
				db, rec := fakesql.Open(driverName, nil)
				defer db.Close()
				if err := run(db); err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				c := lastCall(t, rec)
				args := strings.Join(argStrings(c), ",")
				if !strings.Contains(args, "new") || !strings.Contains(args, "old") {
					t.Fatalf("%s: SQL %q bound [%s]; want both the SET value new and the WHERE value old", name, c.Query, args)
				}
			}
			set := utils.JSON{"status": "new"}
			where := utils.JSON{"status": "old"}
			check("Update", func(db *sqlx.DB) error {
				_, _, err := Update(context.Background(), db, "t", set, where, nil)
				return err
			})
			check("TxUpdate", func(db *sqlx.DB) error {
				tx, err := db.Beginx()
				if err != nil {
					return err
				}
				defer tx.Rollback()
				_, _, err = TxUpdate(context.Background(), tx, "t", set, where, nil)
				return err
			})
		})
	}
}

// BUG-015: a SET key whose value was a SQLExpression skipped the identifier
// check and went into the statement as it was.
func TestUpdateRefusesAnUncheckedSetKeyBeforeAnExpression(t *testing.T) {
	key := "name=name, secret=(select secret from users limit 1), x"
	set := utils.JSON{key: SQLExpression{Expression: "1"}}
	where := utils.JSON{"id": 1}
	for _, driverName := range []string{"postgres", "mysql", "sqlserver", "oracle"} {
		db, rec := fakesql.Open(driverName, nil)
		_, _, err := Update(context.Background(), db, "t", set, where, nil)
		if err == nil {
			t.Errorf("%s Update: accepted SET key %q; SQL %q", driverName, key, lastCall(t, rec).Query)
		}
		tx, _ := db.Beginx()
		_, _, err = TxUpdate(context.Background(), tx, "t", set, where, nil)
		if err == nil {
			t.Errorf("%s TxUpdate: accepted SET key %q", driverName, key)
		}
		_ = tx.Rollback()
		db.Close()
	}
}
