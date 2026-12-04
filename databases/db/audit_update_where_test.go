package db

import (
	"context"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/jmoiron/sqlx"
)

// BUG-141: Update and TxUpdate with a nil or empty WHERE map wrote an UPDATE
// with no WHERE clause and changed every row of the table; Delete refuses the
// same call. Both now refuse it, naming the table, and send nothing.
func TestUpdateRefusesAnEmptyWhere(t *testing.T) {
	ctx := context.Background()
	set := utils.JSON{"status": "new"}
	for _, driverName := range []string{"postgres", "mysql", "sqlserver", "oracle"} {
		for whereName, where := range map[string]utils.JSON{"nil": nil, "empty": {}} {
			for _, returning := range [][]string{nil, {"status"}} {
				run := map[string]func(*sqlx.DB) error{
					"Update": func(db *sqlx.DB) error {
						_, _, err := Update(ctx, db, "orders", set, where, returning)
						return err
					},
					"TxUpdate": func(db *sqlx.DB) error {
						tx, err := db.Beginx()
						if err != nil {
							return err
						}
						defer tx.Rollback()
						_, _, err = TxUpdate(ctx, tx, "orders", set, where, returning)
						return err
					},
				}
				for name, call := range run {
					db, rec := fakesql.Open(driverName, nil)
					err := call(db)
					db.Close()
					if err == nil {
						t.Errorf("%s %s where=%s returning=%v: accepted", driverName, name, whereName, returning)
						continue
					}
					msg := err.Error()
					if !strings.Contains(msg, "UPDATE without WHERE clause is not allowed") || !strings.Contains(msg, "table=orders") {
						t.Errorf("%s %s where=%s: %q; want the refusal naming table=orders", driverName, name, whereName, msg)
					}
					if calls := rec.Calls(); len(calls) != 0 {
						t.Errorf("%s %s where=%s: sent %q; want nothing sent", driverName, name, whereName, calls[0].Query)
					}
				}
			}
		}
	}
}

// BUG-141: the update half of Upsert and TxUpsert never runs without its
// WHERE: empty identity keys are refused before anything is sent.
func TestUpsertRefusesEmptyWhereKeys(t *testing.T) {
	ctx := context.Background()
	for _, driverName := range []string{"postgres", "mysql", "sqlserver", "oracle"} {
		for whereName, where := range map[string]utils.JSON{"nil": nil, "empty": {}} {
			db, rec := fakesql.Open(driverName, nil)
			_, _, _, err := Upsert(ctx, db, "orders", utils.JSON{"code": "a", "status": "new"}, utils.JSON{"status": "new"}, where, "id")
			if err == nil || !strings.Contains(err.Error(), "whereKeys cannot be empty") {
				t.Errorf("%s Upsert where=%s: %v; want it refused", driverName, whereName, err)
			}
			tx, _ := db.Beginx()
			_, _, _, err = TxUpsert(ctx, tx, "orders", utils.JSON{"code": "a", "status": "new"}, utils.JSON{"status": "new"}, where, "id")
			if err == nil || !strings.Contains(err.Error(), "whereKeys cannot be empty") {
				t.Errorf("%s TxUpsert where=%s: %v; want it refused", driverName, whereName, err)
			}
			_ = tx.Rollback()
			if calls := rec.Calls(); len(calls) != 0 {
				t.Errorf("%s Upsert where=%s: sent %q; want nothing sent", driverName, whereName, calls[0].Query)
			}
			db.Close()
		}
	}
}
