package tables

import (
	"database/sql/driver"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

func encryptedNamesTestTx(t *testing.T) (*databases.DXDatabaseTx, *fakesql.Recorder) {
	t.Helper()
	h := func(string, []driver.NamedValue) fakesql.Result {
		return fakesql.Result{Columns: []string{"id"}, Rows: [][]driver.Value{{int64(1)}}, RowsAffected: 1}
	}
	db, rec := fakesql.Open("postgres", h)
	t.Cleanup(func() { _ = db.Close() })
	tx, err := db.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	return &databases.DXDatabaseTx{Tx: tx}, rec
}

// BUG-039: the tables package's encrypted insert and update wrote the table
// name, every data and WHERE key and the RETURNING list into the statement as
// given (RequestEdit passes the request's "new" object as data), sent an update
// with an empty WHERE as "... WHERE ", and panicked on a column without its key.
func TestTableEncryptedStatementsRefuseWhatIsNotAnIdentifier(t *testing.T) {
	pg := base.DXDatabaseTypePostgreSQL
	hostile := "id = id OR 1=1 --"
	noKey := []EncryptionColumn{{FieldName: "name_enc", DataFieldName: "name", Value: "x"}}
	cases := map[string]func(dtx *databases.DXDatabaseTx) error{
		"insert data key": func(dtx *databases.DXDatabaseTx) error {
			_, _, err := executeEncryptedInsert(dtx, "t", pg, utils.JSON{hostile: 1}, nil, nil)
			return err
		},
		"insert table": func(dtx *databases.DXDatabaseTx) error {
			_, _, err := executeEncryptedInsert(dtx, "t; DROP TABLE t", pg, utils.JSON{"a": 1}, nil, nil)
			return err
		},
		"insert returning": func(dtx *databases.DXDatabaseTx) error {
			_, _, err := executeEncryptedInsert(dtx, "t", pg, utils.JSON{"a": 1}, nil, []string{hostile})
			return err
		},
		"insert without key": func(dtx *databases.DXDatabaseTx) error {
			_, _, err := executeEncryptedInsert(dtx, "t", pg, utils.JSON{"a": 1}, noKey, nil)
			return err
		},
		"update set key": func(dtx *databases.DXDatabaseTx) error {
			_, _, err := executeEncryptedUpdate(dtx, "t", pg, utils.JSON{hostile: 1}, nil, utils.JSON{"id": 1}, nil)
			return err
		},
		"update where key": func(dtx *databases.DXDatabaseTx) error {
			_, _, err := executeEncryptedUpdate(dtx, "t", pg, utils.JSON{"a": 1}, nil, utils.JSON{hostile: 1}, nil)
			return err
		},
		"update without where": func(dtx *databases.DXDatabaseTx) error {
			_, _, err := executeEncryptedUpdate(dtx, "t", pg, utils.JSON{"a": 1}, nil, nil, nil)
			return err
		},
		"update without key": func(dtx *databases.DXDatabaseTx) error {
			_, _, err := executeEncryptedUpdate(dtx, "t", pg, nil, noKey, utils.JSON{"id": 1}, nil)
			return err
		},
	}
	for name, run := range cases {
		dtx, rec := encryptedNamesTestTx(t)
		var err error
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("%s: panicked: %v", name, r)
				}
			}()
			err = run(dtx)
		}()
		if err == nil {
			t.Errorf("%s: accepted; statements sent: %v", name, rec.Calls())
		}
		if n := len(rec.Calls()); n != 0 {
			t.Errorf("%s: %d statements sent, want none: %v", name, n, rec.Calls())
		}
	}

	// What is valid still runs.
	dtx, rec := encryptedNamesTestTx(t)
	if _, _, err := executeEncryptedInsert(dtx, "s.t", pg, utils.JSON{"a": 1}, nil, []string{"id"}); err != nil {
		t.Fatalf("valid insert refused: %v", err)
	}
	if _, _, err := executeEncryptedUpdate(dtx, "s.t", pg, utils.JSON{"a": 1}, nil, utils.JSON{"id": 1}, []string{"id"}); err != nil {
		t.Fatalf("valid update refused: %v", err)
	}
	if len(rec.Calls()) != 2 {
		t.Fatalf("valid statements: %v", rec.Calls())
	}
}
