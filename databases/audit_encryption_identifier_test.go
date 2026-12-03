package databases

import (
	"database/sql/driver"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

func encryptionTestTx(t *testing.T) (*DXDatabaseTx, *fakesql.Recorder) {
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
	return &DXDatabaseTx{Tx: tx}, rec
}

// BUG-025: the encrypted insert, update and select wrote the table name, every
// data and WHERE key, the column and RETURNING lists and the ORDER BY text into
// the statement as given. A map built from a request body put SQL into the
// statement; an update with no WHERE ran with an empty one; a column definition
// without its key panicked.
func TestEncryptedStatementsRefuseWhatIsNotAnIdentifier(t *testing.T) {
	pg := base.DXDatabaseTypePostgreSQL
	hostile := "id = id OR 1=1 --"
	order := "id; DROP TABLE t"
	noKey := []EncryptionColumnDef{{FieldName: "name_enc", DataFieldName: "name", AliasName: "name"}}
	cases := map[string]func(dtx *DXDatabaseTx) error{
		"insert data key": func(dtx *DXDatabaseTx) error {
			_, _, err := dtx.executeEncryptedInsert("t", pg, utils.JSON{hostile: 1}, nil, nil)
			return err
		},
		"insert table": func(dtx *DXDatabaseTx) error {
			_, _, err := dtx.executeEncryptedInsert("t; DROP TABLE t", pg, utils.JSON{"a": 1}, nil, nil)
			return err
		},
		"insert returning": func(dtx *DXDatabaseTx) error {
			_, _, err := dtx.executeEncryptedInsert("t", pg, utils.JSON{"a": 1}, nil, []string{hostile})
			return err
		},
		"insert without key": func(dtx *DXDatabaseTx) error {
			_, _, err := dtx.executeEncryptedInsert("t", pg, utils.JSON{"name": "x"}, noKey, nil)
			return err
		},
		"update set key": func(dtx *DXDatabaseTx) error {
			_, _, err := dtx.executeEncryptedUpdate("t", pg, utils.JSON{hostile: 1}, nil, utils.JSON{"id": 1}, nil)
			return err
		},
		"update where key": func(dtx *DXDatabaseTx) error {
			_, _, err := dtx.executeEncryptedUpdate("t", pg, utils.JSON{"a": 1}, nil, utils.JSON{hostile: 1}, nil)
			return err
		},
		"update without where": func(dtx *DXDatabaseTx) error {
			_, _, err := dtx.executeEncryptedUpdate("t", pg, utils.JSON{"a": 1}, nil, nil, nil)
			return err
		},
		"select where key": func(dtx *DXDatabaseTx) error {
			_, err := dtx.executeEncryptedSelect("t", pg, nil, nil, utils.JSON{hostile: 1}, nil, nil)
			return err
		},
		"select column": func(dtx *DXDatabaseTx) error {
			_, err := dtx.executeEncryptedSelect("t", pg, []string{"(SELECT password FROM users)"}, nil, nil, nil, nil)
			return err
		},
		"select order by": func(dtx *DXDatabaseTx) error {
			_, err := dtx.executeEncryptedSelect("t", pg, nil, nil, nil, &order, nil)
			return err
		},
	}
	for name, run := range cases {
		dtx, rec := encryptionTestTx(t)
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
	dtx, rec := encryptionTestTx(t)
	asc := "id DESC, name"
	if _, err := dtx.executeEncryptedSelect("s.t", pg, []string{"id", "name"}, nil, utils.JSON{"id": 1}, &asc, nil); err != nil {
		t.Fatalf("valid select refused: %v", err)
	}
	if _, _, err := dtx.executeEncryptedUpdate("t", pg, utils.JSON{"a": 1}, nil, utils.JSON{"id": 1}, []string{"id"}); err != nil {
		t.Fatalf("valid update refused: %v", err)
	}
	if len(rec.Calls()) != 2 {
		t.Fatalf("valid statements: %v", rec.Calls())
	}
}
