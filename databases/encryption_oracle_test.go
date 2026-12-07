package databases

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/databases/models"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
)

// BUG-151: on Oracle the encrypted statements and db.DecryptExpression call
// the package of databases/models with the key read from the session; they
// stored and read UTL_RAW casts of the plain value and never read the key.
func TestOracleEncryptionExpressionsUseTheModelsPackage(t *testing.T) {
	ora := base.DXDatabaseTypeOracle
	key := db.OracleSessionKeyExpression("app.encryption_key")
	for name, c := range map[string]struct{ got, want string }{
		"encryptExpr":          {encryptExpr(ora, 2, "app.encryption_key"), "DXLIB_CRYPTO.ENCRYPT(:2, " + key + ")"},
		"decryptExpr":          {decryptExpr(ora, "name_enc", "app.encryption_key"), "DXLIB_CRYPTO.DECRYPT(name_enc, " + key + ")"},
		"db.DecryptExpression": {db.DecryptExpression(ora, "name_enc", "app.encryption_key"), "DXLIB_CRYPTO.DECRYPT(name_enc, " + key + ")"},
	} {
		if c.got != c.want {
			t.Errorf("%s:\n got  %s\n want %s", name, c.got, c.want)
		}
		if strings.Contains(c.got, "UTL_RAW") {
			t.Errorf("%s = %s still casts the plain value", name, c.got)
		}
	}
	if models.OracleCryptoPackage != db.OracleCryptoPackage {
		t.Errorf("models.OracleCryptoPackage %q != db.OracleCryptoPackage %q", models.OracleCryptoPackage, db.OracleCryptoPackage)
	}
}

// The one-time step is for Oracle only and checks its names before it sends
// anything.
func TestTxEncryptOraclePlainRowsRefusals(t *testing.T) {
	sqldb, rec := fakesql.Open("oracle", func(string, []driver.NamedValue) fakesql.Result { return fakesql.Result{RowsAffected: 1} })
	defer func() { _ = sqldb.Close() }()
	tx, err := sqldb.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	defs := []EncryptionColumnDef{{FieldName: "name_enc", EncryptionKeyDef: &EncryptionKeyDef{SessionKey: "app.encryption_key"}}}

	pg := &DXDatabaseTx{Tx: tx, Database: &DXDatabase{DatabaseType: base.DXDatabaseTypePostgreSQL}}
	if _, err := pg.TxEncryptOraclePlainRows("t", defs); err == nil || !strings.Contains(err.Error(), "ENCRYPT_ORACLE_PLAIN_ROWS_NOT_ORACLE") {
		t.Errorf("on PostgreSQL: %v; want ENCRYPT_ORACLE_PLAIN_ROWS_NOT_ORACLE", err)
	}
	ora := &DXDatabaseTx{Tx: tx, Database: &DXDatabase{DatabaseType: base.DXDatabaseTypeOracle}}
	if _, err := ora.TxEncryptOraclePlainRows("t; DROP TABLE x", defs); err == nil {
		t.Error("a table name with SQL: no error")
	}
	if _, err := ora.TxEncryptOraclePlainRows("t", []EncryptionColumnDef{{FieldName: "name_enc"}}); err == nil || !strings.Contains(err.Error(), "ENCRYPTION_COLUMN_DEF_WITHOUT_KEY") {
		t.Errorf("a column without a key: %v", err)
	}
	if n, err := ora.TxEncryptOraclePlainRows("t", []EncryptionColumnDef{{FieldName: "name", ViewHasDecrypt: true}}); n != 0 || err != nil {
		t.Errorf("only a view's column: %d, %v; want 0, nil", n, err)
	}
	if _, err := models.EncryptOraclePlainColumns(context.Background(), tx, "t", []models.OracleSessionKeyColumn{{Column: "c", SessionKey: "app.key'||x"}}); err == nil {
		t.Error("models.EncryptOraclePlainColumns: a session key with SQL: no error")
	}
	if calls := rec.Calls(); len(calls) != 0 {
		t.Errorf("the refused steps sent %v", calls)
	}
}

// BUG-156: on Oracle an encrypted insert or update with RETURNING fields is
// refused before anything is sent, with the table and the engine named; on the
// other engines and without RETURNING fields it is not.
func TestOracleEncryptedReturningRefused(t *testing.T) {
	sqldb, rec := fakesql.Open("oracle", func(string, []driver.NamedValue) fakesql.Result { return fakesql.Result{RowsAffected: 1} })
	defer func() { _ = sqldb.Close() }()
	tx, err := sqldb.Beginx()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	defs := []EncryptionColumnDef{{FieldName: "name_enc", DataFieldName: "name", EncryptionKeyDef: &EncryptionKeyDef{SecureMemoryKey: "not-stored", SessionKey: "app.encryption_key"}}}
	ora := &DXDatabaseTx{Tx: tx, Database: &DXDatabase{DatabaseType: base.DXDatabaseTypeOracle}}

	_, _, err = ora.InsertWithEncryption("sales.people", map[string]any{"id": 1, "name": "x"}, defs, []string{"id"})
	for _, want := range []string{"ENCRYPTED_INSERT_RETURNING_NOT_SUPPORTED_ON_ORACLE", `"sales.people"`, "engine oracle", "RETURNING fields id"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("InsertWithEncryption with RETURNING on Oracle: %v; want it to name %s", err, want)
		}
	}
	_, _, err = ora.UpdateWithEncryption("sales.people", map[string]any{"name": "x"}, defs, map[string]any{"id": 1}, []string{"id", "name_hash"})
	for _, want := range []string{"ENCRYPTED_UPDATE_RETURNING_NOT_SUPPORTED_ON_ORACLE", `"sales.people"`, "engine oracle", "RETURNING fields id, name_hash"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("UpdateWithEncryption with RETURNING on Oracle: %v; want it to name %s", err, want)
		}
	}
	if calls := rec.Calls(); len(calls) != 0 {
		t.Errorf("the refused statements sent %v", calls)
	}

	for _, typ := range []base.DXDatabaseType{base.DXDatabaseTypePostgreSQL, base.DXDatabaseTypeSQLServer, base.DXDatabaseTypeMariaDB} {
		if err := refuseOracleReturning(typ, "INSERT", "t", []string{"id"}); err != nil {
			t.Errorf("%s: %v; want no refusal", typ, err)
		}
	}
	if err := refuseOracleReturning(base.DXDatabaseTypeOracle, "UPDATE", "t", nil); err != nil {
		t.Errorf("Oracle without RETURNING fields: %v; want no refusal", err)
	}
}
