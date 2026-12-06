package databases

import (
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/databases/models"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-032: on Oracle, TxSetSessionKey wrote the session key into the
// application context APP_CTX (DBMS_SESSION.SET_CONTEXT('APP_CTX',
// 'encryption_key', ...)), while db.SessionKeyExpression, the encrypted
// statements here and the model DDL read SYS_CONTEXT('CLIENTCONTEXT',
// 'app.encryption_key'), which is NULL there: the hash salt was lost and
// (NULL || :n) hashed the bare value. Every reader must read the pair the
// writer wrote.
func TestOracleSessionKeyIsReadWhereItIsWritten(t *testing.T) {
	ora := base.DXDatabaseTypeOracle
	for _, key := range []string{"app.encryption_key", "app.hash_salt", "plainkey"} {
		h := func(string, []driver.NamedValue) fakesql.Result {
			return fakesql.Result{Columns: []string{"id"}, Rows: [][]driver.Value{{int64(1)}}, RowsAffected: 1}
		}
		sqldb, rec := fakesql.Open("oracle", h)
		tx, err := sqldb.Beginx()
		if err != nil {
			t.Fatal(err)
		}
		dtx := &DXDatabaseTx{Tx: tx}
		if err := txSetSessionConfig(dtx, ora, key, "secret"); err != nil {
			t.Fatalf("txSetSessionConfig(%q): %v", key, err)
		}
		calls := rec.Calls()
		if len(calls) != 1 || !strings.Contains(calls[0].Query, "DXLIB_CRYPTO.SET_CONTEXT_VALUE") {
			t.Fatalf("txSetSessionConfig(%q) sent %v; want one DXLIB_CRYPTO.SET_CONTEXT_VALUE (BUG-150)", key, calls)
		}
		args := calls[0].ArgValues()
		want := fmt.Sprintf("SYS_CONTEXT('%v', '%v', 4000)", args[0], args[1])

		readers := map[string]string{
			"db.SessionKeyExpression":       db.SessionKeyExpression(ora, key),
			"databases sessionKeyExpr":      sessionKeyExpr(ora, key),
			"databases hashExpr (salt)":     hashExpr(ora, 1, key),
			"db.OracleSessionKeyExpression": db.OracleSessionKeyExpression(key),
		}
		if expr, err := models.BuildGetSessionConfigExpr(ora, key); err != nil {
			t.Errorf("models.BuildGetSessionConfigExpr(%q): %v", key, err)
		} else {
			readers["models.BuildGetSessionConfigExpr"] = expr
		}

		// An encrypted insert with a salted hash column reads the salt by the same pair.
		before := len(rec.Calls())
		defs := []EncryptionColumnDef{{
			FieldName: "name_enc", DataFieldName: "name", AliasName: "name",
			EncryptionKeyDef: &EncryptionKeyDef{SessionKey: "app.encryption_key"},
			HashFieldName:    "name_hash", HashSaltSessionKey: key,
		}}
		if _, _, err := dtx.executeEncryptedInsert("t", ora, utils.JSON{"name": "n"}, defs, nil); err != nil {
			// Refused on Oracle until its expressions encrypt (BUG-151);
			// hashExpr above still checks the salt's read.
			if !strings.Contains(err.Error(), "ENCRYPTED_COLUMN_NOT_SUPPORTED") {
				t.Errorf("executeEncryptedInsert: %v", err)
			}
		} else if c := rec.Calls(); len(c) > before {
			readers["executeEncryptedInsert"] = c[len(c)-1].Query
		}

		for name, sql := range readers {
			if !strings.Contains(sql, want) {
				t.Errorf("key %q: %s = %q; want it to read %s, where TxSetSessionKey wrote it", key, name, sql, want)
			}
			if strings.Contains(sql, "CLIENTCONTEXT") {
				t.Errorf("key %q: %s = %q reads CLIENTCONTEXT", key, name, sql)
			}
		}
		_ = tx.Rollback()
		_ = sqldb.Close()
	}
}

// The SQL Server key read by encryptExpr, decryptExpr and hashExpr is cast
// from SESSION_CONTEXT's sql_variant to NVARCHAR(MAX) (BUG-148).
func TestSessionKeyExprSQLServerCastsToNVarchar(t *testing.T) {
	got := sessionKeyExpr(base.DXDatabaseTypeSQLServer, "app.encryption_key")
	want := "CAST(SESSION_CONTEXT(N'app.encryption_key') AS NVARCHAR(MAX))"
	if got != want {
		t.Errorf("sessionKeyExpr(SQLServer):\n got  %s\n want %s", got, want)
	}
}
