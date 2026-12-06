//go:build integration

package tables

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/databases/models"
	"github.com/donnyhardyanto/dxlib/secure_memory"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/jmoiron/sqlx"
	_ "github.com/sijms/go-ora/v2"
)

// The tables package on a live Oracle, as the application user dxapp, in the
// container and with the users databases/models/testdata/integration/run.sh
// makes: its encrypted insert, update and select store and read real
// ciphertext in the format of databases/models (DXLIB_CRYPTO), and a row it
// wrote before (the plain bytes) is encrypted once by
// databases.DXDatabaseTx.TxEncryptOraclePlainRows (BUG-153, BUG-151).

const (
	tablesITTable    = "sales.dx_tables_people"
	tablesITKey      = "test key one"
	tablesITSalt     = "test salt one"
	tablesITKeyEntry = "dxlib-it-tables-db-key"
	tablesITSaltEnt  = "dxlib-it-tables-hash-salt"
)

func tablesITOpen(t *testing.T, envDSN string) *sql.DB {
	t.Helper()
	dsn := os.Getenv(envDSN)
	if dsn == "" {
		t.Skipf("%s not set", envDSN)
	}
	conn, err := sql.Open("oracle", dsn)
	if err != nil {
		t.Fatalf("%s: sql.Open(oracle): %v", envDSN, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	deadline := time.Now().Add(5 * time.Minute)
	for {
		if err = conn.Ping(); err == nil {
			return conn
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: no answer within 5 minutes: %v", envDSN, err)
		}
		time.Sleep(2 * time.Second)
	}
}

func tablesITTx(t *testing.T, conn *sql.DB) *databases.DXDatabaseTx {
	t.Helper()
	tx, err := sqlx.NewDb(conn, "oracle").Beginx()
	if err != nil {
		t.Fatalf("oracle: begin: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	return &databases.DXDatabaseTx{Tx: tx, Database: &databases.DXDatabase{DatabaseType: base.DXDatabaseTypeOracle}, Ctx: context.Background()}
}

func TestTablesOracleEncryptedColumnsOnLive(t *testing.T) {
	const ora = base.DXDatabaseTypeOracle
	ctx := context.Background()
	app := tablesITOpen(t, "DXLIB_MODELS_IT_ORACLE_APP_DSN")
	system := tablesITOpen(t, "DXLIB_MODELS_IT_ORACLE_DSN")
	owner := tablesITOpen(t, "DXLIB_MODELS_IT_ORACLE_OWNER_DSN")
	if err := models.InstallOracleCrypto(ctx, owner, "app"); err != nil {
		t.Fatalf("oracle: %v", err)
	}
	for _, s := range []string{"GRANT EXECUTE ON DXLIB_CRYPTO TO dxapp", "GRANT EXECUTE ON DXLIB_CRYPTO TO system"} {
		if _, err := owner.Exec(s); err != nil {
			t.Fatalf("oracle (dxcrypt): %s: %v", s, err)
		}
	}
	for _, s := range []string{
		"CREATE OR REPLACE PUBLIC SYNONYM DXLIB_CRYPTO FOR dxcrypt.DXLIB_CRYPTO",
		"BEGIN EXECUTE IMMEDIATE 'DROP TABLE " + tablesITTable + "'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;",
		"CREATE TABLE " + tablesITTable + " (id NUMBER(19) PRIMARY KEY, name_encrypted BLOB, name_hash RAW(64))",
		"GRANT SELECT, INSERT, UPDATE, DELETE ON " + tablesITTable + " TO dxapp",
	} {
		if _, err := system.Exec(s); err != nil {
			t.Fatalf("oracle (system): %s: %v", s, err)
		}
	}
	for k, v := range map[string]string{tablesITKeyEntry: tablesITKey, tablesITSaltEnt: tablesITSalt} {
		if err := secure_memory.Manager.Store(k, []byte(v)); err != nil {
			t.Fatal(err)
		}
		k := k
		t.Cleanup(func() { secure_memory.Manager.Delete(k) })
	}
	keyDef := &databases.EncryptionKeyDef{SecureMemoryKey: tablesITKeyEntry, SessionKey: "app.encryption_key"}
	column := func(value any) []EncryptionColumn {
		return []EncryptionColumn{{
			FieldName: "name_encrypted", DataFieldName: "name", AliasName: "name", Value: value,
			EncryptionKeyDef: keyDef, HashFieldName: "name_hash",
			HashSaltMemoryKey: tablesITSaltEnt, HashSaltSessionKey: "app.hash_salt",
		}}
	}
	const plainValue, first, second = "Ada Lovelace 1815", "Grace Hopper 1906 é", "Katherine Johnson 1918"

	dtx := tablesITTx(t, app)
	if err := setSessionKeysForEncryption(dtx, column(first)); err != nil {
		t.Fatalf("set the session keys: %v", err)
	}
	if _, _, err := executeEncryptedInsert(dtx, tablesITTable, ora, utils.JSON{"id": int64(2)}, column(first), nil); err != nil {
		t.Fatalf("the encrypted insert: %v", err)
	}
	stored := func(id int64) []byte {
		t.Helper()
		var b []byte
		if err := dtx.Tx.QueryRow("SELECT name_encrypted FROM "+tablesITTable+" WHERE id = :1", id).Scan(&b); err != nil {
			t.Fatalf("read row %d: %v", id, err)
		}
		return b
	}
	if bytes.Contains(stored(2), []byte("Hopper")) {
		t.Errorf("the column holds the plain value: % x", stored(2))
	}
	var state sql.NullInt64
	var back sql.NullString
	if err := dtx.Tx.QueryRow("SELECT DXLIB_CRYPTO.STATE(name_encrypted, :1), DXLIB_CRYPTO.DECRYPT(name_encrypted, :2) FROM "+tablesITTable+" WHERE id = 2", tablesITKey, tablesITKey).Scan(&state, &back); err != nil {
		t.Errorf("the model's DXLIB_CRYPTO cannot read the row: %v", err)
	} else if state.Int64 != 1 || back.String != first {
		t.Errorf("DXLIB_CRYPTO.STATE = %v, DECRYPT = %q; want 1 and %q", state, back.String, first)
	}
	var hash []byte
	if err := dtx.Tx.QueryRow("SELECT name_hash FROM " + tablesITTable + " WHERE id = 2").Scan(&hash); err != nil {
		t.Fatal(err)
	}
	if want := sha256.Sum256([]byte(tablesITSalt + first)); !bytes.Equal(hash, want[:]) {
		t.Errorf("the hash is %x; want %x, the salted hash", hash, want)
	}

	read := func(id int64, want string) {
		t.Helper()
		_, rows, err := executeEncryptedSelect(ctx, dtx, tablesITTable, nil, ora, []string{"id"}, column(nil), utils.JSON{"id": id}, nil, nil, nil, nil)
		if err != nil {
			t.Errorf("the encrypted select of row %d: %v", id, err)
			return
		}
		var got any
		if len(rows) == 1 {
			for k, v := range rows[0] {
				if strings.EqualFold(k, "name") {
					got = v
				}
			}
		}
		if fmt.Sprint(got) != want {
			t.Errorf("the encrypted select of row %d = %v; want name %q", id, rows, want)
		}
	}
	read(2, first)
	if _, _, err := executeEncryptedUpdate(dtx, tablesITTable, ora, utils.JSON{}, column(second), utils.JSON{"id": int64(2)}, nil); err != nil {
		t.Fatalf("the encrypted update: %v", err)
	}
	read(2, second)

	// A row the tables package wrote before: the plain bytes. The one-time
	// step of databases encrypts it with the same column definition.
	if _, err := dtx.Tx.Exec("INSERT INTO "+tablesITTable+" (id, name_encrypted) VALUES (:1, UTL_RAW.CAST_TO_RAW(:2))", int64(1), plainValue); err != nil {
		t.Fatalf("old-shape insert: %v", err)
	}
	defs := []databases.EncryptionColumnDef{{FieldName: "name_encrypted", DataFieldName: "name", AliasName: "name", EncryptionKeyDef: keyDef}}
	if n, err := dtx.TxEncryptOraclePlainRows(tablesITTable, defs); err != nil || n != 1 {
		t.Fatalf("the one-time step: %d, %v; want 1 row", n, err)
	}
	if n, err := dtx.TxEncryptOraclePlainRows(tablesITTable, defs); err != nil || n != 0 {
		t.Fatalf("the second run of the step: %d, %v; want 0 rows", n, err)
	}
	read(1, plainValue)
}
