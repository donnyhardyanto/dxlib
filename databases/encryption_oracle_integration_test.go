//go:build integration

package databases

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/secure_memory"
	"github.com/donnyhardyanto/dxlib/utils"
)

const (
	oracleITTable    = "sales.dx_people"
	oracleITKey      = "test key one"
	oracleITSalt     = "test salt one"
	oracleITKeyEntry = "dxlib-it-databases-db-key"
	oracleITSaltEnt  = "dxlib-it-databases-hash-salt"
	oracleITWrongEnt = "dxlib-it-databases-wrong-key"
	oracleITWrongKey = "wrong-key-value-7f3a"
)

// oracleITPeopleSetup re-creates the table the Oracle tests of this package
// write, owned by sales and granted to dxapp, and stores the key, the salt
// and a wrong key in secure memory.
func oracleITPeopleSetup(t *testing.T) (app *sql.DB, system *sql.DB) {
	t.Helper()
	for k, v := range map[string]string{oracleITKeyEntry: oracleITKey, oracleITSaltEnt: oracleITSalt, oracleITWrongEnt: oracleITWrongKey} {
		if err := secure_memory.Manager.Store(k, []byte(v)); err != nil {
			t.Fatal(err)
		}
		k := k
		t.Cleanup(func() { secure_memory.Manager.Delete(k) })
	}
	return oracleITSetup(t,
		"BEGIN EXECUTE IMMEDIATE 'DROP TABLE "+oracleITTable+"'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;",
		"CREATE TABLE "+oracleITTable+" (id NUMBER(19) PRIMARY KEY, name_encrypted BLOB, name_hash RAW(64))",
		"GRANT SELECT, INSERT, UPDATE, DELETE ON "+oracleITTable+" TO dxapp",
	)
}

// oracleITDefs is the column definition of the table, with the key from
// secure memory entry keyEntry.
func oracleITDefs(keyEntry string) []EncryptionColumnDef {
	return []EncryptionColumnDef{{
		FieldName: "name_encrypted", DataFieldName: "name", AliasName: "name",
		EncryptionKeyDef:  &EncryptionKeyDef{SecureMemoryKey: keyEntry, SessionKey: "app.encryption_key"},
		HashFieldName:     "name_hash",
		HashSaltMemoryKey: oracleITSaltEnt, HashSaltSessionKey: "app.hash_salt",
	}}
}

// BUG-151 on a live Oracle, as the application user dxapp: the encrypted
// statements of this package and db.DecryptExpression store and read real
// ciphertext in the format of databases/models (DXLIB_CRYPTO), with the key
// set in the transaction's session.
func TestDatabasesOracleEncryptedColumnsOnLive(t *testing.T) {
	const ora = base.DXDatabaseTypeOracle
	app, _ := oracleITPeopleSetup(t)
	defs := oracleITDefs(oracleITKeyEntry)
	const first, second, modelValue = "Ada Lovelace 1815", "Grace Hopper 1906 é", "Katherine Johnson 1918"

	dtx := oracleITTx(t, app)
	if _, _, err := dtx.InsertWithEncryption(oracleITTable, utils.JSON{"id": int64(1), "name": first}, defs, nil); err != nil {
		t.Fatalf("InsertWithEncryption: %v", err)
	}

	stored := func(id int64) []byte {
		t.Helper()
		var b []byte
		if err := dtx.Tx.QueryRow("SELECT name_encrypted FROM "+oracleITTable+" WHERE id = :1", id).Scan(&b); err != nil {
			t.Fatalf("read row %d: %v", id, err)
		}
		return b
	}
	// The stored bytes are not the value, and the model's package reads
	// them with the key: STATE 1 is the format's marker, length and HMAC tag
	// verified with that key, and DECRYPT is the model view's decrypt.
	row1 := stored(1)
	if bytes.Contains(row1, []byte("Lovelace")) {
		t.Errorf("the column holds the plain value: % x", row1)
	}
	var state sql.NullInt64
	var back sql.NullString
	err := dtx.Tx.QueryRow("SELECT DXLIB_CRYPTO.STATE(name_encrypted, :1), DXLIB_CRYPTO.DECRYPT(name_encrypted, :2) FROM "+oracleITTable+" WHERE id = 1", oracleITKey, oracleITKey).Scan(&state, &back)
	if err != nil {
		t.Errorf("the model's DXLIB_CRYPTO cannot read the row: %v", err)
	} else if state.Int64 != 1 || back.String != first {
		t.Errorf("DXLIB_CRYPTO.STATE = %v, DECRYPT = %q; want 1 and %q", state, back.String, first)
	}
	var hash []byte
	if err := dtx.Tx.QueryRow("SELECT name_hash FROM " + oracleITTable + " WHERE id = 1").Scan(&hash); err != nil {
		t.Fatal(err)
	}
	if want := sha256.Sum256([]byte(oracleITSalt + first)); !bytes.Equal(hash, want[:]) {
		t.Errorf("the hash is %x; want %x, the salted hash", hash, want)
	}

	// A row the model writes (DXLIB_CRYPTO.ENCRYPT with the key bound) is
	// read by this package's statements.
	if _, err := dtx.Tx.Exec("INSERT INTO "+oracleITTable+" (id, name_encrypted) VALUES (:1, DXLIB_CRYPTO.ENCRYPT(:2, :3))", int64(2), modelValue, oracleITKey); err != nil {
		t.Errorf("a row in the model's form: %v", err)
	}

	readBoth := func(id int64, want string) {
		t.Helper()
		rows, err := dtx.SelectWithEncryption(oracleITTable, []string{"id"}, defs, utils.JSON{"id": id}, nil, nil)
		if err != nil {
			t.Errorf("SelectWithEncryption(%d): %v", id, err)
		} else if len(rows) != 1 || rows[0]["name"] != want {
			t.Errorf("SelectWithEncryption(%d) = %v; want one row with name %q", id, rows, want)
		}
		q := fmt.Sprintf("SELECT %s FROM %s WHERE id = :1", db.DecryptExpression(ora, "name_encrypted", "app.encryption_key"), oracleITTable)
		var got sql.NullString
		if err := dtx.Tx.QueryRow(q, id).Scan(&got); err != nil {
			t.Errorf("db.DecryptExpression(%d): %s: %v", id, q, err)
		} else if got.String != want {
			t.Errorf("db.DecryptExpression(%d) = %q; want %q", id, got.String, want)
		}
	}
	readBoth(1, first)
	readBoth(2, modelValue)

	if _, _, err := dtx.UpdateWithEncryption(oracleITTable, utils.JSON{"name": second}, defs, utils.JSON{"id": int64(1)}, nil); err != nil {
		t.Fatalf("UpdateWithEncryption: %v", err)
	}
	if bytes.Equal(stored(1), row1) || bytes.Contains(stored(1), []byte("Hopper")) {
		t.Errorf("after the update the column holds % x", stored(1))
	}
	readBoth(1, second)

	// SelectOneWithEncryption limits the read to one row in Oracle's form,
	// FETCH NEXT 1 ROWS ONLY (BUG-155), and its row has lower-case keys
	// (BUG-154).
	one, err := dtx.SelectOneWithEncryption(oracleITTable, []string{"id"}, defs, utils.JSON{"id": int64(1)})
	if err != nil {
		t.Errorf("SelectOneWithEncryption: %v", err)
	} else if got, ok := one["name"].(string); !ok || got != second || fmt.Sprint(one["id"]) != "1" {
		t.Errorf("SelectOneWithEncryption = %v; want id 1 and name %q under lower-case keys", one, second)
	}

	// SelectWithEncryption with an order and a limit returns that many rows,
	// in that order, each with the decrypted value under its alias.
	limit, order := 1, "id DESC"
	rows, err := dtx.SelectWithEncryption(oracleITTable, []string{"id"}, defs, nil, &order, &limit)
	if err != nil {
		t.Errorf("SelectWithEncryption with a limit: %v", err)
	} else if len(rows) != 1 || fmt.Sprint(rows[0]["id"]) != "2" || rows[0]["name"] != modelValue {
		t.Errorf("SelectWithEncryption(id DESC, limit 1) = %v; want only row 2 with name %q", rows, modelValue)
	}

	// A wrong key fails with the package's own error; it reads in a
	// transaction of its own, so the rows are committed first.
	if err := dtx.Tx.Commit(); err != nil {
		t.Fatal(err)
	}
	wrong := oracleITTx(t, app)
	if _, err := wrong.SelectWithEncryption(oracleITTable, []string{"id"}, oracleITDefs(oracleITWrongEnt), utils.JSON{"id": int64(2)}, nil, nil); err == nil || !strings.Contains(err.Error(), "ORA-20144") {
		t.Errorf("a read with a wrong key: %v; want ORA-20144", err)
	} else if strings.Contains(err.Error(), oracleITWrongKey) {
		t.Errorf("the error holds the key: %v", err)
	}
}
