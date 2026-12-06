//go:build integration

package models

import (
	"bytes"
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-144 on a live Oracle, as the application user dxapp with only the
// grants the README names: the model stores real ciphertext in the dxlib
// format (checked by a Go decoder), the model view reads it with the key set
// on the held connection, a wrong key and a missing key fail with their own
// error, a plain row written by the old model makes the view fail until the
// one-time step encrypts it, the step encrypts it once and a second run
// changes nothing, and a step with the wrong key changes nothing.
func TestModelEncryptionOracleOnLive(t *testing.T) {
	itConfigure(t)
	var e itEngine
	for _, c := range itEngines {
		if c.dbType == base.DXDatabaseTypeOracle {
			e = c
		}
	}
	const ora = base.DXDatabaseTypeOracle
	ctx := context.Background()
	app := itOpen(t, e)
	itSetup(t, e, app)
	system := itOpenDSN(t, ora, e.driver, e.setupDSN)

	table := customersTable(ModelDBKeySourceRaw, itKey, ModelDBKeySourceRaw, itSalt)
	view := NewModelDBView(table.Schema, "customers_v", table).
		AddColumn(table.Fields["id"], "id").
		AddDecryptedColumn("name_encrypted", "name", "app.encryption_key")
	ddl, err := view.CreateOrReplaceDDL(ora)
	if err != nil {
		t.Fatalf("view DDL: %v", err)
	}
	for _, s := range itStatements(ddl) {
		if _, err := system.Exec(s); err != nil {
			t.Fatalf("create the view: %v\n%s", err, s)
		}
	}
	if _, err := system.Exec("GRANT SELECT ON sales.customers_v TO dxapp"); err != nil {
		t.Fatalf("grant the view: %v", err)
	}

	const plainValue, modelValue = "Ada Lovelace 1815", "Grace Hopper 1906 é"
	// The hash column is DBMS_CRYPTO.HASH(UTL_RAW.CAST_TO_RAW(salt || value))
	// in the statement, and a RAW in SQL is at most 2000 bytes
	// (MAX_STRING_SIZE=STANDARD): past that the insert fails with ORA-06502
	// in the hash, before the encryption runs. So the longest value a model
	// insert with a hash column takes on Oracle is 2000 bytes minus the salt.
	// DXLIB_CRYPTO itself takes a VARCHAR2 up to 4000 bytes, checked below.
	longValue := strings.Repeat("x", 2000-len(itSalt))
	// Row 1 as the old model wrote it: the plain bytes.
	if _, err := app.Exec("INSERT INTO sales.customers (id, name_encrypted) VALUES (:p1, UTL_RAW.CAST_TO_RAW(:p2))", int64(1), plainValue); err != nil {
		t.Fatalf("old-shape insert: %v", err)
	}
	if err := table.Insert(app, ora, utils.JSON{"id": int64(2), "name": modelValue}); err != nil {
		t.Fatalf("model Insert: %v", err)
	}
	if _, err := app.Exec("INSERT INTO sales.customers (id) VALUES (:p1)", int64(3)); err != nil {
		t.Fatalf("NULL row insert: %v", err)
	}
	if err := table.Insert(app, ora, utils.JSON{"id": int64(4), "name": longValue}); err != nil {
		t.Fatalf("model Insert of a %d-byte value (2000 with the salt): %v", len(longValue), err)
	}
	// One byte more is recorded, not assumed: ORA-06502 from the hash.
	if err := table.Insert(app, ora, utils.JSON{"id": int64(9), "name": longValue + "y"}); err != nil {
		t.Logf("model Insert of a %d-byte value (2001 with the salt): %v", len(longValue)+1, err)
	} else {
		t.Logf("model Insert of a %d-byte value (2001 with the salt): stored", len(longValue)+1)
		var name sql.NullString
		err := itOracleSelectView(ctx, app, map[string]string{"app.encryption_key": itKey}, 9, &name)
		t.Logf("view read of the 2001-byte (with the salt) value: %d bytes, err %v", len(name.String), err)
		if _, err := app.Exec("DELETE FROM sales.customers WHERE id = 9"); err != nil {
			t.Fatal(err)
		}
	}

	// The cause of the limit, without the model: the hash's own expression
	// takes 2000 bytes and refuses 2001 with ORA-06502.
	var digest []byte
	if err := app.QueryRow("SELECT DBMS_CRYPTO.HASH(UTL_RAW.CAST_TO_RAW(:p1), 4) FROM dual", strings.Repeat("h", 2000)).Scan(&digest); err != nil || len(digest) != 32 {
		t.Fatalf("hash of 2000 bytes: %d-byte digest, %v", len(digest), err)
	}
	if err := app.QueryRow("SELECT DBMS_CRYPTO.HASH(UTL_RAW.CAST_TO_RAW(:p1), 4) FROM dual", strings.Repeat("h", 2001)).Scan(&digest); err == nil || !strings.Contains(err.Error(), "ORA-06502") {
		t.Fatalf("hash of 2001 bytes: %v; want ORA-06502", err)
	}

	// The package alone, without the hash: a 4000-byte value with a
	// two-byte character at the end makes the round trip.
	package4000 := strings.Repeat("z", 3998) + "é"
	var back string
	if err := app.QueryRow("SELECT DXLIB_CRYPTO.DECRYPT(DXLIB_CRYPTO.ENCRYPT(:p1, :p2), :p3) FROM dual", package4000, itKey, itKey).Scan(&back); err != nil || back != package4000 {
		t.Fatalf("DXLIB_CRYPTO round trip of a 4000-byte value: %d bytes back, %v", len(back), err)
	}

	stored := func(id int64) []byte {
		t.Helper()
		var b []byte
		if err := app.QueryRow("SELECT name_encrypted FROM sales.customers WHERE id = :p1", id).Scan(&b); err != nil {
			t.Fatalf("read row %d: %v", id, err)
		}
		return b
	}
	row2 := stored(2)
	if got, err := oracleOpenForTest(row2, itKey); err != nil || got != modelValue {
		t.Fatalf("the model's row decrypts in Go to %q, %v; want %q: the stored bytes are not the dxlib format v1", got, err, modelValue)
	}
	if bytes.Contains(row2, []byte("Grace")) {
		t.Fatalf("the model's row holds the plain value: % x", row2)
	}
	if again := table.Insert(app, ora, utils.JSON{"id": int64(5), "name": modelValue}); again != nil {
		t.Fatal(again)
	}
	if bytes.Equal(stored(5)[5:21], row2[5:21]) {
		t.Errorf("two encryptions of the same value share the IV % x", row2[5:21])
	}
	if _, err := app.Exec("DELETE FROM sales.customers WHERE id = 5"); err != nil {
		t.Fatal(err)
	}
	hash := func(id int64) []byte {
		var h []byte
		_ = app.QueryRow("SELECT name_hash FROM sales.customers WHERE id = :p1", id).Scan(&h)
		return h
	}
	if want := itExpectedHash(ora, itSalt, modelValue); !bytes.Equal(hash(2), want) {
		t.Errorf("the model's hash is %x; want %x", hash(2), want)
	}

	// The plain row makes the view fail with its own error.
	err = itOracleSelectView(ctx, app, map[string]string{"app.encryption_key": itKey}, 0, nil)
	if err == nil || !strings.Contains(err.Error(), "ORA-20145") {
		t.Fatalf("the view over a plain row: %v; want ORA-20145", err)
	}
	t.Logf("the view over a plain row: %v", err)

	// A step with the wrong key changes nothing.
	wrong := customersTable(ModelDBKeySourceRaw, "a wrong key", ModelDBKeySourceRaw, itSalt)
	if n, err := wrong.EncryptOraclePlainRows(ctx, app); err == nil || !strings.Contains(err.Error(), "MODEL_ORACLE_ENCRYPTED_ROWS_DO_NOT_VERIFY") || !strings.Contains(err.Error(), "2 rows") {
		t.Fatalf("the step with a wrong key: %d, %v; want the refusal naming 2 rows", n, err)
	}
	if !bytes.Equal(stored(2), row2) || !bytes.Equal(stored(1), []byte(plainValue)) {
		t.Fatalf("the refused step changed a row")
	}

	// The step encrypts the plain row once and leaves the others.
	n, err := table.EncryptOraclePlainRows(ctx, app)
	if err != nil || n != 1 {
		t.Fatalf("the one-time step: %d, %v; want 1 row", n, err)
	}
	row1 := stored(1)
	if got, err := oracleOpenForTest(row1, itKey); err != nil || got != plainValue {
		t.Errorf("the step's row decrypts in Go to %q, %v; want %q", got, err, plainValue)
	}
	if !bytes.Equal(stored(2), row2) {
		t.Errorf("the step changed a row already encrypted")
	}
	row4 := stored(4)
	n, err = table.EncryptOraclePlainRows(ctx, app)
	if err != nil || n != 0 {
		t.Fatalf("the second run of the step: %d, %v; want 0 rows", n, err)
	}
	if !bytes.Equal(stored(1), row1) || !bytes.Equal(stored(2), row2) || !bytes.Equal(stored(4), row4) {
		t.Errorf("the second run of the step changed a row")
	}
	var nullRow []byte
	if err := app.QueryRow("SELECT name_encrypted FROM sales.customers WHERE id = 3").Scan(&nullRow); err != nil || nullRow != nil {
		t.Errorf("the NULL row holds % x, %v; want NULL", nullRow, err)
	}

	// The view reads every row with the right key.
	for id, want := range map[int64]sql.NullString{
		1: {String: plainValue, Valid: true},
		2: {String: modelValue, Valid: true},
		3: {},
		4: {String: longValue, Valid: true},
	} {
		var name sql.NullString
		if err := itOracleSelectView(ctx, app, map[string]string{"app.encryption_key": itKey}, id, &name); err != nil {
			t.Errorf("view row %d: %v", id, err)
		} else if name != want {
			t.Errorf("view row %d = %q (valid %v); want %q (valid %v)", id, trim(name.String), name.Valid, trim(want.String), want.Valid)
		}
	}

	// A wrong key and no key each fail with their own error.
	err = itOracleSelectView(ctx, app, map[string]string{"app.encryption_key": "a wrong key"}, 2, new(sql.NullString))
	if err == nil || !strings.Contains(err.Error(), "ORA-20144") {
		t.Errorf("the view with a wrong key: %v; want ORA-20144", err)
	}
	t.Logf("the view with a wrong key: %v", err)
	err = app.QueryRowContext(ctx, "SELECT name FROM sales.customers_v WHERE id = 2").Scan(new(sql.NullString))
	if err == nil || !strings.Contains(err.Error(), "ORA-20146") {
		t.Errorf("the view with no key on the connection: %v; want ORA-20146", err)
	}
	t.Logf("the view with no key on the connection: %v", err)

	// A key longer than 256 bytes is read whole from the context.
	longKey := strings.Repeat("k", 300)
	longKeyTable := customersTable(ModelDBKeySourceRaw, longKey, ModelDBKeySourceRaw, itSalt)
	if err := longKeyTable.Insert(app, ora, utils.JSON{"id": int64(6), "name": modelValue}); err != nil {
		t.Fatal(err)
	}
	var name sql.NullString
	if err := itOracleSelectView(ctx, app, map[string]string{"app.encryption_key": longKey}, 6, &name); err != nil || name.String != modelValue {
		t.Errorf("view row 6 with a 300-byte key: %q, %v; want %q", name.String, err, modelValue)
	}
}

// itOracleSelectView reads the view on a connection that holds settings. With
// id 0 it reads every row and returns the first error; otherwise it scans the
// row's name into name.
func itOracleSelectView(ctx context.Context, db *sql.DB, settings map[string]string, id int64, name *sql.NullString) error {
	return WithSessionConfig(ctx, db, base.DXDatabaseTypeOracle, settings, func(conn *sql.Conn) error {
		if id != 0 {
			return conn.QueryRowContext(ctx, "SELECT name FROM sales.customers_v WHERE id = :p1", id).Scan(name)
		}
		rows, err := conn.QueryContext(ctx, "SELECT id, name FROM sales.customers_v ORDER BY id")
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var i int64
			var s sql.NullString
			if err := rows.Scan(&i, &s); err != nil {
				return err
			}
		}
		return rows.Err()
	})
}

func trim(s string) string {
	if len(s) > 40 {
		return s[:40] + "..."
	}
	return s
}
