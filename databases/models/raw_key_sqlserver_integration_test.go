//go:build integration

package models

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/utils"
)

// itRawKey and itRawSalt have characters outside SQL Server's default code
// page (1252), which a VARCHAR literal turns into '?'.
const (
	itRawKey  = "key ā 钥"
	itRawSalt = "salt ā 盐"
)

// itSQLServerEngine is the SQL Server entry of itEngines.
func itSQLServerEngine(t *testing.T) itEngine {
	t.Helper()
	for _, e := range itEngines {
		if e.dbType == base.DXDatabaseTypeSQLServer {
			return e
		}
	}
	t.Fatal("itEngines has no SQL Server entry")
	return itEngine{}
}

// BUG-145 on SQL Server: the model wrote a Raw key and salt as VARCHAR
// literals and now binds them as NVARCHAR. For a key or salt in the code page
// nothing changes: the encryption key and the salted hash are the same. A
// character outside it was written as '?', so such a key encrypted with a
// different passphrase and such a salt gave a different hash. The one-time
// step in testdata/rehash/sqlserver-raw.sql re-encrypts such a row and
// recomputes its hash from the plain value.
func TestModelReencryptRawKeyOnLiveSQLServer(t *testing.T) {
	e := itSQLServerEngine(t)
	db := itOpen(t, e)
	for _, s := range e.setup {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %s: %v", e.dbType, s, err)
		}
	}
	ctx := context.Background()
	const value = "Ada Lovelace 1815"

	t.Run("salted_hash_old_and_new", func(t *testing.T) {
		for _, c := range []struct {
			salt string
			same bool
		}{{itSalt, true}, {itRawSalt, false}} {
			var old []byte
			q := "SELECT HASHBYTES('SHA2_256', CONCAT('" + c.salt + "', @p1))"
			if err := db.QueryRowContext(ctx, q, value).Scan(&old); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			table := customersTable(ModelDBKeySourceRaw, itKey, ModelDBKeySourceRaw, c.salt)
			bound := newModelArgs(base.DXDatabaseTypeSQLServer)
			expr, err := table.hashExpression(base.DXDatabaseTypeSQLServer, bound, "name_encrypted", ModelDBKeySourceRaw, c.salt, value)
			if err != nil {
				t.Fatal(err)
			}
			var now []byte
			if err := db.QueryRowContext(ctx, "SELECT "+expr, bound.send()...).Scan(&now); err != nil {
				t.Fatalf("SELECT %s: %v", expr, err)
			}
			if want := itExpectedHash(base.DXDatabaseTypeSQLServer, c.salt, value); string(now) != string(want) {
				t.Errorf("salt %q: the model's hash is %x; want %x, SHA-256 of the UTF-16LE salt and value", c.salt, now, want)
			}
			t.Logf("salt %q: old %x, new %x", c.salt, old, now)
			if (string(old) == string(now)) != c.same {
				t.Errorf("salt %q: old %x, new %x; want same=%v", c.salt, old, now, c.same)
			}
		}
	})

	t.Run("key_old_and_new", func(t *testing.T) {
		for _, c := range []struct {
			key      string
			readable bool
		}{{itKey, true}, {itRawKey, false}} {
			// Encrypted as the old model did, decrypted as the model's views do.
			q := "SELECT CONVERT(NVARCHAR(MAX), DECRYPTBYPASSPHRASE(CAST(@key AS NVARCHAR(MAX)), ENCRYPTBYPASSPHRASE('" + c.key + "', @value)))"
			var got sql.NullString
			if err := db.QueryRowContext(ctx, q, sql.Named("key", c.key), sql.Named("value", value)).Scan(&got); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			t.Logf("key %q: an old row reads back as %q (valid %v) with the bound key", c.key, got.String, got.Valid)
			if (got.Valid && got.String == value) != c.readable {
				t.Errorf("key %q: an old row reads %q (valid %v) with the bound key; want readable=%v", c.key, got.String, got.Valid, c.readable)
			}
		}
	})

	t.Run("reencrypt", func(t *testing.T) {
		settings := map[string]string{"app.encryption_key": itRawKey, "app.hash_salt": itRawSalt}
		err := WithSessionConfig(ctx, db, e.dbType, settings, func(conn *sql.Conn) error {
			table := customersTable(ModelDBKeySourceRaw, itRawKey, ModelDBKeySourceRaw, itRawSalt)
			if _, err := conn.ExecContext(ctx, "DELETE FROM "+table.referenceName(e.dbType)); err != nil {
				t.Fatal(err)
			}
			// Row 1: the statement the model wrote before the fix.
			oldInsert := "INSERT INTO sales.customers (id, name_encrypted, name_hash) VALUES (@p1, ENCRYPTBYPASSPHRASE('" + itRawKey + "', @p2), HASHBYTES('SHA2_256', CONCAT('" + itRawSalt + "', @p3)))"
			if _, err := conn.ExecContext(ctx, oldInsert, int64(1), value, value); err != nil {
				t.Fatalf("old-shape insert: %v", err)
			}
			// Row 2: NULL. Row 3: written by the fixed model.
			if _, err := conn.ExecContext(ctx, "INSERT INTO sales.customers (id) VALUES (@p1)", int64(2)); err != nil {
				t.Fatalf("NULL row insert: %v", err)
			}
			if err := table.Insert(conn, e.dbType, utils.JSON{"id": int64(3), "name": value}); err != nil {
				t.Fatalf("model Insert: %v", err)
			}
			want := itExpectedHash(e.dbType, itRawSalt, value)

			if name, hash, err := itReadErr(conn, e.dbType, table, 1); err == nil && (name.Valid || string(hash) == string(want)) {
				t.Fatalf("the old-shape row already reads %q (valid %v) with hash %x; the test proves nothing", name.String, name.Valid, hash)
			}
			name, hash := itRead(t, conn, e.dbType, table, 3)
			if !name.Valid || name.String != value || string(hash) != string(want) {
				t.Fatalf("the fixed model's row reads %q (valid %v), hash %x; want %q, %x", name.String, name.Valid, hash, value, want)
			}

			b, err := os.ReadFile(filepath.Join("testdata", "rehash", "sqlserver-raw.sql"))
			if err != nil {
				t.Fatal(err)
			}
			step := strings.NewReplacer("RAW_KEY_VALUE", itRawKey, "RAW_SALT_VALUE", itRawSalt).Replace(string(b))
			if _, err := conn.ExecContext(ctx, strings.TrimSuffix(strings.TrimSpace(step), ";")); err != nil {
				t.Fatalf("sqlserver-raw.sql: %v", err)
			}

			for _, id := range []int64{1, 3} {
				name, hash := itRead(t, conn, e.dbType, table, id)
				if !name.Valid || name.String != value || string(hash) != string(want) {
					t.Errorf("after sqlserver-raw.sql row %d reads %q (valid %v), hash %x; want %q, %x", id, name.String, name.Valid, hash, value, want)
				}
			}
			name, hash = itRead(t, conn, e.dbType, table, 2)
			if name.Valid || hash != nil {
				t.Errorf("after sqlserver-raw.sql the NULL row holds %q / %x; want it left NULL", name.String, hash)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("WithSessionConfig: %v", err)
		}
	})
}
