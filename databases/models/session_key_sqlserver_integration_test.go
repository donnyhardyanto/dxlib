//go:build integration

package models

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/utils"
)

// itSQLServerOpen opens the SQL Server of itEngines and runs its setup.
func itSQLServerOpen(t *testing.T) (itEngine, *sql.DB) {
	t.Helper()
	e := itSQLServerEngine(t)
	db := itOpen(t, e)
	for _, s := range e.setup {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %s: %v", e.dbType, s, err)
		}
	}
	return e, db
}

// BUG-149: key source DbSessionCurrentSetting on SQL Server reads
// SESSION_CONTEXT, a sql_variant. ENCRYPTBYPASSPHRASE refused it as the key
// (error 8116) and CONCAT refused it as the salt (error 257). The key and the
// salt are taken from the session one at a time here, the other bound, so
// each place is checked on its own.
func TestModelEncryptionSessionKeyOnLiveSQLServer(t *testing.T) {
	e, db := itSQLServerOpen(t)
	ctx := context.Background()
	cases := []struct {
		name               string
		keySource          ModelDBKeySource
		keyValue           string
		saltSource         ModelDBKeySource
		saltValue          string
		encryptFromSession bool
	}{
		{"key from the session", ModelDBKeySourceDbSessionCurrentSetting, "app.encryption_key", ModelDBKeySourceRaw, itSalt, true},
		{"salt from the session", ModelDBKeySourceRaw, itKey, ModelDBKeySourceDbSessionCurrentSetting, "app.hash_salt", false},
	}
	itWithSession(t, db, e.dbType, func(conn *sql.Conn) {
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				table := customersTable(c.keySource, c.keyValue, c.saltSource, c.saltValue)
				if _, err := conn.ExecContext(ctx, "DELETE FROM "+table.referenceName(e.dbType)); err != nil {
					t.Fatal(err)
				}
				const value = "Ada Lovelace 1815"
				if err := table.Insert(conn, e.dbType, utils.JSON{"id": int64(1), "name": value}); err != nil {
					t.Fatalf("Insert: %v", err)
				}
				name, hash := itRead(t, conn, e.dbType, table, 1)
				if !name.Valid || name.String != value {
					t.Errorf("the row decrypts to %q (valid %v); want %q", name.String, name.Valid, value)
				}
				if want := itExpectedHash(e.dbType, itSalt, value); string(hash) != string(want) {
					t.Errorf("the hash is %x; want %x, the salted hash with the session's salt", hash, want)
				}
			})
		}
	})
}

// BUG-149: a setting the session does not hold is refused before anything
// is written, with an error that names the key source and the setting.
// SESSION_CONTEXT reads NULL for it: ENCRYPTBYPASSPHRASE would store NULL,
// and CONCAT reads NULL as an empty string, so the hash would be stored without its salt.
// The session is set on a held connection, as WithSessionConfig does
// (BUG-146), with one of the two settings left out.
func TestModelEncryptionSessionKeyNotSetOnLiveSQLServer(t *testing.T) {
	e, db := itSQLServerOpen(t)
	ctx := context.Background()
	cases := []struct {
		missing  string
		settings map[string]string
	}{
		{"app.encryption_key", map[string]string{"app.hash_salt": itSalt}},
		{"app.hash_salt", map[string]string{"app.encryption_key": itKey}},
	}
	for _, c := range cases {
		t.Run(c.missing, func(t *testing.T) {
			err := WithSessionConfig(ctx, db, e.dbType, c.settings, func(conn *sql.Conn) error {
				table := customersTable(ModelDBKeySourceDbSessionCurrentSetting, "app.encryption_key", ModelDBKeySourceDbSessionCurrentSetting, "app.hash_salt")
				ref := table.referenceName(e.dbType)
				if _, err := conn.ExecContext(ctx, "DELETE FROM "+ref); err != nil {
					t.Fatal(err)
				}
				checkRefusal := func(op string, err error) {
					t.Helper()
					if err == nil {
						t.Fatalf("%s with %s not set in the session: no error; want a refusal", op, c.missing)
					}
					for _, want := range []string{"MODEL_ENCRYPTION_KEY_NOT_SET", "source=db-session", "setting=" + c.missing} {
						if !strings.Contains(err.Error(), want) {
							t.Errorf("%s: the error %q does not name %q", op, err, want)
						}
					}
				}

				checkRefusal("Insert", table.Insert(conn, e.dbType, utils.JSON{"id": int64(1), "name": "Ada Lovelace 1815"}))
				var n int
				if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+ref).Scan(&n); err != nil {
					t.Fatal(err)
				}
				if n != 0 {
					t.Errorf("after the refused Insert the table holds %d rows; want 0", n)
				}

				if _, err := conn.ExecContext(ctx, "INSERT INTO "+ref+" (id) VALUES (@p1)", int64(2)); err != nil {
					t.Fatal(err)
				}
				checkRefusal("Update", table.Update(conn, e.dbType, utils.JSON{"name": "Grace Hopper 1906"}, "id = "+itPlaceholder(e.dbType, 3), int64(2)))
				var enc, hash []byte
				if err := conn.QueryRowContext(ctx, "SELECT name_encrypted, name_hash FROM "+ref+" WHERE id = 2").Scan(&enc, &hash); err != nil {
					t.Fatal(err)
				}
				if enc != nil || hash != nil {
					t.Errorf("after the refused Update the row holds name_encrypted %x and name_hash %x; want both NULL", enc, hash)
				}
				return nil
			})
			if err != nil {
				t.Fatalf("WithSessionConfig: %v", err)
			}
		})
	}
}
