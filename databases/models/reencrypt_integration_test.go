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
	_ "github.com/sijms/go-ora/v2"
)

// itOldRow is how the model wrote an encrypted column and its salted hash
// before BUG-133 was fixed: the passphrase and the salt were the settings'
// names, written into the statement as literals.
type itOldRow struct {
	file    string
	insert  string // id, value, value
	keyName string
	salted  bool // false: the hash had no salt, and stays as it is
}

var itOldRows = map[base.DXDatabaseType]itOldRow{
	// Key source SecureMemory, the only one BUG-133 touched on PostgreSQL. A
	// salted hash could not be written there at all (BUG-143), so the row's
	// hash has no salt.
	base.DXDatabaseTypePostgreSQL: {"postgres.sql",
		"INSERT INTO sales.customers (id, name_encrypted, name_hash) VALUES ($1, pgp_sym_encrypt($2, '" + itKeyEntry + "'), digest($3::text, 'sha256'))",
		itKeyEntry, false},
	// Key source Env (Config read a session variable on MariaDB: BUG-132).
	base.DXDatabaseTypeMariaDB: {"mariadb.sql",
		"INSERT INTO `sales.customers` (id, name_encrypted, name_hash) VALUES (?, AES_ENCRYPT(?, '" + itKeyEnv + "'), SHA2(CONCAT('" + itSaltEnv + "', ?), 256))",
		itKeyEnv, true},
	// Key source Config; Env wrote the same shape with the variable's name.
	base.DXDatabaseTypeSQLServer: {"sqlserver.sql",
		"INSERT INTO sales.customers (id, name_encrypted, name_hash) VALUES (@p1, ENCRYPTBYPASSPHRASE('app.encryption_key', @p2), HASHBYTES('SHA2_256', CONCAT('app.hash_salt', @p3)))",
		"app.encryption_key", true},
}

// itReencryptStatements reads the README's re-encrypt file for the engine,
// fills in its placeholders, and splits it where the engine needs separate
// statements: MariaDB's driver runs one statement per call, SQL Server keeps
// the DECLAREs in one batch.
func itReencryptStatements(t *testing.T, dbType base.DXDatabaseType, file, keyName string) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "reencrypt", file))
	if err != nil {
		t.Fatal(err)
	}
	text := strings.NewReplacer("KEY_SETTING_NAME", keyName, "KEY_VALUE", itKey, "SALT_VALUE", itSalt).Replace(string(b))
	if dbType != base.DXDatabaseTypeMariaDB {
		return []string{strings.TrimSuffix(strings.TrimSpace(text), ";")}
	}
	var out []string
	for _, s := range strings.Split(text, ";\n") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// BUG-133: a row written with the setting's name as its passphrase is
// unreadable with the configured key; the README's one-time step re-encrypts
// it with the configured key and recomputes a salted hash with the configured
// salt, and leaves a NULL column alone.
func TestModelReencryptOnLiveEngines(t *testing.T) {
	for _, e := range itEngines {
		old, ok := itOldRows[e.dbType]
		if !ok {
			continue
		}
		t.Run(e.dbType.String(), func(t *testing.T) {
			db := itOpen(t, e)
			for _, s := range e.setup {
				if _, err := db.Exec(s); err != nil {
					t.Fatalf("%s: %s: %v", e.dbType, s, err)
				}
			}
			itWithSession(t, db, e.dbType, func(conn *sql.Conn) {
				ctx := context.Background()
				table := customersTable(ModelDBKeySourceDbSessionCurrentSetting, "app.encryption_key", ModelDBKeySourceDbSessionCurrentSetting, "app.hash_salt")

				const value = "Ada Lovelace 1815"
				if _, err := conn.ExecContext(ctx, old.insert, int64(1), value, value); err != nil {
					t.Fatalf("old-shape insert: %v", err)
				}
				if _, err := conn.ExecContext(ctx, "INSERT INTO "+table.referenceName(e.dbType)+" (id) VALUES ("+itPlaceholder(e.dbType, 1)+")", int64(2)); err != nil {
					t.Fatalf("NULL row insert: %v", err)
				}
				if name, _, err := itReadErr(conn, e.dbType, table, 1); err == nil && name.Valid && name.String == value {
					t.Fatalf("the old-shape row already decrypts with the configured key; the test proves nothing")
				}

				for _, s := range itReencryptStatements(t, e.dbType, old.file, old.keyName) {
					if _, err := conn.ExecContext(ctx, s); err != nil {
						t.Fatalf("%s: %v\n%s", old.file, err, s)
					}
				}

				name, hash := itRead(t, conn, e.dbType, table, 1)
				if !name.Valid || name.String != value {
					t.Errorf("after %s the row decrypts to %q (valid %v); want %q", old.file, name.String, name.Valid, value)
				}
				salt := ""
				if old.salted {
					salt = itSalt
				}
				if want := itExpectedHash(e.dbType, salt, value); string(hash) != string(want) {
					t.Errorf("after %s the hash is %x; want %x, the hash with the configured salt %q", old.file, hash, want, salt)
				}
				name, hash = itRead(t, conn, e.dbType, table, 2)
				if name.Valid || hash != nil {
					t.Errorf("after %s the NULL row holds %q / %x; want it left NULL", old.file, name.String, hash)
				}
			})
		})
	}
}

// BUG-133 on Oracle: the column itself was never encrypted (BUG-144), so only
// a hash salted from key source Env or SecureMemory was wrong (salted with the
// setting's name). The README's Oracle step recomputes it with the configured
// salt; the result equals what the fixed model writes, and a NULL column is
// left alone. DXLIB_MODELS_IT_ORACLE_DSN (go-ora) connects as a user that may
// create users and run DBMS_CRYPTO; run.sh grants it.
func TestModelReencryptOnLiveOracle(t *testing.T) {
	t.Skip("BUG-144: the model refuses an encrypted column on Oracle until it encrypts there")
	itConfigure(t)
	e := itEngine{dbType: base.DXDatabaseTypeOracle, envDSN: "DXLIB_MODELS_IT_ORACLE_DSN", driver: "oracle", setup: []string{
		"BEGIN EXECUTE IMMEDIATE 'CREATE USER sales NO AUTHENTICATION QUOTA UNLIMITED ON USERS'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -1920 THEN RAISE; END IF; END;",
		"BEGIN EXECUTE IMMEDIATE 'DROP TABLE sales.customers'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;",
		"CREATE TABLE sales.customers (id NUMBER(19) PRIMARY KEY, name_encrypted RAW(2000), name_hash RAW(64))",
	}}
	db := itOpen(t, e)
	for _, s := range e.setup {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("oracle: %s: %v", s, err)
		}
	}

	const value = "Ada Lovelace 1815"
	// The old model's statement for a salt from key source Env.
	oldInsert := "INSERT INTO sales.customers (id, name_encrypted, name_hash) VALUES (:p1, UTL_RAW.CAST_TO_RAW(:p2), DBMS_CRYPTO.HASH(UTL_RAW.CAST_TO_RAW(('" + itSaltEnv + "' || :p3)), 4))"
	if _, err := db.Exec(oldInsert, int64(1), value, value); err != nil {
		t.Fatalf("old-shape insert: %v", err)
	}
	if _, err := db.Exec("INSERT INTO sales.customers (id) VALUES (:p1)", int64(2)); err != nil {
		t.Fatalf("NULL row insert: %v", err)
	}
	table := customersTable(ModelDBKeySourceEnv, itKeyEnv, ModelDBKeySourceEnv, itSaltEnv)
	if err := table.Insert(db, base.DXDatabaseTypeOracle, utils.JSON{"id": int64(3), "name": value}); err != nil {
		t.Fatalf("model Insert: %v", err)
	}

	hashOf := func(id int64) []byte {
		t.Helper()
		var h []byte
		if err := db.QueryRow("SELECT name_hash FROM sales.customers WHERE id = :p1", id).Scan(&h); err != nil {
			t.Fatalf("oracle: read hash of %d: %v", id, err)
		}
		return h
	}
	want := itExpectedHash(base.DXDatabaseTypeOracle, itSalt, value)
	if got := hashOf(3); string(got) != string(want) {
		t.Fatalf("the fixed model's hash is %x; want %x, salted with the configured salt", got, want)
	}
	if got := hashOf(1); string(got) == string(want) {
		t.Fatalf("the old-shape row's hash already matches; the test proves nothing")
	}

	for _, s := range itReencryptStatements(t, base.DXDatabaseTypeOracle, "oracle.sql", itKeyEnv) {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("oracle.sql: %v\n%s", err, s)
		}
	}
	if got := hashOf(1); string(got) != string(want) {
		t.Errorf("after oracle.sql the hash is %x; want %x, the fixed model's", got, want)
	}
	if got := hashOf(2); got != nil {
		t.Errorf("after oracle.sql the NULL row's hash is %x; want NULL", got)
	}
}
