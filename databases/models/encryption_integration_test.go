//go:build integration

package models

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/configuration"
	"github.com/donnyhardyanto/dxlib/secure_memory"
	"github.com/donnyhardyanto/dxlib/utils"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "github.com/microsoft/go-mssqldb"
)

// The encryption round trip runs against live engines, one per DSN set:
// DXLIB_MODELS_IT_POSTGRES_DSN (pgx), DXLIB_MODELS_IT_MARIADB_DSN
// (go-sql-driver/mysql) and DXLIB_MODELS_IT_SQLSERVER_DSN (go-mssqldb).
// testdata/integration/run.sh starts the three in containers and sets them.
// An engine whose DSN is not set is skipped.

type itEngine struct {
	dbType  base.DXDatabaseType
	envDSN  string
	driver  string
	setup   []string
	sources []ModelDBKeySource
	// unsalted: the round trip uses a hash without salt. On PostgreSQL a
	// salted hash cannot be written at all (BUG-143, SQLSTATE 42P18).
	unsalted bool
}

var itEngines = []itEngine{
	{base.DXDatabaseTypePostgreSQL, "DXLIB_MODELS_IT_POSTGRES_DSN", "pgx", []string{
		"CREATE EXTENSION IF NOT EXISTS pgcrypto",
		"CREATE SCHEMA IF NOT EXISTS sales",
		"DROP TABLE IF EXISTS sales.customers",
		"CREATE TABLE sales.customers (id BIGINT PRIMARY KEY, name_encrypted BYTEA, name_hash BYTEA)",
		// Env on PostgreSQL reads current_setting(<name>), a setting of the
		// session, by design: BUG-133 leaves it as it is.
	}, []ModelDBKeySource{ModelDBKeySourceDbSessionCurrentSetting, ModelDBKeySourceConfig, ModelDBKeySourceSecureMemory}, true},
	{base.DXDatabaseTypeMariaDB, "DXLIB_MODELS_IT_MARIADB_DSN", "mysql", []string{
		"DROP TABLE IF EXISTS `sales.customers`",
		"CREATE TABLE `sales.customers` (id BIGINT PRIMARY KEY, name_encrypted LONGBLOB, name_hash LONGBLOB)",
	}, []ModelDBKeySource{ModelDBKeySourceDbSessionCurrentSetting, ModelDBKeySourceConfig, ModelDBKeySourceEnv, ModelDBKeySourceSecureMemory}, false},
	{base.DXDatabaseTypeSQLServer, "DXLIB_MODELS_IT_SQLSERVER_DSN", "sqlserver", []string{
		"IF SCHEMA_ID('sales') IS NULL EXEC('CREATE SCHEMA sales')",
		"DROP TABLE IF EXISTS sales.customers",
		"CREATE TABLE sales.customers (id BIGINT PRIMARY KEY, name_encrypted VARBINARY(MAX), name_hash VARBINARY(MAX))",
	}, []ModelDBKeySource{ModelDBKeySourceConfig, ModelDBKeySourceEnv, ModelDBKeySourceSecureMemory}, false},
}

const (
	itKey     = "test key one"
	itSalt    = "test salt one"
	itKeyEnv  = "DXLIB_IT_MODEL_DB_KEY"
	itSaltEnv = "DXLIB_IT_MODEL_HASH_SALT"

	itKeyEntry  = "dxlib-it-model-db-key"
	itSaltEntry = "dxlib-it-model-hash-salt"
)

// itOpen opens the engine with one connection, so a session variable set on
// it is seen by every later statement, and waits up to five minutes for the
// engine to accept it: SQL Server refuses logins (error 18456) while it
// upgrades msdb on first start, which took about 100 seconds on the runner.
func itOpen(t *testing.T, e itEngine) *sql.DB {
	t.Helper()
	dsn := os.Getenv(e.envDSN)
	if dsn == "" {
		t.Skipf("%s not set", e.envDSN)
	}
	db, err := sql.Open(e.driver, dsn)
	if err != nil {
		t.Fatalf("%s: sql.Open(%s): %v", e.dbType, e.driver, err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	deadline := time.Now().Add(5 * time.Minute)
	for {
		err = db.Ping()
		if err == nil {
			return db
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: no answer within 5 minutes: %v", e.dbType, err)
		}
		time.Sleep(2 * time.Second)
	}
}

// itSettingName is the EncryptionKeyValue / HashSaltKeyValue a field names
// for each source.
func itSettingNames(source ModelDBKeySource) (key, salt string) {
	switch source {
	case ModelDBKeySourceEnv:
		return itKeyEnv, itSaltEnv
	case ModelDBKeySourceConfig:
		return "app.encryption_key", "app.hash_salt"
	case ModelDBKeySourceSecureMemory:
		return itKeyEntry, itSaltEntry
	default:
		return "app.encryption_key", "app.hash_salt"
	}
}

// itExpectedHash is what the model's salted hash stores for value.
func itExpectedHash(dbType base.DXDatabaseType, salt, value string) []byte {
	switch dbType {
	case base.DXDatabaseTypeSQLServer:
		// HASHBYTES over CONCAT of two nvarchar values: UTF-16LE bytes.
		u := utf16.Encode([]rune(salt + value))
		b := make([]byte, 2*len(u))
		for i, r := range u {
			binary.LittleEndian.PutUint16(b[2*i:], r)
		}
		h := sha256.Sum256(b)
		return h[:]
	case base.DXDatabaseTypeMariaDB:
		// SHA2 returns the hex string.
		h := sha256.Sum256([]byte(salt + value))
		return []byte(hex.EncodeToString(h[:]))
	default:
		h := sha256.Sum256([]byte(salt + value))
		return h[:]
	}
}

func itPlaceholder(dbType base.DXDatabaseType, n int) string {
	return (&ModelDBTable{}).placeholder(dbType, n)
}

// itRead decrypts the row with the expression the model's views use and
// returns it with the stored hash.
func itRead(t *testing.T, db *sql.DB, dbType base.DXDatabaseType, table *ModelDBTable, id int64) (sql.NullString, []byte) {
	t.Helper()
	name, hash, err := itReadErr(db, dbType, table, id)
	if err != nil {
		t.Fatal(err)
	}
	return name, hash
}

// itReadErr is itRead returning the error: PostgreSQL's pgp_sym_decrypt
// refuses a wrong key ("Wrong key or corrupt data") where the others give
// NULL.
func itReadErr(db *sql.DB, dbType base.DXDatabaseType, table *ModelDBTable, id int64) (sql.NullString, []byte, error) {
	decrypt, err := (&ModelDBView{}).buildDecryptExpr("DECRYPT(name_encrypted, app.encryption_key)", dbType)
	if err != nil {
		return sql.NullString{}, nil, err
	}
	if dbType == base.DXDatabaseTypeMariaDB {
		decrypt = "CAST(" + decrypt + " AS CHAR)"
	}
	q := fmt.Sprintf("SELECT %s, name_hash FROM %s WHERE id = %s", decrypt, table.referenceName(dbType), itPlaceholder(dbType, 1))
	var name sql.NullString
	var hash []byte
	if dbType == base.DXDatabaseTypeSQLServer {
		// go-mssqldb resets the session (sp_reset_connection) each time the
		// pool hands a connection out again, which clears SESSION_CONTEXT
		// (BUG-146): set the key on one held connection and read on it.
		ctx := context.Background()
		conn, err := db.Conn(ctx)
		if err != nil {
			return name, nil, fmt.Errorf("%s: db.Conn: %w", dbType, err)
		}
		defer func() { _ = conn.Close() }()
		for k, v := range map[string]string{"app.encryption_key": itKey, "app.hash_salt": itSalt} {
			s, args, err := BuildSetSessionConfigSQL(dbType, k, v)
			if err != nil {
				return name, nil, fmt.Errorf("%s: %w", dbType, err)
			}
			if _, err := conn.ExecContext(ctx, s, args...); err != nil {
				return name, nil, fmt.Errorf("%s: %s: %w", dbType, s, err)
			}
		}
		if err := conn.QueryRowContext(ctx, q, id).Scan(&name, &hash); err != nil {
			return name, nil, fmt.Errorf("%s: %s: %w", dbType, q, err)
		}
		return name, hash, nil
	}
	if err := db.QueryRow(q, id).Scan(&name, &hash); err != nil {
		return name, nil, fmt.Errorf("%s: %s: %w", dbType, q, err)
	}
	return name, hash, nil
}

func itSetSession(t *testing.T, db *sql.DB, dbType base.DXDatabaseType) {
	t.Helper()
	for k, v := range map[string]string{"app.encryption_key": itKey, "app.hash_salt": itSalt} {
		if err := SetSessionConfig(db, dbType, k, v); err != nil {
			t.Fatalf("%s: SetSessionConfig(%s): %v", dbType, k, err)
		}
	}
}

// itConfigure makes the Env, Config and SecureMemory sources resolve to the
// key and salt.
func itConfigure(t *testing.T) {
	t.Helper()
	t.Setenv(itKeyEnv, itKey)
	t.Setenv(itSaltEnv, itSalt)
	for k, v := range map[string]string{itKeyEntry: itKey, itSaltEntry: itSalt} {
		if err := secure_memory.Manager.Store(k, []byte(v)); err != nil {
			t.Fatal(err)
		}
		k := k
		t.Cleanup(func() { secure_memory.Manager.Delete(k) })
	}
	old, had := configuration.Manager.Configurations["app"]
	configuration.Manager.Configurations["app"] = &configuration.DXConfiguration{NameId: "app", Data: &utils.JSON{"encryption_key": itKey, "hash_salt": itSalt}}
	t.Cleanup(func() {
		if had {
			configuration.Manager.Configurations["app"] = old
		} else {
			delete(configuration.Manager.Configurations, "app")
		}
	})
}

// BUG-132 and BUG-133: on every engine a row written through the model
// decrypts back to its value with the configured key, and its hash is the
// salted hash of the value with the configured salt.
func TestModelEncryptionRoundTripOnLiveEngines(t *testing.T) {
	itConfigure(t)
	for _, e := range itEngines {
		t.Run(e.dbType.String(), func(t *testing.T) {
			db := itOpen(t, e)
			for _, s := range e.setup {
				if _, err := db.Exec(s); err != nil {
					t.Fatalf("%s: %s: %v", e.dbType, s, err)
				}
			}
			itSetSession(t, db, e.dbType)
			for _, source := range e.sources {
				t.Run(fmt.Sprintf("source%d", source), func(t *testing.T) {
					keyName, saltName := itSettingNames(source)
					salt := itSalt
					if e.unsalted {
						saltName, salt = "", ""
					}
					table := customersTable(source, keyName, source, saltName)
					if _, err := db.Exec("DELETE FROM " + table.referenceName(e.dbType)); err != nil {
						t.Fatal(err)
					}
					const first, second = "Ada Lovelace 1815", "Grace Hopper 1906"
					if err := table.Insert(db, e.dbType, utils.JSON{"id": int64(1), "name": first}); err != nil {
						t.Fatalf("Insert: %v", err)
					}
					name, hash := itRead(t, db, e.dbType, table, 1)
					if !name.Valid || name.String != first {
						t.Errorf("after Insert the row decrypts to %q (valid %v); want %q", name.String, name.Valid, first)
					}
					if want := itExpectedHash(e.dbType, salt, first); string(hash) != string(want) {
						t.Errorf("after Insert the hash is %x; want %x, the salted hash with the configured salt", hash, want)
					}

					// Update numbers its WHERE placeholders after the SET
					// arguments, which for this table are two.
					where := "id = " + itPlaceholder(e.dbType, 3)
					if err := table.Update(db, e.dbType, utils.JSON{"name": second}, where, int64(1)); err != nil {
						t.Fatalf("Update: %v", err)
					}
					name, hash = itRead(t, db, e.dbType, table, 1)
					if !name.Valid || name.String != second {
						t.Errorf("after Update the row decrypts to %q (valid %v); want %q", name.String, name.Valid, second)
					}
					if want := itExpectedHash(e.dbType, salt, second); string(hash) != string(want) {
						t.Errorf("after Update the hash is %x; want %x", hash, want)
					}
				})
			}
		})
	}
}
