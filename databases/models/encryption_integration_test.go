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
// (go-sql-driver/mysql), DXLIB_MODELS_IT_SQLSERVER_DSN (go-mssqldb) and
// DXLIB_MODELS_IT_ORACLE_APP_DSN (go-ora). testdata/integration/run.sh starts
// them in containers and sets them. An engine whose DSN is not set is
// skipped.

type itEngine struct {
	dbType  base.DXDatabaseType
	envDSN  string
	driver  string
	setup   []string
	sources []ModelDBKeySource
	// setupDSN, when set, names the DSN the setup statements run on; the
	// tests run on envDSN. On Oracle the tests run as an application user
	// with only the grants the README names, and the setup as SYSTEM.
	setupDSN string
}

// itOracleSetup is the Oracle setup, run as SYSTEM after the package
// DXLIB_CRYPTO is installed (itOracleInstallCrypto). run.sh creates the
// users: dxcrypt owns the package, dxapp is the application user, sales owns
// the table and the views.
var itOracleSetup = []string{
	"CREATE OR REPLACE PUBLIC SYNONYM DXLIB_CRYPTO FOR dxcrypt.DXLIB_CRYPTO",
	"BEGIN EXECUTE IMMEDIATE 'DROP TABLE sales.customers'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;",
	// The model's type for an encrypted field on Oracle is BLOB.
	"CREATE TABLE sales.customers (id NUMBER(19) PRIMARY KEY, name_encrypted BLOB, name_hash RAW(64))",
	"GRANT SELECT, INSERT, UPDATE, DELETE ON sales.customers TO dxapp",
}

var itEngines = []itEngine{
	{base.DXDatabaseTypePostgreSQL, "DXLIB_MODELS_IT_POSTGRES_DSN", "pgx", []string{
		"CREATE EXTENSION IF NOT EXISTS pgcrypto",
		"CREATE SCHEMA IF NOT EXISTS sales",
		"DROP TABLE IF EXISTS sales.customers",
		"CREATE TABLE sales.customers (id BIGINT PRIMARY KEY, name_encrypted BYTEA, name_hash BYTEA)",
		// Env on PostgreSQL reads current_setting(<name>), a setting of the
		// session, by design: BUG-133 leaves it as it is.
	}, []ModelDBKeySource{ModelDBKeySourceDbSessionCurrentSetting, ModelDBKeySourceConfig, ModelDBKeySourceSecureMemory, ModelDBKeySourceRaw}, ""},
	{base.DXDatabaseTypeMariaDB, "DXLIB_MODELS_IT_MARIADB_DSN", "mysql", []string{
		"DROP TABLE IF EXISTS `sales.customers`",
		"CREATE TABLE `sales.customers` (id BIGINT PRIMARY KEY, name_encrypted LONGBLOB, name_hash LONGBLOB)",
	}, []ModelDBKeySource{ModelDBKeySourceDbSessionCurrentSetting, ModelDBKeySourceConfig, ModelDBKeySourceEnv, ModelDBKeySourceSecureMemory, ModelDBKeySourceRaw}, ""},
	{base.DXDatabaseTypeSQLServer, "DXLIB_MODELS_IT_SQLSERVER_DSN", "sqlserver", []string{
		"IF SCHEMA_ID('sales') IS NULL EXEC('CREATE SCHEMA sales')",
		"DROP TABLE IF EXISTS sales.customers",
		"CREATE TABLE sales.customers (id BIGINT PRIMARY KEY, name_encrypted VARBINARY(MAX), name_hash VARBINARY(MAX))",
	}, []ModelDBKeySource{ModelDBKeySourceDbSessionCurrentSetting, ModelDBKeySourceConfig, ModelDBKeySourceEnv, ModelDBKeySourceSecureMemory, ModelDBKeySourceRaw}, ""},
	{base.DXDatabaseTypeOracle, "DXLIB_MODELS_IT_ORACLE_APP_DSN", "oracle", itOracleSetup,
		[]ModelDBKeySource{ModelDBKeySourceDbSessionCurrentSetting, ModelDBKeySourceConfig, ModelDBKeySourceEnv, ModelDBKeySourceSecureMemory, ModelDBKeySourceRaw},
		"DXLIB_MODELS_IT_ORACLE_DSN"},
}

const (
	itKey     = "test key one"
	itSalt    = "test salt one"
	itKeyEnv  = "DXLIB_IT_MODEL_DB_KEY"
	itSaltEnv = "DXLIB_IT_MODEL_HASH_SALT"

	itKeyEntry  = "dxlib-it-model-db-key"
	itSaltEntry = "dxlib-it-model-hash-salt"

	itPoolSize = 4
)

// itOpen opens the engine with a pool of up to itPoolSize connections, so a
// session setting that reached a statement only because the pool had one
// connection fails the test (BUG-146), and waits up to five minutes for the
// engine to accept it: SQL Server refuses logins (error 18456) while it
// upgrades msdb on first start, which took about 100 seconds on the runner.
func itOpen(t *testing.T, e itEngine) *sql.DB {
	t.Helper()
	return itOpenDSN(t, e.dbType, e.driver, e.envDSN)
}

func itOpenDSN(t *testing.T, dbType base.DXDatabaseType, driver, envDSN string) *sql.DB {
	t.Helper()
	e := itEngine{dbType: dbType, driver: driver, envDSN: envDSN}
	dsn := os.Getenv(e.envDSN)
	if dsn == "" {
		t.Skipf("%s not set", e.envDSN)
	}
	db, err := sql.Open(e.driver, dsn)
	if err != nil {
		t.Fatalf("%s: sql.Open(%s): %v", e.dbType, e.driver, err)
	}
	db.SetMaxOpenConns(itPoolSize)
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

// itSetup runs the engine's setup statements, on its setup DSN when it has
// one; on Oracle it installs the package DXLIB_CRYPTO first.
func itSetup(t *testing.T, e itEngine, db *sql.DB) {
	t.Helper()
	if e.setupDSN != "" {
		db = itOpenDSN(t, e.dbType, e.driver, e.setupDSN)
	}
	if e.dbType == base.DXDatabaseTypeOracle {
		itOracleInstallCrypto(t)
	}
	for _, s := range e.setup {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %s: %v", e.dbType, s, err)
		}
	}
}

// itOracleInstallCrypto installs DXLIB_CRYPTO as its owner, dxcrypt
// (DXLIB_MODELS_IT_ORACLE_OWNER_DSN), and grants it as the README says.
func itOracleInstallCrypto(t *testing.T) {
	t.Helper()
	owner := itOpenDSN(t, base.DXDatabaseTypeOracle, "oracle", "DXLIB_MODELS_IT_ORACLE_OWNER_DSN")
	if err := InstallOracleCrypto(context.Background(), owner, "app"); err != nil {
		t.Fatalf("oracle: %v", err)
	}
	for _, s := range []string{
		"GRANT EXECUTE ON DXLIB_CRYPTO TO dxapp",
		"GRANT EXECUTE ON DXLIB_CRYPTO TO sales WITH GRANT OPTION",
		"GRANT EXECUTE ON DXLIB_CRYPTO TO system",
	} {
		if _, err := owner.Exec(s); err != nil {
			t.Fatalf("oracle: %s: %v", s, err)
		}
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
	case ModelDBKeySourceRaw:
		// The setting is the value itself (BUG-145).
		return itKey, itSalt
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
func itRead(t *testing.T, db SQLExecutor, dbType base.DXDatabaseType, table *ModelDBTable, id int64) (sql.NullString, []byte) {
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
func itReadErr(db SQLExecutor, dbType base.DXDatabaseType, table *ModelDBTable, id int64) (sql.NullString, []byte, error) {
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
	if err := db.QueryRowContext(context.Background(), q, id).Scan(&name, &hash); err != nil {
		return name, nil, fmt.Errorf("%s: %s: %w", dbType, q, err)
	}
	return name, hash, nil
}

// itWithSession runs fn on one connection that holds the key and the salt as
// session settings, the way a consumer reads a model view (BUG-146).
func itWithSession(t *testing.T, db *sql.DB, dbType base.DXDatabaseType, fn func(conn *sql.Conn)) {
	t.Helper()
	settings := map[string]string{"app.encryption_key": itKey, "app.hash_salt": itSalt}
	if err := WithSessionConfig(context.Background(), db, dbType, settings, func(conn *sql.Conn) error {
		fn(conn)
		return nil
	}); err != nil {
		t.Fatalf("%s: WithSessionConfig: %v", dbType, err)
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

// BUG-132, BUG-133 and BUG-143: on every engine a row written through the model
// decrypts back to its value with the configured key, and its hash is the
// salted hash of the value with the configured salt.
func TestModelEncryptionRoundTripOnLiveEngines(t *testing.T) {
	itConfigure(t)
	for _, e := range itEngines {
		t.Run(e.dbType.String(), func(t *testing.T) {
			db := itOpen(t, e)
			itSetup(t, e, db)
			itWithSession(t, db, e.dbType, func(conn *sql.Conn) {
				// Every statement that reads the session runs on conn; db
				// would hand out another connection of the pool.
				for _, source := range e.sources {
					t.Run(fmt.Sprintf("source%d", source), func(t *testing.T) {
						itRoundTrip(t, conn, e.dbType, source)
					})
				}
			})
		})
	}
}

// itRoundTrip inserts, updates and reads back a row through the model on
// conn, the connection that holds the session settings.
func itRoundTrip(t *testing.T, conn *sql.Conn, dbType base.DXDatabaseType, source ModelDBKeySource) {
	t.Helper()
	ctx := context.Background()
	keyName, saltName := itSettingNames(source)
	salt := itSalt
	table := customersTable(source, keyName, source, saltName)
	if _, err := conn.ExecContext(ctx, "DELETE FROM "+table.referenceName(dbType)); err != nil {
		t.Fatal(err)
	}
	const first, second = "Ada Lovelace 1815", "Grace Hopper 1906"
	if err := table.Insert(conn, dbType, utils.JSON{"id": int64(1), "name": first}); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	name, hash := itRead(t, conn, dbType, table, 1)
	if !name.Valid || name.String != first {
		t.Errorf("after Insert the row decrypts to %q (valid %v); want %q", name.String, name.Valid, first)
	}
	if want := itExpectedHash(dbType, salt, first); string(hash) != string(want) {
		t.Errorf("after Insert the hash is %x; want %x, the salted hash with the configured salt", hash, want)
	}

	// Update numbers its WHERE placeholders after the SET
	// arguments, which for this table are two.
	where := "id = " + itPlaceholder(dbType, 3)
	if err := table.Update(conn, dbType, utils.JSON{"name": second}, where, int64(1)); err != nil {
		t.Fatalf("Update: %v", err)
	}
	name, hash = itRead(t, conn, dbType, table, 1)
	if !name.Valid || name.String != second {
		t.Errorf("after Update the row decrypts to %q (valid %v); want %q", name.String, name.Valid, second)
	}
	if want := itExpectedHash(dbType, salt, second); string(hash) != string(want) {
		t.Errorf("after Update the hash is %x; want %x", hash, want)
	}
}

// BUG-146: WithSessionConfig's settings are read on its connection, and are
// set to NULL again before the connection goes back to the pool. The pool
// has one connection here, so the read after it returns is on the same one.
func TestModelEncryptionSessionConfigOnLiveEngines(t *testing.T) {
	ctx := context.Background()
	for _, e := range itEngines {
		t.Run(e.dbType.String(), func(t *testing.T) {
			db := itOpen(t, e)
			itSetup(t, e, db) // on Oracle the setter is the package DXLIB_CRYPTO
			db.SetMaxOpenConns(1)
			err := WithSessionConfig(ctx, db, e.dbType, map[string]string{"app.encryption_key": itKey}, func(conn *sql.Conn) error {
				got, err := GetSessionConfig(ctx, conn, e.dbType, "app.encryption_key")
				if err != nil {
					return err
				}
				if got != itKey {
					t.Errorf("inside WithSessionConfig the setting reads %q; want %q", got, itKey)
				}
				return nil
			})
			if err != nil {
				t.Fatalf("WithSessionConfig: %v", err)
			}
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatalf("db.Conn: %v", err)
			}
			defer func() { _ = conn.Close() }()
			got, err := GetSessionConfig(ctx, conn, e.dbType, "app.encryption_key")
			if err != nil {
				t.Fatalf("GetSessionConfig after WithSessionConfig: %v", err)
			}
			if got != "" {
				t.Errorf("after WithSessionConfig the pooled connection still holds the setting %q; want it cleared", got)
			}
		})
	}
}
