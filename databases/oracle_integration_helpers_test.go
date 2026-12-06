//go:build integration

package databases

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/models"
	"github.com/jmoiron/sqlx"
	_ "github.com/sijms/go-ora/v2"
)

// The live Oracle tests of this package run against the Oracle Free
// container that databases/models/testdata/integration/run.sh starts, with
// the users it makes: SYSTEM (DXLIB_MODELS_IT_ORACLE_DSN) runs the setup,
// dxcrypt (DXLIB_MODELS_IT_ORACLE_OWNER_DSN) owns the package DXLIB_CRYPTO,
// and dxapp (DXLIB_MODELS_IT_ORACLE_APP_DSN), the application user, has
// only the grants the README names. They are skipped when a DSN is not set.

// oracleITOpen opens the DSN named by envDSN and waits up to five minutes
// for Oracle to accept a connection.
func oracleITOpen(t *testing.T, envDSN string) *sql.DB {
	t.Helper()
	dsn := os.Getenv(envDSN)
	if dsn == "" {
		t.Skipf("%s not set", envDSN)
	}
	db, err := sql.Open("oracle", dsn)
	if err != nil {
		t.Fatalf("%s: sql.Open(oracle): %v", envDSN, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	deadline := time.Now().Add(5 * time.Minute)
	for {
		if err = db.Ping(); err == nil {
			return db
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: no answer within 5 minutes: %v", envDSN, err)
		}
		time.Sleep(2 * time.Second)
	}
}

// oracleITSetup installs DXLIB_CRYPTO and its context APP_CTX as dxcrypt,
// grants it to dxapp, makes the public synonym as SYSTEM, runs the extra
// setup statements as SYSTEM, and returns dxapp's and SYSTEM's handles.
func oracleITSetup(t *testing.T, setup ...string) (app *sql.DB, system *sql.DB) {
	t.Helper()
	app = oracleITOpen(t, "DXLIB_MODELS_IT_ORACLE_APP_DSN")
	system = oracleITOpen(t, "DXLIB_MODELS_IT_ORACLE_DSN")
	owner := oracleITOpen(t, "DXLIB_MODELS_IT_ORACLE_OWNER_DSN")
	if err := models.InstallOracleCrypto(context.Background(), owner, "app"); err != nil {
		t.Fatalf("oracle: %v", err)
	}
	for _, s := range []string{
		"GRANT EXECUTE ON DXLIB_CRYPTO TO dxapp",
		"GRANT EXECUTE ON DXLIB_CRYPTO TO system",
	} {
		if _, err := owner.Exec(s); err != nil {
			t.Fatalf("oracle (dxcrypt): %s: %v", s, err)
		}
	}
	for _, s := range append([]string{"CREATE OR REPLACE PUBLIC SYNONYM DXLIB_CRYPTO FOR dxcrypt.DXLIB_CRYPTO"}, setup...) {
		if _, err := system.Exec(s); err != nil {
			t.Fatalf("oracle (system): %s: %v", s, err)
		}
	}
	return app, system
}

// oracleITTx begins a transaction on db as the package's DXDatabaseTx.
func oracleITTx(t *testing.T, db *sql.DB) *DXDatabaseTx {
	t.Helper()
	tx, err := sqlx.NewDb(db, "oracle").Beginx()
	if err != nil {
		t.Fatalf("oracle: begin: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	return &DXDatabaseTx{Tx: tx, Database: &DXDatabase{DatabaseType: base.DXDatabaseTypeOracle}, Ctx: context.Background()}
}
