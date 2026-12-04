package databases

import (
	"encoding/json"
	"runtime"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/configuration"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/microsoft/go-mssqldb/msdsn"
)

// BUG-120: the pool settings and create_script_files of a database were read
// with type assertions to int and []string. A configuration file is decoded
// as JSON, which gives float64 and []any, so every value was dropped without
// a word and the defaults applied.
func TestDatabaseSettingsFromJSONConfiguration(t *testing.T) {
	var block utils.JSON
	if err := json.Unmarshal([]byte(`{
		"db-json": {"database_type": "postgres", "address": "127.0.0.1:5432", "user_name": "u",
			"user_password": "p", "database_name": "d",
			"pool_max_open_conns": 25, "pool_max_idle_conns": 4,
			"pool_conn_max_lifetime_minutes": 15, "pool_conn_max_idle_time_minutes": 7,
			"create_script_files": ["a.sql", "b.sql"]},
		"db-bad": {"database_type": "postgres", "address": "127.0.0.1:5432", "user_name": "u",
			"user_password": "p", "database_name": "d",
			"pool_max_open_conns": 2.5, "pool_max_idle_conns": -1, "create_script_files": "a.sql"}
	}`), &block); err != nil {
		t.Fatal(err)
	}
	configuration.Manager.NewIfNotExistConfiguration("storage", "storage.json", "json", false, false, block, nil)

	d := &DXDatabase{NameId: "db-json"}
	if err := d.ApplyFromConfiguration(); err != nil {
		t.Fatalf("ApplyFromConfiguration: %v", err)
	}
	if d.PoolMaxOpenConns != 25 || d.PoolMaxIdleConns != 4 || d.PoolConnMaxLifetimeMinutes != 15 || d.PoolConnMaxIdleTimeMinutes != 7 {
		t.Errorf("pool settings not taken from the JSON configuration: open=%d idle=%d lifetime=%d idletime=%d",
			d.PoolMaxOpenConns, d.PoolMaxIdleConns, d.PoolConnMaxLifetimeMinutes, d.PoolConnMaxIdleTimeMinutes)
	}
	if len(d.CreateScriptFiles) != 2 || d.CreateScriptFiles[0] != "a.sql" || d.CreateScriptFiles[1] != "b.sql" {
		t.Errorf("CreateScriptFiles = %v, want [a.sql b.sql]", d.CreateScriptFiles)
	}

	bad := &DXDatabase{NameId: "db-bad"}
	if err := bad.ApplyFromConfiguration(); err != nil {
		t.Fatalf("ApplyFromConfiguration with unusable optional settings: %v", err)
	}
	if bad.PoolMaxOpenConns != 5 || bad.PoolMaxIdleConns != 3 || bad.CreateScriptFiles != nil {
		t.Errorf("unusable settings did not keep the defaults: open=%d idle=%d scripts=%v",
			bad.PoolMaxOpenConns, bad.PoolMaxIdleConns, bad.CreateScriptFiles)
	}
}

// BUG-121: Connect kept the pool (pgxpool and *sql.DB, or the *sql.DB of the
// other engines) when the first ping failed. Each retry opened another pool
// and left the last one running, with its background goroutines.
func TestConnectFailureReleasesThePool(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  base.DXDatabaseType
		opts string
	}{
		{"postgres", base.DXDatabaseTypePostgreSQL, "connect_timeout=2"},
		{"mariadb", base.DXDatabaseTypeMariaDB, "timeout=2s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &DXDatabase{NameId: "unreachable-" + tc.name, DatabaseType: tc.typ, Address: "127.0.0.1:1",
				UserName: "u", UserPassword: "p", DatabaseName: "d", ConnectionOptions: tc.opts}
			var err error
			if d.ConnectionString, err = d.GetConnectionString(); err != nil {
				t.Fatal(err)
			}
			before := runtime.NumGoroutine()
			for i := 0; i < 5; i++ {
				if err := d.Connect(); err == nil {
					t.Fatalf("Connect to a closed port succeeded")
				}
				if d.Connection != nil || d.PgxPool != nil {
					t.Fatalf("after a failed Connect the pool is kept: Connection=%v PgxPool=%v", d.Connection != nil, d.PgxPool != nil)
				}
			}
			time.Sleep(100 * time.Millisecond)
			if after := runtime.NumGoroutine(); after > before+2 {
				t.Errorf("goroutines grew from %d to %d over 5 failed connects", before, after)
			}
		})
	}
}

// BUG-122: CheckIsErrorBecauseDbNotExist looked for the word "databases",
// but PostgreSQL says `database "x" does not exist` (SQLSTATE 3D000), so it
// was always false.
func TestCheckIsErrorBecauseDbNotExist(t *testing.T) {
	d := &DXDatabase{DatabaseType: base.DXDatabaseTypePostgreSQL, DatabaseName: "shop"}
	pgErr := &pgconn.PgError{Severity: "FATAL", Code: "3D000", Message: `database "shop" does not exist`}
	if !d.CheckIsErrorBecauseDbNotExist(pgErr) {
		t.Errorf("SQLSTATE 3D000 not recognised: %v", pgErr)
	}
	if !d.CheckIsErrorBecauseDbNotExist(errors.Wrap(pgErr, "connect")) {
		t.Errorf("wrapped SQLSTATE 3D000 not recognised")
	}
	if d.CheckIsErrorBecauseDbNotExist(&pgconn.PgError{Code: "28P01", Message: "password authentication failed"}) {
		t.Errorf("an authentication error read as a missing database")
	}
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("CheckIsErrorBecauseDbNotExist(nil) panicked: %v", r)
			}
		}()
		if d.CheckIsErrorBecauseDbNotExist(nil) {
			t.Errorf("nil read as a missing database")
		}
	}()
}

// BUG-123: GetConnectionString put the user name and password into the
// PostgreSQL key=value string and the SQL Server ADO string without quoting:
// a space, a quote or a semicolon in the password broke the string or
// replaced another setting.
func TestConnectionStringKeepsSpecialCharacters(t *testing.T) {
	for _, pw := range []string{`p w`, `it's`, `back\slash`, `x dbname=other`, `a;b"c`, `p@ss:w/rd?x`, ``} {
		pg := &DXDatabase{DatabaseType: base.DXDatabaseTypePostgreSQL, Address: "db:5432", UserName: "app user", UserPassword: pw, DatabaseName: "shop"}
		s, err := pg.GetConnectionString()
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := pgconn.ParseConfig(s)
		if err != nil {
			t.Errorf("postgres password %q: the string does not parse: %v", pw, err)
		} else if cfg.User != "app user" || cfg.Password != pw || cfg.Database != "shop" {
			t.Errorf("postgres password %q: parsed user=%q password=%q dbname=%q", pw, cfg.User, cfg.Password, cfg.Database)
		}

		ms := &DXDatabase{DatabaseType: base.DXDatabaseTypeSQLServer, Address: "db:1433", UserName: "app", UserPassword: pw, DatabaseName: "shop"}
		s, err = ms.GetConnectionString()
		if err != nil {
			t.Fatal(err)
		}
		mcfg, err := msdsn.Parse(s)
		if err != nil {
			t.Errorf("sqlserver password %q: the string does not parse: %v", pw, err)
		} else if mcfg.User != "app" || mcfg.Password != pw || mcfg.Database != "shop" {
			t.Errorf("sqlserver password %q: parsed user=%q password=%q database=%q", pw, mcfg.User, mcfg.Password, mcfg.Database)
		}

		my := &DXDatabase{DatabaseType: base.DXDatabaseTypeMariaDB, Address: "db:3306", UserName: "app", UserPassword: pw, DatabaseName: "shop"}
		s, err = my.GetConnectionString()
		if err != nil {
			t.Fatal(err)
		}
		ycfg, err := mysql.ParseDSN(s)
		if err != nil {
			t.Errorf("mariadb password %q: the DSN does not parse: %v", pw, err)
		} else if ycfg.User != "app" || ycfg.Passwd != pw || ycfg.DBName != "shop" {
			t.Errorf("mariadb password %q: parsed user=%q password=%q dbname=%q", pw, ycfg.User, ycfg.Passwd, ycfg.DBName)
		}
	}
}
