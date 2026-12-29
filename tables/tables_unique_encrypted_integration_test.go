//go:build integration

package tables

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/jmoiron/sqlx"
)

// The tests of an encrypted column on a live PostgreSQL and MariaDB, in the
// containers of databases/models/testdata/integration/run.sh. An engine whose
// DSN is not set is skipped.
var widgetEngines = []struct {
	name, envDSN, driver, options string
	dbType                        base.DXDatabaseType
	setup                         []string
}{
	// The execution mode of a DXDatabase, in which the server types each value.
	{"postgres", "DXLIB_MODELS_IT_POSTGRES_DSN", "pgx", "&default_query_exec_mode=describe_exec", base.DXDatabaseTypePostgreSQL, []string{
		"CREATE EXTENSION IF NOT EXISTS pgcrypto",
		"DROP TABLE IF EXISTS widget",
		"CREATE TABLE widget (id BIGSERIAL PRIMARY KEY, uid TEXT DEFAULT gen_random_uuid()::text, org_id BIGINT, secret_encrypted BYTEA, secret_hash BYTEA)",
	}},
	{"mariadb", "DXLIB_MODELS_IT_MARIADB_DSN", "mysql", "", base.DXDatabaseTypeMariaDB, []string{
		"DROP TABLE IF EXISTS widget",
		"CREATE TABLE widget (id BIGINT AUTO_INCREMENT PRIMARY KEY, uid VARCHAR(36) DEFAULT UUID(), org_id BIGINT, secret_encrypted LONGBLOB, secret_hash LONGBLOB)",
	}},
}

func onWidgetEngines(t *testing.T, run func(t *testing.T, d *databases.DXDatabase, newTable func())) {
	for _, e := range widgetEngines {
		t.Run(e.name, func(t *testing.T) {
			dsn := os.Getenv(e.envDSN)
			if dsn == "" {
				t.Skipf("%s not set", e.envDSN)
			}
			conn, err := sql.Open(e.driver, dsn+e.options)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			for deadline := time.Now().Add(5 * time.Minute); conn.Ping() != nil; time.Sleep(time.Second) {
				if time.Now().After(deadline) {
					t.Fatal("no answer within 5 minutes")
				}
			}
			run(t, &databases.DXDatabase{NameId: "it", Connected: true, Connection: sqlx.NewDb(conn, e.dbType.Driver()), DatabaseType: e.dbType}, func() {
				for _, q := range e.setup {
					if _, err := conn.Exec(q); err != nil {
						t.Fatalf("%s: %v", q, err)
					}
				}
			})
		})
	}
}

// BUG-229: on PostgreSQL every write with a salted hash failed: could not determine data type of
// parameter (SQLSTATE 42P18).
func TestTablesLiveWritesASaltedHash(t *testing.T) {
	onWidgetEngines(t, writesASaltedHash)
}

func writesASaltedHash(t *testing.T, d *databases.DXDatabase, newTable func()) {
	newTable()
	r := uniqueHashRaw(t, d, "secret")
	defs := r.EncryptionColumnDefs
	answered := func(answer *httptest.ResponseRecorder, err error) error {
		if err == nil && answer.Code != 200 {
			return errors.Errorf("status %d: %s", answer.Code, answer.Body.String())
		}
		return err
	}
	inTx := func(run func(*databases.DXDatabaseTx) error) error {
		aepr, _ := newCreateRequest()
		return d.Tx(aepr.Context, &aepr.Log, sql.LevelReadCommitted, run)
	}
	for _, step := range []struct {
		name, value string
		run         func() error
	}{
		{"tables, create", "A", func() error {
			a, answer := newCreateRequest()
			_, err := r.DoCreate(a, utils.JSON{"secret": "A"})
			return answered(answer, err)
		}},
		{"tables, edit", "B", func() error {
			a, answer := newCreateRequest()
			return answered(answer, r.DoUpdate(a, 1, utils.JSON{"secret": "B"}))
		}},
		{"databases, insert", "C", func() error {
			return inTx(func(dtx *databases.DXDatabaseTx) error {
				_, _, err := dtx.InsertWithEncryption("widget", utils.JSON{"id": int64(100), "secret": "C"}, defs, nil)
				return err
			})
		}},
		{"databases, update", "D", func() error {
			return inTx(func(dtx *databases.DXDatabaseTx) error {
				_, _, err := dtx.UpdateWithEncryption("widget", utils.JSON{"secret": "D"}, defs, utils.JSON{"id": int64(100)}, nil)
				return err
			})
		}},
	} {
		if err := step.run(); err != nil {
			t.Errorf("%s: %v", step.name, err)
			continue
		}
		sum, n := sha256.Sum256([]byte("salt-value"+step.value)), 0
		query, want := "SELECT count(*) FROM widget WHERE secret_hash = $1", any(sum[:])
		if d.DatabaseType == base.DXDatabaseTypeMariaDB { // SHA2 gives the digits
			query, want = "SELECT count(*) FROM widget WHERE secret_hash = ?", any(hex.EncodeToString(sum[:]))
		}
		if err := d.Connection.Get(&n, query, want); err != nil || n != 1 {
			t.Errorf("%s: %d rows have the salted hash of the value, %v", step.name, n, err)
		}
	}
}

// BUG-228: with and without a salt, a duplicate is refused, and a row is no duplicate of
// itself.
func TestTablesLiveUniqueGroupOnAnEncryptedColumn(t *testing.T) {
	onWidgetEngines(t, uniqueGroupOnAnEncryptedColumn)
}

func uniqueGroupOnAnEncryptedColumn(t *testing.T, d *databases.DXDatabase, newTable func()) {
	for _, salted := range []bool{false, true} {
		newTable()
		r := uniqueHashRaw(t, d, "org_id", "secret")
		if !salted {
			r.EncryptionColumnDefs[0].HashSaltMemoryKey, r.EncryptionColumnDefs[0].HashSaltSessionKey = "", ""
		}
		create := func(org int64, secret string) error {
			aepr, _ := newCreateRequest()
			_, err := r.DoCreateWithValidation(aepr, utils.JSON{"org_id": org, "secret": secret})
			return err
		}
		edit := func(id int64, data utils.JSON) error {
			aepr, _ := newCreateRequest()
			return r.DoUpdateWithValidation(aepr, id, data)
		}
		for _, step := range []struct {
			name    string
			run     func() error
			refused bool
		}{
			{"create row 1", func() error { return create(7, "A") }, false},
			{"create the same", func() error { return create(7, "A") }, true},
			{"create in another org", func() error { return create(8, "A") }, false},
			{"create another value", func() error { return create(7, "B") }, false},
			{"edit row 1 to its own value", func() error { return edit(1, utils.JSON{"secret": "A"}) }, false},
			{"edit row 1 to the value of row 3", func() error { return edit(1, utils.JSON{"secret": "B"}) }, true},
			{"move row 1 to the org of row 2", func() error { return edit(1, utils.JSON{"org_id": int64(8)}) }, true},
			{"move row 1 to a free org", func() error { return edit(1, utils.JSON{"org_id": int64(9)}) }, false},
		} {
			err := step.run()
			var unique *api.ErrUniqueFieldViolation
			if errors.As(err, &unique) != step.refused || (!step.refused && err != nil) {
				t.Errorf("salted %v, %s: err = %v, want refused %v", salted, step.name, err, step.refused)
			}
		}
	}
}
