//go:build integration

package tables

import (
	"crypto/sha256"
	"database/sql"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/jmoiron/sqlx"
)

// The tests of an encrypted column on a live PostgreSQL, in the container of
// databases/models/testdata/integration/run.sh.
func widgetPostgres(t *testing.T) (*databases.DXDatabase, func()) {
	t.Helper()
	dsn := os.Getenv("DXLIB_MODELS_IT_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("DXLIB_MODELS_IT_POSTGRES_DSN not set")
	}
	// The execution mode of a DXDatabase, in which the server types each value.
	conn, err := sql.Open("pgx", dsn+"&default_query_exec_mode=describe_exec")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	for deadline := time.Now().Add(5 * time.Minute); conn.Ping() != nil; time.Sleep(time.Second) {
		if time.Now().After(deadline) {
			t.Fatal("no answer within 5 minutes")
		}
	}
	newTable := func() {
		for _, q := range []string{
			"CREATE EXTENSION IF NOT EXISTS pgcrypto",
			"DROP TABLE IF EXISTS widget",
			"CREATE TABLE widget (id BIGSERIAL PRIMARY KEY, uid TEXT DEFAULT gen_random_uuid()::text, org_id BIGINT, secret_encrypted BYTEA, secret_hash BYTEA)",
		} {
			if _, err := conn.Exec(q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
	}
	return &databases.DXDatabase{NameId: "it", Connected: true, Connection: sqlx.NewDb(conn, "postgres"), DatabaseType: base.DXDatabaseTypePostgreSQL}, newTable
}

// BUG-229: every write with a salted hash failed: could not determine data type of
// parameter (SQLSTATE 42P18).
func TestTablesPostgresWritesASaltedHash(t *testing.T) {
	d, newTable := widgetPostgres(t)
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
		want, n := sha256.Sum256([]byte("salt-value"+step.value)), 0
		if err := d.Connection.Get(&n, "SELECT count(*) FROM widget WHERE secret_hash = $1", want[:]); err != nil || n != 1 {
			t.Errorf("%s: %d rows have the salted hash of the value, %v", step.name, n, err)
		}
	}
}

// BUG-228: with and without a salt, a duplicate is refused, and a row is no duplicate of
// itself.
func TestTablesPostgresUniqueGroupOnAnEncryptedColumn(t *testing.T) {
	d, newTable := widgetPostgres(t)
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
