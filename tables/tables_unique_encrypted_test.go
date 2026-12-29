package tables

import (
	"database/sql/driver"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/secure_memory"
	"github.com/donnyhardyanto/dxlib/utils"
)

// uniqueHashDB is a table with the row 1, and with the row 2 when taken: any
// search by the hash column then finds row 2. Any other search finds nothing,
// as a search in a column that no write fills does.
func uniqueHashDB(t *testing.T, taken bool) (*databases.DXDatabase, *fakesql.Recorder) {
	t.Helper()
	columns := []string{"id", "uid", "is_deleted", "org_id", "secret"}
	row := func(id int64) []driver.Value { return []driver.Value{id, "u1", false, int64(7), "MASKED"} }
	conn, rec := fakesql.Open("postgres", func(q string, _ []driver.NamedValue) fakesql.Result {
		found := taken && strings.Contains(q, "secret_hash = ")
		upper := strings.ToUpper(strings.TrimSpace(q))
		switch {
		case strings.Contains(upper, "COUNT("):
			n := int64(0)
			if found {
				n = 1
			}
			return fakesql.Result{Columns: []string{"count"}, Rows: [][]driver.Value{{n}}}
		case strings.HasPrefix(upper, "SELECT") && found:
			return fakesql.Result{Columns: []string{"id"}, Rows: [][]driver.Value{{int64(2)}}}
		}
		return fakesql.Result{Columns: columns, Rows: [][]driver.Value{row(1)}, RowsAffected: 1}
	})
	t.Cleanup(func() { _ = conn.Close() })
	return &databases.DXDatabase{NameId: "fake", Connected: true, Connection: conn, DatabaseType: base.DXDatabaseTypePostgreSQL}, rec
}

func uniqueHashRaw(t *testing.T, d *databases.DXDatabase, group ...string) DXRawTable {
	t.Helper()
	if err := secure_memory.Manager.Store("unique-hash-test-salt", []byte("salt-value")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { secure_memory.Manager.Delete("unique-hash-test-salt") })
	r := builtInFieldsEncryptedRaw(t, d)
	def := &r.EncryptionColumnDefs[0]
	def.AliasName, def.HashFieldName = "secret", "secret_hash"
	def.HashSaltMemoryKey, def.HashSaltSessionKey = "unique-hash-test-salt", "app.unique_salt"
	r.ValidationUniqueFieldNameGroups = [][]string{group}
	return r
}

type uniqueWrite struct {
	name   string
	update bool
	run    func(DXRawTable, *api.DXAPIEndPointRequest, utils.JSON) error
}

func uniqueWrites() []uniqueWrite {
	second := func(_ any, err error) error { return err }
	return []uniqueWrite{
		{"DXRawTable.InsertAuto", false, func(r DXRawTable, a *api.DXAPIEndPointRequest, v utils.JSON) error {
			_, _, err := r.InsertAuto(a.Context, &a.Log, v, nil)
			return err
		}},
		{"DXRawTable.DoCreateWithValidation", false, func(r DXRawTable, a *api.DXAPIEndPointRequest, v utils.JSON) error {
			return second(r.DoCreateWithValidation(a, v))
		}},
		{"DXTable.DoCreateWithValidation", false, func(r DXRawTable, a *api.DXAPIEndPointRequest, v utils.JSON) error {
			return second((&DXTable{DXRawTable: r}).DoCreateWithValidation(a, v))
		}},
		{"DXTable.DoCreateReturnUidWithValidation", false, func(r DXRawTable, a *api.DXAPIEndPointRequest, v utils.JSON) error {
			return second((&DXTable{DXRawTable: r}).DoCreateReturnUidWithValidation(a, v))
		}},
		{"DXTableAuditOnly.DoCreateWithValidation", false, func(r DXRawTable, a *api.DXAPIEndPointRequest, v utils.JSON) error {
			return second((&DXTableAuditOnly{DXRawTable: r}).DoCreateWithValidation(a, v))
		}},
		{"DXRawTable.DoUpdateWithValidation", true, func(r DXRawTable, a *api.DXAPIEndPointRequest, v utils.JSON) error {
			return r.DoUpdateWithValidation(a, 1, v)
		}},
		{"DXTable.DoUpdateWithValidation", true, func(r DXRawTable, a *api.DXAPIEndPointRequest, v utils.JSON) error {
			return (&DXTable{DXRawTable: r}).DoUpdateWithValidation(a, 1, v)
		}},
		{"DXTableAuditOnly.DoUpdateWithValidation", true, func(r DXRawTable, a *api.DXAPIEndPointRequest, v utils.JSON) error {
			return (&DXTableAuditOnly{DXRawTable: r}).DoUpdateWithValidation(a, 1, v)
		}},
	}
}

// BUG-228: the check searched the plain value in the column DataFieldName, which an
// encrypted write does not fill, so a second row with the same value passed.
func TestAUniqueGroupFindsTheValueOfAnEncryptedColumn(t *testing.T) {
	for _, w := range uniqueWrites() {
		for _, taken := range []bool{true, false} {
			d, rec := uniqueHashDB(t, taken)
			aepr, _ := newCreateRequest()
			err := w.run(uniqueHashRaw(t, d, "org_id", "secret"), aepr, utils.JSON{"org_id": int64(7), "secret": "PLAIN"})
			var unique *api.ErrUniqueFieldViolation
			if got := errors.As(err, &unique); got != taken || (!taken && err != nil) {
				t.Errorf("%s, taken %v: err = %v", w.name, taken, err)
				continue
			}
			if taken {
				fields := slices.Sorted(slices.Values(unique.Fields))
				if !slices.Equal(fields, []string{"org_id", "secret"}) || strings.Contains(unique.Error()+unique.DomainErrorLogDetails(), "PLAIN") {
					t.Errorf("%s: the error is %v", w.name, unique)
				}
			}
			salt, search := -1, -1
			for i, c := range rec.Calls() {
				args := fmt.Sprint(c.ArgValues()...)
				if strings.Contains(c.Query+args, "app.unique_salt") && salt < 0 && !strings.Contains(c.Query, "secret_hash") {
					salt = i
				}
				if strings.Contains(c.Query, "secret_hash = digest(") && !strings.HasPrefix(c.Query, "UPDATE") {
					search = i
					if !slices.Contains(c.ArgValues(), any("PLAIN")) || !slices.Contains(c.ArgValues(), any(int64(7))) {
						t.Errorf("%s: the search binds %v", w.name, c.ArgValues())
					}
				}
			}
			if salt < 0 || search < salt {
				t.Errorf("%s: the salt is set by call %d, the search is call %d", w.name, salt, search)
			}
		}
	}
}

// An edit that does not send the encrypted field keeps the stored value, so the
// group is compared with the stored hash. The row of a view can hold a mask.
func TestAUniqueGroupOfAnEditWithoutTheEncryptedField(t *testing.T) {
	for _, w := range uniqueWrites() {
		if !w.update {
			continue
		}
		for _, taken := range []bool{true, false} {
			d, rec := uniqueHashDB(t, taken)
			aepr, _ := newCreateRequest()
			err := w.run(uniqueHashRaw(t, d, "org_id", "secret"), aepr, utils.JSON{"org_id": int64(8)})
			var unique *api.ErrUniqueFieldViolation
			if got := errors.As(err, &unique); got != taken || (!taken && err != nil) {
				t.Errorf("%s, taken %v: err = %v", w.name, taken, err)
			}
			for _, c := range rec.Calls() {
				if strings.Contains(c.Query, "secret_hash = ") && (!strings.Contains(c.Query, "(SELECT stored.secret_hash FROM widget stored WHERE stored.id = ") || slices.Contains(c.ArgValues(), any("MASKED"))) {
					t.Errorf("%s: the search is %s with %v", w.name, c.Query, c.ArgValues())
				}
			}
		}
	}
}

// With no hash column nothing can find an equal value, so the write is refused
// and nothing is written.
func TestAUniqueGroupOnAnEncryptedColumnNeedsAHash(t *testing.T) {
	for _, w := range uniqueWrites() {
		d, rec := uniqueHashDB(t, false)
		r := uniqueHashRaw(t, d, "org_id", "secret")
		r.EncryptionColumnDefs[0].HashFieldName = ""
		aepr, _ := newCreateRequest()
		err := w.run(r, aepr, utils.JSON{"org_id": int64(7), "secret": "PLAIN"})
		if err == nil || !strings.Contains(err.Error(), "UNIQUE_GROUP_NEEDS_HASH_FIELD_NAME:TABLE=widget,GROUP=[org_id secret],FIELD=secret") || strings.Contains(err.Error(), "PLAIN") {
			t.Errorf("%s: err = %v", w.name, err)
		}
		for _, c := range rec.Calls() {
			if q := strings.ToUpper(c.Query); strings.HasPrefix(q, "INSERT") || strings.HasPrefix(q, "UPDATE") {
				t.Errorf("%s: %s", w.name, c.Query)
			}
		}
	}
}

// BUG-229: CONCAT of PostgreSQL takes any type, so the server could not type the
// bound value of a salted hash and refused the write.
func TestASaltedHashTypesItsValueOnPostgreSQL(t *testing.T) {
	if got, want := hashExpression(base.DXDatabaseTypePostgreSQL, 2, "app.salt"), "digest(CONCAT(current_setting('app.salt'), CAST($2 AS text)), 'sha256')"; got != want {
		t.Errorf("%s, want %s", got, want)
	}
	if got := hashExpression(base.DXDatabaseTypePostgreSQL, 2, ""); got != "digest($2, 'sha256')" {
		t.Errorf("with no salt: %s", got)
	}
}
