package tables

import (
	"database/sql/driver"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-198: on a table with EncryptionColumnDefs, the functions that answer a
// create, and an update with validation, wrote the value as plain text under
// its data name. DoUpdate encrypted it.
func TestARequestWriteEncryptsTheDeclaredColumns(t *testing.T) {
	type write func(raw DXRawTable, aepr *api.DXAPIEndPointRequest, data utils.JSON) error
	table := func(raw DXRawTable) *DXTable { return &DXTable{DXRawTable: raw} }
	audit := func(raw DXRawTable) *DXTableAuditOnly { return &DXTableAuditOnly{DXRawTable: raw} }
	for name, w := range map[string]write{
		"DXRawTable.DoInsert": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			_, err := r.DoInsert(a, d)
			return err
		},
		"DXTable.DoInsert": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			_, err := table(r).DoInsert(a, d)
			return err
		},
		"DXTableAuditOnly.DoInsert": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			_, err := audit(r).DoInsert(a, d)
			return err
		},
		"DXRawTable.DoCreate": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			_, err := r.DoCreate(a, d)
			return err
		},
		"DXRawTable.DoCreateWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			_, err := r.DoCreateWithValidation(a, d)
			return err
		},
		"DXRawTable.DoUpdate": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error { return r.DoUpdate(a, 1, d) },
		"DXRawTable.DoUpdateWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			return r.DoUpdateWithValidation(a, 1, d)
		},
		"DXTable.DoCreate": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			_, err := table(r).DoCreate(a, d)
			return err
		},
		"DXTable.DoCreateReturnId": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			_, err := table(r).DoCreateReturnId(a, d)
			return err
		},
		"DXTable.DoCreateReturnUid": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			_, err := table(r).DoCreateReturnUid(a, d)
			return err
		},
		"DXTable.DoCreateWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			_, err := table(r).DoCreateWithValidation(a, d)
			return err
		},
		"DXTable.DoCreateReturnUidWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			_, err := table(r).DoCreateReturnUidWithValidation(a, d)
			return err
		},
		"DXTable.DoUpdate": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error { return table(r).DoUpdate(a, 1, d) },
		"DXTable.DoUpdateWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			return table(r).DoUpdateWithValidation(a, 1, d)
		},
		"DXTableAuditOnly.DoCreate": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			_, err := audit(r).DoCreate(a, d)
			return err
		},
		"DXTableAuditOnly.DoCreateReturnId": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			_, err := audit(r).DoCreateReturnId(a, d)
			return err
		},
		"DXTableAuditOnly.DoCreateReturnUid": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			_, err := audit(r).DoCreateReturnUid(a, d)
			return err
		},
		"DXTableAuditOnly.DoCreateWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			_, err := audit(r).DoCreateWithValidation(a, d)
			return err
		},
		"DXTableAuditOnly.DoUpdateWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest, d utils.JSON) error {
			return audit(r).DoUpdateWithValidation(a, 1, d)
		},
	} {
		d, rec := builtInFieldsDB(t)
		aepr, answer := newCreateRequest()
		if err := w(builtInFieldsEncryptedRaw(t, d), aepr, utils.JSON{"name": "n", "secret": "PLAIN"}); err != nil || answer.Code != 200 {
			t.Errorf("%s: %v, status %d", name, err, answer.Code)
		}
		query, args := writeStatement(t, rec)
		if !strings.Contains(query, "pgp_sym_encrypt(") || !strings.Contains(query, "secret_encrypted") || !slices.Contains(args, any("PLAIN")) {
			t.Errorf("%s: the value is not encrypted: %s", name, query)
		}
	}
}

// Data with no value to encrypt is written by the plain statement, which knows
// a SQLExpression and the returning clause of each engine.
func TestARequestWriteWithNothingToEncryptStaysPlain(t *testing.T) {
	d, rec := builtInFieldsDB(t)
	raw := builtInFieldsEncryptedRaw(t, d)
	table := &DXTable{DXRawTable: raw}
	for name, write := range map[string]func(*api.DXAPIEndPointRequest, utils.JSON) error{
		"DoCreate": func(a *api.DXAPIEndPointRequest, v utils.JSON) error { _, err := table.DoCreate(a, v); return err },
		"DoCreateWithValidation": func(a *api.DXAPIEndPointRequest, v utils.JSON) error {
			_, err := table.DoCreateWithValidation(a, v)
			return err
		},
		"DoUpdateWithValidation": func(a *api.DXAPIEndPointRequest, v utils.JSON) error { return table.DoUpdateWithValidation(a, 1, v) },
	} {
		aepr, _ := newCreateRequest()
		if err := write(aepr, utils.JSON{"code": db.SQLExpression{Expression: "next_code()"}}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		if query, _ := writeStatement(t, rec); !strings.Contains(query, "next_code()") || strings.Contains(query, "secret") {
			t.Errorf("%s: %s", name, query)
		}
	}
}

// A duplicate key is the caller's fault on the encrypted statement too.
func TestAnEncryptedCreateAnswersADuplicateKey(t *testing.T) {
	connection, _ := fakesql.Open("postgres", func(query string, _ []driver.NamedValue) fakesql.Result {
		if strings.HasPrefix(query, "INSERT") {
			return fakesql.Result{Err: &pgconn.PgError{Code: "23505", Message: "duplicate key"}}
		}
		return fakesql.Result{RowsAffected: 1}
	})
	raw := builtInFieldsEncryptedRaw(t, &databases.DXDatabase{NameId: "f", Connected: true, Connection: connection, DatabaseType: base.DXDatabaseTypePostgreSQL})
	aepr, answer := newCreateRequest()
	if _, err := raw.DoCreate(aepr, utils.JSON{"name": "n", "secret": "PLAIN"}); err != nil || answer.Code != 409 {
		t.Errorf("%v, status %d, want 409", err, answer.Code)
	}
	if strings.Contains(answer.Body.String(), "PLAIN") {
		t.Errorf("the answer holds the value: %s", answer.Body.String())
	}
}
