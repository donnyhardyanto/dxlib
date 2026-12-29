package tables

import (
	"database/sql/driver"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-204: only DoCreate and its forms gave a write that the database refused
// for a value of the client the status of the client. Every other write with a
// request returned the plain error, which the route handler answers with 500.
func TestAWriteRefusedByTheDatabaseHasTheStatusOfTheClient(t *testing.T) {
	type write func(r DXRawTable, a *api.DXAPIEndPointRequest) error
	table := func(r DXRawTable) *DXTable { return &DXTable{DXRawTable: r} }
	audit := func(r DXRawTable) *DXTableAuditOnly { return &DXTableAuditOnly{DXRawTable: r} }
	data := func() utils.JSON { return utils.JSON{"name": "n"} }
	second := func(_ any, err error) error { return err }
	writes := map[string]write{
		"DXRawTable.DoInsert": func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return second(r.DoInsert(a, data())) },
		"DXRawTable.DoCreateWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest) error {
			return second(r.DoCreateWithValidation(a, data()))
		},
		"DXRawTable.DoUpdate":               func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return r.DoUpdate(a, 1, data()) },
		"DXRawTable.DoUpdateWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return r.DoUpdateWithValidation(a, 1, data()) },
		"DXRawTable.DoDelete":               func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return r.DoDelete(a, 1) },
		"DXRawTable.RequestHardDeleteByUid": func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return r.RequestHardDeleteByUid(a) },
		"DXTable.DoInsert":                  func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return second(table(r).DoInsert(a, data())) },
		"DXTable.DoCreateWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest) error {
			return second(table(r).DoCreateWithValidation(a, data()))
		},
		"DXTable.DoCreateReturnUidWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest) error {
			return second(table(r).DoCreateReturnUidWithValidation(a, data()))
		},
		"DXTable.DoUpdate": func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return table(r).DoUpdate(a, 1, data()) },
		"DXTable.DoUpdateWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest) error {
			return table(r).DoUpdateWithValidation(a, 1, data())
		},
		"DXTable.RequestHardDelete":      func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return table(r).RequestHardDelete(a) },
		"DXTable.RequestHardDeleteByUid": func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return table(r).RequestHardDeleteByUid(a) },
		"DXTableAuditOnly.DoInsert":      func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return second(audit(r).DoInsert(a, data())) },
		"DXTableAuditOnly.DoCreateWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest) error {
			return second(audit(r).DoCreateWithValidation(a, data()))
		},
		"DXTableAuditOnly.DoUpdate": func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return audit(r).DoUpdate(a, 1, data()) },
		"DXTableAuditOnly.DoUpdateWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest) error {
			return audit(r).DoUpdateWithValidation(a, 1, data())
		},
		"DXTableAuditOnly.RequestHardDelete":      func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return audit(r).RequestHardDelete(a) },
		"DXTableAuditOnly.RequestHardDeleteByUid": func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return audit(r).RequestHardDeleteByUid(a) },
	}
	for _, c := range []struct {
		code, reason string
		status       int
	}{
		{"23505", InsertRefusedReasonDuplicateKey, http.StatusConflict},
		{"23503", InsertRefusedReasonConstraintViolation, http.StatusUnprocessableEntity},
		{"53100", "", 0}, // disk full: the fault of the server
	} {
		for _, encrypted := range []bool{false, true} {
			for name, w := range writes {
				d := refusingDB(t, &pgconn.PgError{Code: c.code, Message: "refused by the test"})
				r := builtInFieldsRaw(d)
				if encrypted {
					r = builtInFieldsEncryptedRaw(t, d)
				}
				err := w(r, requestOfRowOne())
				var refused api.DXAPIDomainError
				got := errors.As(err, &refused)
				switch {
				case err == nil:
					t.Errorf("%s, %s: no error", name, c.code)
				case c.status == 0 && got:
					t.Errorf("%s, %s: status %d for a fault of the server", name, c.code, refused.DomainErrorHTTPStatusCode())
				case c.status != 0 && (!got || refused.DomainErrorHTTPStatusCode() != c.status || refused.DomainErrorCode() != c.reason):
					t.Errorf("%s, %s: %v has no status %d %s", name, c.code, err, c.status, c.reason)
				}
				if c.code == "23505" && !databases.IsDuplicateKeyError(err) {
					t.Errorf("%s: IsDuplicateKeyError is false for %v", name, err)
				}
			}
		}
	}
}

// The check of the unique fields has an answer of its own, with the fields. Its
// text holds the values, so a value with the word duplicate must not turn it
// into the answer of the database.
func TestTheUniqueFieldAnswerKeepsItsFields(t *testing.T) {
	d := refusingDB(t, nil)
	r := builtInFieldsRaw(d)
	r.ValidationUniqueFieldNameGroups = [][]string{{"name"}}
	_, err := (&DXTable{DXRawTable: r}).DoCreateWithValidation(requestOfRowOne(), utils.JSON{"name": "duplicate key"})
	var unique *api.ErrUniqueFieldViolation
	if !errors.As(err, &unique) || !slices.Equal(unique.Fields, []string{"name"}) {
		t.Fatalf("err = %v, want the unique field answer", err)
	}
	var domain api.DXAPIDomainError
	if !errors.As(err, &domain) || domain.DomainErrorCode() != "UNIQUE_FIELD_VIOLATION" {
		t.Fatalf("the route handler answers %v", domain)
	}
}

// refusingDB finds row 1 for every select, counts 1, and fails every write.
func refusingDB(t *testing.T, refusal error) *databases.DXDatabase {
	t.Helper()
	conn, _ := fakesql.Open("postgres", func(q string, _ []driver.NamedValue) fakesql.Result {
		q = strings.ToUpper(strings.TrimSpace(q))
		for _, verb := range []string{"INSERT", "UPDATE", "DELETE"} {
			if strings.HasPrefix(q, verb) {
				return fakesql.Result{Err: refusal}
			}
		}
		if strings.Contains(q, "COUNT(") {
			return fakesql.Result{Columns: []string{"count"}, Rows: [][]driver.Value{{int64(1)}}}
		}
		return fakesql.Result{Columns: []string{"id", "uid", "is_deleted"}, Rows: [][]driver.Value{{int64(1), "u1", false}}}
	})
	t.Cleanup(func() { _ = conn.Close() })
	return &databases.DXDatabase{NameId: "fake", Connected: true, Connection: conn, DatabaseType: base.DXDatabaseTypePostgreSQL}
}

func requestOfRowOne() *api.DXAPIEndPointRequest {
	a, _ := newCreateRequest()
	a.ParameterValues["id"] = &api.DXAPIEndPointRequestParameterValue{Value: int64(1)}
	a.ParameterValues["uid"] = &api.DXAPIEndPointRequestParameterValue{Value: "u1"}
	return a
}
