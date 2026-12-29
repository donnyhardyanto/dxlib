package tables

import (
	"database/sql/driver"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-205: an edit or a delete of a row that is not there is a fault of the client: 404,
// as a read answers. DXRawTable and DXTableAuditOnly looked the row up with a
// function that turns a missing row into an error, so the route handler
// answered 500 and the check for a missing row behind it was never reached.
func TestAWriteToAMissingRowAnswers404(t *testing.T) {
	data := func() utils.JSON { return utils.JSON{"name": "n"} }
	table := func(r DXRawTable) *DXTable { return &DXTable{DXRawTable: r} }
	audit := func(r DXRawTable) *DXTableAuditOnly { return &DXTableAuditOnly{DXRawTable: r} }
	writes := map[string]func(r DXRawTable, a *api.DXAPIEndPointRequest) error{
		"DXRawTable.DoUpdate":               func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return r.DoUpdate(a, 1, data()) },
		"DXRawTable.DoUpdateWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return r.DoUpdateWithValidation(a, 1, data()) },
		"DXRawTable.DoDelete":               func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return r.DoDelete(a, 1) },
		"DXRawTable.RequestHardDelete":      func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return r.RequestHardDelete(a) },
		"DXRawTable.RequestHardDeleteByUid": func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return r.RequestHardDeleteByUid(a) },
		"DXRawTable.RequestEditByUidWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest) error {
			return r.RequestEditByUidWithValidation(a)
		},
		"DXTable.DoUpdate": func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return table(r).DoUpdate(a, 1, data()) },
		"DXTable.DoUpdateWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest) error {
			return table(r).DoUpdateWithValidation(a, 1, data())
		},
		"DXTable.RequestEditByUid":          func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return table(r).RequestEditByUid(a) },
		"DXTable.RequestHardDelete":         func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return table(r).RequestHardDelete(a) },
		"DXTable.RequestHardDeleteByUid":    func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return table(r).RequestHardDeleteByUid(a) },
		"DXTable.RequestSoftDeleteByUid":    func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return table(r).RequestSoftDeleteByUid(a) },
		"DXTableAuditOnly.DoUpdate":         func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return audit(r).DoUpdate(a, 1, data()) },
		"DXTableAuditOnly.RequestEditByUid": func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return audit(r).RequestEditByUid(a) },
		"DXTableAuditOnly.DoUpdateWithValidation": func(r DXRawTable, a *api.DXAPIEndPointRequest) error {
			return audit(r).DoUpdateWithValidation(a, 1, data())
		},
		"DXTableAuditOnly.RequestHardDelete":      func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return audit(r).RequestHardDelete(a) },
		"DXTableAuditOnly.RequestHardDeleteByUid": func(r DXRawTable, a *api.DXAPIEndPointRequest) error { return audit(r).RequestHardDeleteByUid(a) },
	}
	for _, encrypted := range []bool{false, true} {
		for name, w := range writes {
			wrote := false
			d := missingRowDB(t, &wrote)
			r := builtInFieldsRaw(d)
			if encrypted {
				r = builtInFieldsEncryptedRaw(t, d)
			}
			a, rec := requestForAMissingRow()
			err := w(r, a)
			if err == nil {
				t.Errorf("%s (encrypted %v): no error", name, encrypted)
			}
			if !a.ResponseHeaderSent || rec.Code != http.StatusNotFound {
				t.Errorf("%s (encrypted %v): answer sent %v with status %d, want 404; err = %v", name, encrypted, a.ResponseHeaderSent, rec.Code, err)
			}
			if wrote {
				t.Errorf("%s (encrypted %v): a write was sent for a row that is not there", name, encrypted)
			}
		}
	}
}

// missingRowDB has no row for any select, and tells when a write is sent.
func missingRowDB(t *testing.T, wrote *bool) *databases.DXDatabase {
	t.Helper()
	conn, _ := fakesql.Open("postgres", func(q string, _ []driver.NamedValue) fakesql.Result {
		q = strings.ToUpper(strings.TrimSpace(q))
		for _, verb := range []string{"INSERT", "UPDATE", "DELETE"} {
			if strings.HasPrefix(q, verb) {
				*wrote = true
			}
		}
		return fakesql.Result{Columns: []string{"id", "uid", "is_deleted"}}
	})
	t.Cleanup(func() { _ = conn.Close() })
	return &databases.DXDatabase{NameId: "fake", Connected: true, Connection: conn, DatabaseType: base.DXDatabaseTypePostgreSQL}
}

func requestForAMissingRow() (*api.DXAPIEndPointRequest, *httptest.ResponseRecorder) {
	a, rec := newCreateRequest()
	a.ParameterValues["id"] = &api.DXAPIEndPointRequestParameterValue{Value: int64(1)}
	a.ParameterValues["uid"] = &api.DXAPIEndPointRequestParameterValue{Value: "u1"}
	a.ParameterValues["new"] = &api.DXAPIEndPointRequestParameterValue{Value: utils.JSON{"name": "n"}}
	return a, rec
}
