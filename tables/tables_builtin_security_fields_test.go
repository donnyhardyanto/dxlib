package tables

import (
	"bytes"
	"database/sql/driver"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/secure_memory"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-044: the built-in security fields are the library's on every table
// write that has a request. These tests run each write path against a fake
// driver that records the statement, with a body that tries to set every one
// of them (also in another case), and read what was bound.

// hostileBody is what a handler copying the raw request input would pass on.
const hostileBody = `{
	"name": "widget-name",
	"is_deleted": true,
	"Is_Deleted": true,
	"created_at": "2001-01-01T00:00:00Z",
	"last_modified_at": "2001-01-02T00:00:00Z",
	"created_by_user_id": "666",
	"CREATED_BY_USER_ID": "667",
	"created_by_user_nameid": "mallory",
	"last_modified_by_user_id": "668",
	"last_modified_by_user_nameid": "mallory-too"
}`

// hostileValues are values only the body carries: none may reach the driver.
var hostileValues = []any{"666", "667", "668", "mallory", "mallory-too", "2001-01-01T00:00:00Z", "2001-01-02T00:00:00Z", true}

func hostileData(t *testing.T) utils.JSON {
	t.Helper()
	data := utils.JSON{}
	if err := json.Unmarshal([]byte(hostileBody), &data); err != nil {
		t.Fatal(err)
	}
	return data
}

// builtInFieldsDB is a postgres DXDatabase on the fake driver. Every
// statement answers one row, so a lookup before an edit finds the row, an
// insert returns its id and uid, and a postgres upsert reads was_inserted.
func builtInFieldsDB(t *testing.T) (*databases.DXDatabase, *fakesql.Recorder) {
	return builtInFieldsDBSelecting(t, true)
}

// builtInFieldsDBSelecting is builtInFieldsDB whose SELECT finds no row when
// selectFinds is false, so an upsert that looks the row up first inserts.
func builtInFieldsDBSelecting(t *testing.T, selectFinds bool) (*databases.DXDatabase, *fakesql.Recorder) {
	t.Helper()
	columns := []string{"id", "uid", "is_deleted", "was_inserted"}
	h := func(query string, _ []driver.NamedValue) fakesql.Result {
		if !selectFinds && strings.HasPrefix(strings.ToUpper(strings.TrimSpace(query)), "SELECT") {
			return fakesql.Result{Columns: columns}
		}
		return fakesql.Result{Columns: columns, Rows: [][]driver.Value{{int64(1), "u1", false, true}}, RowsAffected: 1}
	}
	conn, rec := fakesql.Open("postgres", h)
	t.Cleanup(func() { _ = conn.Close() })
	return &databases.DXDatabase{NameId: "fake", Connected: true, Connection: conn, DatabaseType: base.DXDatabaseTypePostgreSQL}, rec
}

func builtInFieldsRaw(d *databases.DXDatabase) DXRawTable {
	return DXRawTable{TableNameDirect: "widget", ListViewNameId: "widget", FieldNameForRowId: "id", FieldNameForRowUid: "uid",
		ResponseEnvelopeObjectName: "widget", ResultObjectName: "widget", Database: d}
}

// builtInFieldsEncryptedRaw adds an encrypted column, so the write goes
// through the encrypted insert and update.
func builtInFieldsEncryptedRaw(t *testing.T, d *databases.DXDatabase) DXRawTable {
	t.Helper()
	if err := secure_memory.Manager.Store("builtin-fields-test-key", []byte("test-key-value")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { secure_memory.Manager.Delete("builtin-fields-test-key") })
	raw := builtInFieldsRaw(d)
	raw.EncryptionColumnDefs = []databases.EncryptionColumnDef{{
		FieldName: "secret_encrypted", DataFieldName: "secret",
		EncryptionKeyDef: &databases.EncryptionKeyDef{SecureMemoryKey: "builtin-fields-test-key", SessionKey: "app.builtin_test_key"},
	}}
	return raw
}

type caller int

const (
	anonymousCaller caller = iota
	signedInCaller
	serviceCaller
)

func builtInFieldsRequest(c caller) *api.DXAPIEndPointRequest {
	aepr, _ := newCreateRequest()
	aepr.EndPoint.Uri = "/widget/write"
	switch c {
	case signedInCaller:
		aepr.CurrentUser = api.DXAPIUser{Id: "42", LoginId: "alice"}
	case serviceCaller:
		aepr.PeerIdentity = "spiffe://example.org/billing"
	}
	return aepr
}

// asCreate puts data in the request's parameters, as RequestCreate reads them.
func asCreate(aepr *api.DXAPIEndPointRequest, data utils.JSON) {
	for k, v := range data {
		aepr.ParameterValues[k] = &api.DXAPIEndPointRequestParameterValue{Value: v}
	}
}

// asEdit puts data in the request's "new" object for row 1, as RequestEdit reads it.
func asEdit(aepr *api.DXAPIEndPointRequest, data utils.JSON) {
	aepr.ParameterValues["id"] = &api.DXAPIEndPointRequestParameterValue{Value: int64(1)}
	aepr.ParameterValues["uid"] = &api.DXAPIEndPointRequestParameterValue{Value: "u1"}
	aepr.ParameterValues["new"] = &api.DXAPIEndPointRequestParameterValue{Value: data}
}

// writeStatement is the last INSERT or UPDATE the driver received and its
// bound values, unwrapped.
func writeStatement(t *testing.T, rec *fakesql.Recorder) (string, []any) {
	t.Helper()
	calls := rec.Calls()
	for i := len(calls) - 1; i >= 0; i-- {
		q := strings.TrimSpace(strings.ToUpper(calls[i].Query))
		if strings.HasPrefix(q, "INSERT") || strings.HasPrefix(q, "UPDATE") {
			return calls[i].Query, encryptedBoundValues(calls[i])
		}
	}
	t.Fatalf("no INSERT or UPDATE was sent; calls: %+v", calls)
	return "", nil
}

func captureTableLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

type builtInWrite struct {
	name        string
	audited     bool // the table writes the identity and timestamps
	insert      bool // an insert (created_* and is_deleted written) rather than an update
	emptySelect bool // a SELECT finds no row (an upsert that looks first then inserts)
	run         func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error
}

// db is the fake database the write runs against.
func (w builtInWrite) db(t *testing.T) (*databases.DXDatabase, *fakesql.Recorder) {
	return builtInFieldsDBSelecting(t, !w.emptySelect)
}

// inTx runs write inside a transaction of d and commits it.
func inTx(t *testing.T, d *databases.DXDatabase, write func(dtx *databases.DXDatabaseTx) error) error {
	t.Helper()
	dtx, err := d.TransactionBegin(t.Context(), databases.LevelReadCommitted)
	if err != nil {
		return err
	}
	if err := write(dtx); err != nil {
		_ = dtx.Tx.Rollback()
		return err
	}
	return dtx.Tx.Commit()
}

func builtInWrites() []builtInWrite {
	table := func(d *databases.DXDatabase) *DXTable { return &DXTable{DXRawTable: builtInFieldsRaw(d)} }
	auditOnly := func(d *databases.DXDatabase) *DXTableAuditOnly {
		return &DXTableAuditOnly{DXRawTable: builtInFieldsRaw(d)}
	}
	return []builtInWrite{
		{"DXTable.RequestCreate", true, true, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			asCreate(aepr, data)
			return table(d).RequestCreate(aepr)
		}},
		{"DXTable.DoCreate from a raw-input handler", true, true, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			_, err := table(d).DoCreate(aepr, data)
			return err
		}},
		{"DXTable.RequestCreateWithValidation", true, true, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			asCreate(aepr, data)
			return table(d).RequestCreateWithValidation(aepr)
		}},
		{"DXTable.DoInsert", true, true, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			_, err := table(d).DoInsert(aepr, data)
			return err
		}},
		{"DXTable.InsertAutoWithAudit encrypted", true, true, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			data["secret"] = "s3cret"
			tbl := &DXTable{DXRawTable: builtInFieldsEncryptedRaw(t, d)}
			_, _, err := tbl.InsertAutoWithAudit(aepr, data, []string{"id"})
			return err
		}},
		{"DXTable.UpsertWithAudit", true, true, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			_, _, _, err := table(d).UpsertWithAudit(aepr, data, utils.JSON{"code": "w-1"})
			return err
		}},
		{"DXTable.TxUpsertWithAudit", true, true, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			return inTx(t, d, func(dtx *databases.DXDatabaseTx) error {
				_, _, _, err := table(d).TxUpsertWithAudit(aepr, dtx, data, utils.JSON{"code": "w-1"})
				return err
			})
		}},
		{"DXTable.RequestEdit", true, false, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			asEdit(aepr, data)
			return table(d).RequestEdit(aepr)
		}},
		{"DXTable.RequestEditByUidWithValidation", true, false, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			asEdit(aepr, data)
			return table(d).RequestEditByUidWithValidation(aepr)
		}},
		{"DXTable.DoUpdate encrypted", true, false, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			data["secret"] = "s3cret"
			tbl := &DXTable{DXRawTable: builtInFieldsEncryptedRaw(t, d)}
			return tbl.DoUpdate(aepr, 1, data)
		}},
		{"DXTableAuditOnly.RequestCreate", true, true, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			asCreate(aepr, data)
			return auditOnly(d).RequestCreate(aepr)
		}},
		{"DXTableAuditOnly.RequestCreateWithValidation", true, true, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			asCreate(aepr, data)
			return auditOnly(d).RequestCreateWithValidation(aepr)
		}},
		{"DXTableAuditOnly.RequestEdit", true, false, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			asEdit(aepr, data)
			return auditOnly(d).RequestEdit(aepr)
		}},
		{"DXTableAuditOnly.RequestEditWithValidation", true, false, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			asEdit(aepr, data)
			return auditOnly(d).RequestEditWithValidation(aepr)
		}},
		{"DXTableAuditOnly.RequestEditByUidWithValidation", true, false, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			asEdit(aepr, data)
			return auditOnly(d).RequestEditByUidWithValidation(aepr)
		}},
		{"DXTableAuditOnly.UpsertWithAudit (row exists: update)", true, false, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			_, _, err := auditOnly(d).UpsertWithAudit(aepr, data, utils.JSON{"code": "w-1"})
			return err
		}},
		{"DXTableAuditOnly.UpsertWithAudit (no row: insert)", true, true, true, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			_, _, err := auditOnly(d).UpsertWithAudit(aepr, data, utils.JSON{"code": "w-1"})
			return err
		}},
		{"DXTableAuditOnly.TxUpsertWithAudit (row exists: update)", true, false, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			return inTx(t, d, func(dtx *databases.DXDatabaseTx) error {
				_, _, err := auditOnly(d).TxUpsertWithAudit(aepr, dtx, data, utils.JSON{"code": "w-1"})
				return err
			})
		}},
		{"DXTableAuditOnly.TxUpsertWithAudit (no row: insert)", true, true, true, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			return inTx(t, d, func(dtx *databases.DXDatabaseTx) error {
				_, _, err := auditOnly(d).TxUpsertWithAudit(aepr, dtx, data, utils.JSON{"code": "w-1"})
				return err
			})
		}},
		{"DXRawTable.RequestCreate", false, true, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			asCreate(aepr, data)
			raw := builtInFieldsRaw(d)
			return raw.RequestCreate(aepr)
		}},
		{"DXRawTable.RequestEdit", false, false, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			asEdit(aepr, data)
			raw := builtInFieldsRaw(d)
			return raw.RequestEdit(aepr)
		}},
		{"DXRawTable.RequestEditWithValidation", false, false, false, func(t *testing.T, d *databases.DXDatabase, aepr *api.DXAPIEndPointRequest, data utils.JSON) error {
			asEdit(aepr, data)
			raw := builtInFieldsRaw(d)
			return raw.RequestEditWithValidation(aepr)
		}},
	}
}

func count(values []any, want any) int {
	n := 0
	for _, v := range values {
		if v == want {
			n++
		}
	}
	return n
}

// countTimes counts the timestamps the library wrote: a time.Time, or the
// text the driver turned one into, from the last minute (the body's own
// timestamps are from 2001).
func countTimes(values []any) int {
	n := 0
	for _, v := range values {
		var ts time.Time
		switch x := v.(type) {
		case time.Time:
			ts = x
		case string:
			parsed, err := time.Parse("2006-01-02 15:04:05.999999999Z07:00", x)
			if err != nil {
				continue
			}
			ts = parsed
		default:
			continue
		}
		if time.Since(ts) < time.Minute && time.Since(ts) > -time.Minute {
			n++
		}
	}
	return n
}

// An open endpoint (no signed-in user): every value the body carries for a
// built-in security field is dropped, a warning names the table, the field
// and the endpoint and never the value, and the row records -1/ANONYMOUS and
// the library's timestamps. Never 0/SYSTEM.
func TestOpenEndpointCannotSetBuiltInSecurityFields(t *testing.T) {
	for _, w := range builtInWrites() {
		t.Run(w.name, func(t *testing.T) {
			logs := captureTableLog(t)
			d, rec := w.db(t)
			if err := w.run(t, d, builtInFieldsRequest(anonymousCaller), hostileData(t)); err != nil {
				t.Fatalf("write: %v", err)
			}
			query, values := writeStatement(t, rec)
			if w.emptySelect && !strings.HasPrefix(strings.ToUpper(strings.TrimSpace(query)), "INSERT") {
				t.Fatalf("the row was not found, so the upsert must insert: %s", query)
			}
			if count(values, "widget-name") == 0 {
				t.Fatalf("the row's own value is not in the statement: %s %v", query, values)
			}
			for _, h := range hostileValues {
				if n := count(values, h); n != 0 {
					t.Errorf("the request's %v reached the database: %s %v", h, query, values)
				}
			}
			for _, sys := range []any{base.SystemUserId, base.SystemUserNameId} {
				if count(values, sys) != 0 {
					t.Errorf("an open endpoint wrote %v: %s %v", sys, query, values)
				}
			}
			if strings.Contains(strings.ToUpper(query), "IS_DELETED") && !w.insert {
				t.Errorf("an update from a request wrote is_deleted: %s", query)
			}
			if w.audited {
				if count(values, base.AnonymousUserId) == 0 || count(values, base.AnonymousUserNameId) == 0 {
					t.Errorf("no -1/ANONYMOUS recorded: %s %v", query, values)
				}
				if countTimes(values) == 0 {
					t.Errorf("no library timestamp: %s %v", query, values)
				}
			} else if count(values, base.AnonymousUserNameId) != 0 || countTimes(values) != 0 {
				t.Errorf("a raw table wrote audit fields: %s %v", query, values)
			}

			out := logs.String()
			for _, want := range []string{"BUILT_IN_SECURITY_FIELD_DROPPED", "TABLE=widget", "FIELD=created_by_user_nameid", "FIELD=CREATED_BY_USER_ID", "ENDPOINT=POST /widget/write"} {
				if !strings.Contains(out, want) {
					t.Errorf("the warning does not name %q:\n%s", want, out)
				}
			}
			for _, secret := range []string{"666", "667", "mallory", "2001-01-01"} {
				if strings.Contains(out, secret) {
					t.Errorf("the warning carries the value %q:\n%s", secret, out)
				}
			}
		})
	}
}

// A signed-in user is recorded as that user, and a caller with a verified
// client certificate and no user as -1 and SERVICE:<its identity>.
func TestRequestIdentityIsTheSignedInUserOrTheService(t *testing.T) {
	for _, c := range []struct {
		name         string
		caller       caller
		id, nameId   string
		forbiddenIds []any
	}{
		{"signed in", signedInCaller, "42", "alice", []any{base.AnonymousUserId, base.AnonymousUserNameId, base.SystemUserId, base.SystemUserNameId}},
		{"service", serviceCaller, base.AnonymousUserId, "SERVICE:spiffe://example.org/billing", []any{base.AnonymousUserNameId, base.SystemUserId, base.SystemUserNameId}},
	} {
		for _, w := range builtInWrites() {
			if !w.audited {
				continue
			}
			t.Run(c.name+"/"+w.name, func(t *testing.T) {
				captureTableLog(t)
				d, rec := w.db(t)
				if err := w.run(t, d, builtInFieldsRequest(c.caller), hostileData(t)); err != nil {
					t.Fatalf("write: %v", err)
				}
				query, values := writeStatement(t, rec)
				if count(values, c.id) == 0 || count(values, c.nameId) == 0 {
					t.Errorf("want %s/%s recorded: %s %v", c.id, c.nameId, query, values)
				}
				for _, f := range append(c.forbiddenIds, hostileValues...) {
					if count(values, f) != 0 {
						t.Errorf("%v was written: %s %v", f, query, values)
					}
				}
			})
		}
	}
}

// With no request (internal code: jobs, migrations, seeding) an identity the
// caller set is kept and a missing one is 0/SYSTEM; is_deleted and the
// timestamps are still the library's on an insert.
func TestInternalWriteKeepsTheIdentityTheCallerSet(t *testing.T) {
	setIdentity := func() utils.JSON {
		return utils.JSON{"name": "widget-name", "is_deleted": true, "created_at": "2001-01-01T00:00:00Z",
			"created_by_user_id": "7", "created_by_user_nameid": "seeder", "last_modified_by_user_id": "7", "last_modified_by_user_nameid": "seeder"}
	}
	for _, c := range []struct {
		name string
		run  func(tbl *DXTable, ta *DXTableAuditOnly, data utils.JSON) error
	}{
		{"DXTable.Insert", func(tbl *DXTable, _ *DXTableAuditOnly, data utils.JSON) error {
			_, _, err := tbl.Insert(t.Context(), nil, data, nil)
			return err
		}},
		{"DXTable.Upsert", func(tbl *DXTable, _ *DXTableAuditOnly, data utils.JSON) error {
			_, _, _, err := tbl.Upsert(t.Context(), nil, data, utils.JSON{"code": "w-1"})
			return err
		}},
		{"DXTableAuditOnly.Insert", func(_ *DXTable, ta *DXTableAuditOnly, data utils.JSON) error {
			_, _, err := ta.Insert(t.Context(), nil, data, nil)
			return err
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			d, rec := builtInFieldsDB(t)
			tbl, ta := &DXTable{DXRawTable: builtInFieldsRaw(d)}, &DXTableAuditOnly{DXRawTable: builtInFieldsRaw(d)}
			data := setIdentity()
			if c.name == "DXTableAuditOnly.Insert" {
				delete(data, "is_deleted")
			}
			if err := c.run(tbl, ta, data); err != nil {
				t.Fatalf("write: %v", err)
			}
			query, values := writeStatement(t, rec)
			if i := strings.Index(query, "ON CONFLICT"); i >= 0 {
				// An upsert: check the insert half. Its update half is internal
				// code's own update, which may set what an update may.
				values = values[:strings.Count(query[:i], "$")]
			}
			if count(values, "7") == 0 || count(values, "seeder") == 0 {
				t.Errorf("the identity the caller set is gone: %s %v", query, values)
			}
			if count(values, base.SystemUserNameId) != 0 {
				t.Errorf("SYSTEM written over the caller's identity: %s %v", query, values)
			}
			if count(values, true) != 0 || count(values, "2001-01-01T00:00:00Z") != 0 {
				t.Errorf("is_deleted or created_at taken from the caller: %s %v", query, values)
			}
		})
	}

	d, rec := builtInFieldsDB(t)
	if _, _, err := (&DXTable{DXRawTable: builtInFieldsRaw(d)}).Insert(t.Context(), nil, utils.JSON{"name": "widget-name"}, nil); err != nil {
		t.Fatal(err)
	}
	query, values := writeStatement(t, rec)
	if count(values, base.SystemUserId) != 2 || count(values, base.SystemUserNameId) != 2 {
		t.Errorf("no identity set: want 0/SYSTEM: %s %v", query, values)
	}
}

// A soft delete from a request writes is_deleted = true and the request's
// identity, and warns about nothing: the library set is_deleted itself.
func TestRequestSoftDeleteWritesIsDeletedAndTheRequestIdentity(t *testing.T) {
	logs := captureTableLog(t)
	d, rec := builtInFieldsDB(t)
	aepr := builtInFieldsRequest(anonymousCaller)
	aepr.ParameterValues["id"] = &api.DXAPIEndPointRequestParameterValue{Value: int64(1)}
	if err := (&DXTable{DXRawTable: builtInFieldsRaw(d)}).RequestSoftDelete(aepr); err != nil {
		t.Fatal(err)
	}
	query, values := writeStatement(t, rec)
	if count(values, true) != 1 || count(values, base.AnonymousUserNameId) != 1 {
		t.Errorf("want is_deleted = true and ANONYMOUS: %s %v", query, values)
	}
	if strings.Contains(logs.String(), "BUILT_IN_SECURITY_FIELD_DROPPED") {
		t.Errorf("a soft delete warned:\n%s", logs.String())
	}
}

// A handler that runs the audit setter itself before a library write, which
// runs it again, is not a request setting the fields: no warning.
func TestAuditSetterRunTwiceDoesNotWarn(t *testing.T) {
	logs := captureTableLog(t)
	d, rec := builtInFieldsDB(t)
	aepr := builtInFieldsRequest(signedInCaller)
	tbl := &DXTable{DXRawTable: builtInFieldsRaw(d)}
	data := utils.JSON{"name": "widget-name"}
	tbl.SetInsertAuditFields(aepr, data)
	if _, err := tbl.DoCreate(aepr, data); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), "BUILT_IN_SECURITY_FIELD_DROPPED") {
		t.Errorf("warned about the library's own values:\n%s", logs.String())
	}
	query, values := writeStatement(t, rec)
	if count(values, "alice") != 2 {
		t.Errorf("want alice as creator and last modifier: %s %v", query, values)
	}
}

// requestIdentity caps a service caller's name to the identity column width.
func TestServiceIdentityFitsTheColumn(t *testing.T) {
	aepr := builtInFieldsRequest(anonymousCaller)
	aepr.PeerIdentity = "spiffe://example.org/" + strings.Repeat("a", 400)
	id, nameId := requestIdentity(aepr)
	if id != base.AnonymousUserId || len(nameId) != identityNameIdMaxLength || !strings.HasPrefix(nameId, base.ServiceUserNameIdPrefix) {
		t.Errorf("got %q, %q (%d bytes)", id, nameId, len(nameId))
	}
}

// The cap never splits a multi-byte rune, and bytes that are not UTF-8 are
// replaced: a certificate's common name can hold either, and PostgreSQL
// refuses an invalid byte sequence in a text column.
func TestServiceIdentityStaysValidUTF8(t *testing.T) {
	for name, peer := range map[string]string{
		// "SERVICE:CN=x" is 12 bytes, so 255 falls inside a 2- or 4-byte rune; "SERVICE:CN=" (11) inside a 3-byte one.
		"two-byte runes":   "CN=x" + strings.Repeat("é", 200),
		"three-byte runes": "CN=" + strings.Repeat("日", 120),
		"four-byte runes":  "CN=x" + strings.Repeat("🔐", 90),
		"invalid bytes":    "CN=bad\xff\xfename",
	} {
		t.Run(name, func(t *testing.T) {
			got := serviceNameId(peer)
			if !utf8.ValidString(got) {
				t.Errorf("not valid UTF-8: %q", got)
			}
			if len(got) > identityNameIdMaxLength || !strings.HasPrefix(got, base.ServiceUserNameIdPrefix) {
				t.Errorf("got %q (%d bytes)", got, len(got))
			}
			if len(peer)+len(base.ServiceUserNameIdPrefix) > identityNameIdMaxLength && len(got) < identityNameIdMaxLength-3 {
				t.Errorf("cut more than one rune: %d bytes", len(got))
			}
		})
	}
}
