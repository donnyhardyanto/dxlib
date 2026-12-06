package tables

import (
	"reflect"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/utils"
)

// identityNameIdMaxLength caps the recorded name of a service caller to the
// identity columns' width in the library's DDL (varchar(255)): a certificate's
// URI SAN has no length limit of its own.
const identityNameIdMaxLength = 255

// requestIdentity is the identity a table write with a request records:
//   - a signed-in user: its id and login id;
//   - no user, a client certificate the TLS layer verified: -1 and
//     SERVICE:<the certificate's identity>;
//   - no user at all (an endpoint open to anyone): -1 and ANONYMOUS.
//
// Never 0/SYSTEM: that is internal code's, a write with no request.
func requestIdentity(aepr *api.DXAPIEndPointRequest) (id, nameId string) {
	if aepr.CurrentUser.Id != "" {
		return aepr.CurrentUser.Id, aepr.CurrentUser.LoginId
	}
	if aepr.PeerIdentity != "" {
		return base.AnonymousUserId, serviceNameId(aepr.PeerIdentity)
	}
	return base.AnonymousUserId, base.AnonymousUserNameId
}

// serviceNameId is SERVICE:<peerIdentity>, valid UTF-8 and at most
// identityNameIdMaxLength bytes. The identity may be a certificate's common
// name, which can hold any UTF-8 (or bytes that are not UTF-8 at all): an
// invalid sequence is replaced, and the cut backs off to a rune boundary, so
// the database never refuses the row for an invalid byte sequence.
func serviceNameId(peerIdentity string) string {
	nameId := strings.ToValidUTF8(base.ServiceUserNameIdPrefix+peerIdentity, "\uFFFD")
	if len(nameId) <= identityNameIdMaxLength {
		return nameId
	}
	cut := identityNameIdMaxLength
	for cut > 0 && !utf8.RuneStart(nameId[cut]) {
		cut--
	}
	return nameId[:cut]
}

// dropBuiltInSecurityFields removes from data every key that names a built-in
// security field, in any case, whatever put it there: a request body copied
// into the row, a parameter, a handler. Each dropped value is logged as a
// warning naming the table, the field and the endpoint, never the value,
// unless it is what the library itself writes there (libraryValues, or a
// time.Time for a timestamp): a handler that ran the audit setter before a
// library write that runs it again is not a request trying to set the field.
func dropBuiltInSecurityFields(aepr *api.DXAPIEndPointRequest, tableName string, data utils.JSON, libraryValues utils.JSON) {
	for k, v := range data {
		if !base.IsBuiltInSecurityField(k) {
			continue
		}
		delete(data, k)
		if libraryValue, ok := libraryValues[k]; ok && reflect.DeepEqual(v, libraryValue) {
			continue
		}
		if _, ok := v.(time.Time); ok && (k == base.FieldNameCreatedAt || k == base.FieldNameLastModifiedAt) {
			continue
		}
		method, uri := "", ""
		if aepr.EndPoint != nil {
			method, uri = aepr.EndPoint.Method, aepr.EndPoint.Uri
		}
		aepr.Log.Warnf("BUILT_IN_SECURITY_FIELD_DROPPED:TABLE=%s:FIELD=%s:ENDPOINT=%s %s:"+
			"a request may not set a built-in security field; the library dropped the value (not logged) and writes its own",
			tableName, k, method, uri)
	}
}

// dropRequestBuiltInSecurityFields is dropBuiltInSecurityFields for a raw
// table's request path, which writes no audit fields of its own: every value
// is dropped and logged.
func (t *DXRawTable) dropRequestBuiltInSecurityFields(aepr *api.DXAPIEndPointRequest, data utils.JSON) {
	if aepr == nil {
		return
	}
	dropBuiltInSecurityFields(aepr, t.GetFullTableName(), data, nil)
}

// setInsertAuditFields writes the built-in security fields for an insert.
// With a request, every value data carries for them is dropped first and the
// library writes its own: the timestamps, is_deleted = false when the table
// has the column, and requestIdentity. With no request (internal code) the
// timestamps and is_deleted are written and an identity the caller set is
// kept; one it did not set is 0/SYSTEM.
func setInsertAuditFields(aepr *api.DXAPIEndPointRequest, tableName string, data utils.JSON, hasIsDeleted bool) {
	now := time.Now().UTC()
	if aepr != nil {
		id, nameId := requestIdentity(aepr)
		values := utils.JSON{
			base.FieldNameCreatedByUserId:          id,
			base.FieldNameCreatedByUserNameId:      nameId,
			base.FieldNameLastModifiedByUserId:     id,
			base.FieldNameLastModifiedByUserNameId: nameId,
		}
		if hasIsDeleted {
			values[base.FieldNameIsDeleted] = false
		}
		dropBuiltInSecurityFields(aepr, tableName, data, values)
		for k, v := range values {
			data[k] = v
		}
		data[base.FieldNameCreatedAt] = now
		data[base.FieldNameLastModifiedAt] = now
		return
	}
	if hasIsDeleted {
		data[base.FieldNameIsDeleted] = false
	}
	data[base.FieldNameCreatedAt] = now
	data[base.FieldNameLastModifiedAt] = now
	setIfAbsent(data, base.FieldNameCreatedByUserId, base.SystemUserId)
	setIfAbsent(data, base.FieldNameCreatedByUserNameId, base.SystemUserNameId)
	setIfAbsent(data, base.FieldNameLastModifiedByUserId, base.SystemUserId)
	setIfAbsent(data, base.FieldNameLastModifiedByUserNameId, base.SystemUserNameId)
}

// setUpdateAuditFields writes the built-in security fields for an update:
// last_modified_at and who changed the row. With a request, every value data
// carries for any built-in security field is dropped first (an update never
// changes is_deleted or the creation fields from a request); with no request
// an identity the caller set is kept, else 0/SYSTEM.
func setUpdateAuditFields(aepr *api.DXAPIEndPointRequest, tableName string, data utils.JSON) {
	now := time.Now().UTC()
	if aepr != nil {
		id, nameId := requestIdentity(aepr)
		values := utils.JSON{
			base.FieldNameLastModifiedByUserId:     id,
			base.FieldNameLastModifiedByUserNameId: nameId,
		}
		dropBuiltInSecurityFields(aepr, tableName, data, values)
		for k, v := range values {
			data[k] = v
		}
		data[base.FieldNameLastModifiedAt] = now
		return
	}
	data[base.FieldNameLastModifiedAt] = now
	setIfAbsent(data, base.FieldNameLastModifiedByUserId, base.SystemUserId)
	setIfAbsent(data, base.FieldNameLastModifiedByUserNameId, base.SystemUserNameId)
}

// setIfAbsent sets data[key] to value unless data already holds key.
func setIfAbsent(data utils.JSON, key string, value any) {
	if _, ok := data[key]; !ok {
		data[key] = value
	}
}
