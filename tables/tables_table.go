package tables

import (
	"context"
	"database/sql"
	"net/http"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
	utilsJson "github.com/donnyhardyanto/dxlib/utils/json"
)

// DXTable - Table wrapper with soft-delete and audit fields

// DXTable extends DXRawTable with soft-delete and audit fields
type DXTable struct {
	DXRawTable
}

// Audit ModelDBField Helpers

// SetInsertAuditFields writes the built-in security fields (base.BuiltInSecurityFields)
// for an insert: is_deleted = false, created_at and last_modified_at, and who
// created the row.
//
// With a request (aepr != nil) the library owns every one of them: any value
// data carries for them, in any case and whatever its source, is dropped (and
// logged as a warning naming the table, field and endpoint, never the value),
// then the library writes its own. The identity is the signed-in user; with no
// user, -1 and SERVICE:<certificate identity> for a caller with a verified
// client certificate, else -1/ANONYMOUS. A request never writes 0/SYSTEM.
//
// With no request (internal code: jobs, migrations, seeding) an identity the
// caller set is kept and a missing one is 0/SYSTEM; the timestamps and
// is_deleted are always the library's.
func (t *DXTable) SetInsertAuditFields(aepr *api.DXAPIEndPointRequest, data utils.JSON) {
	setInsertAuditFields(aepr, t.GetFullTableName(), data, true)
}

// SetUpdateAuditFields writes last_modified_at and who changed the row, by the
// rules of SetInsertAuditFields. With a request every built-in security field
// data carries is dropped first, so an update never changes is_deleted or the
// creation fields from a request.
func (t *DXTable) SetUpdateAuditFields(aepr *api.DXAPIEndPointRequest, data utils.JSON) {
	setUpdateAuditFields(aepr, t.GetFullTableName(), data)
}

// Soft Delete Operations

// SoftDelete marks rows as deleted
func (t *DXTable) SoftDelete(ctx context.Context, l *log.DXLog, where utils.JSON) (sql.Result, error) {
	data := utils.JSON{
		"is_deleted": true,
	}
	t.SetUpdateAuditFields(nil, data)
	result, _, err := t.DXRawTable.Update(ctx, l, data, where, nil)
	return result, err
}

// TxSoftDelete marks rows as deleted within a transaction
func (t *DXTable) TxSoftDelete(dtx *databases.DXDatabaseTx, where utils.JSON) (sql.Result, error) {
	data := utils.JSON{
		"is_deleted": true,
	}
	t.SetUpdateAuditFields(nil, data)
	result, _, err := t.DXRawTable.TxUpdate(dtx, data, where, nil)
	return result, err
}

// SoftDeleteById marks a row as deleted by ID
func (t *DXTable) SoftDeleteById(ctx context.Context, l *log.DXLog, id int64) (sql.Result, error) {
	return t.SoftDelete(ctx, l, utils.JSON{t.FieldNameForRowId: id})
}

// TxSoftDeleteById marks a row as deleted by ID within a transaction
func (t *DXTable) TxSoftDeleteById(dtx *databases.DXDatabaseTx, id int64) (sql.Result, error) {
	return t.TxSoftDelete(dtx, utils.JSON{t.FieldNameForRowId: id})
}

// DoSoftDelete is an API helper for soft delete
func (t *DXTable) DoSoftDelete(aepr *api.DXAPIEndPointRequest, id int64) error {
	_, row, err := t.GetByIdNotDeletedAuto(aepr.Context, &aepr.Log, id)
	if err != nil {
		return err
	}
	if row == nil {
		return aepr.WriteResponseAndNewErrorf(http.StatusNotFound, "", "RECORD_NOT_FOUND:%d", id)
	}

	// is_deleted is set after the audit fields: with a request the setter
	// drops every built-in security field data carries, this one included.
	data := utils.JSON{}
	t.SetUpdateAuditFields(aepr, data)
	data[base.FieldNameIsDeleted] = true

	_, err = t.DXRawTable.UpdateById(aepr.Context, &aepr.Log, id, data)
	if err != nil {
		return err
	}

	aepr.WriteResponseAsJSON(http.StatusOK, nil, nil)
	return nil
}

// TxHardDelete deletes rows within a transaction (bypasses soft-delete)
func (t *DXTable) TxHardDelete(dtx *databases.DXDatabaseTx, where utils.JSON) (sql.Result, error) {
	result, _, err := t.DXRawTable.TxDelete(dtx, where, nil)
	return result, err
}

// Upsert Operations (with audit fields)

// Upsert atomically inserts or updates a row identified by where, setting audit fields per path.
// On INSERT path: created_* + last_modified_* are set. On UPDATE path: only last_modified_* changes.
// whereKeys columns MUST have a UNIQUE/PK constraint; see db.Upsert godoc for full contract.
// Returns: (result, id, isInsert, error). Internal code: an identity the
// caller set in data is kept; use UpsertWithAudit from a request handler.
func (t *DXTable) Upsert(ctx context.Context, l *log.DXLog, data utils.JSON, where utils.JSON) (sql.Result, int64, bool, error) {
	return t.upsert(ctx, nil, data, where)
}

// UpsertWithAudit is Upsert from a request handler: every built-in security
// field data or where carries is dropped and the request's identity recorded,
// as in SetInsertAuditFields.
func (t *DXTable) UpsertWithAudit(aepr *api.DXAPIEndPointRequest, data utils.JSON, where utils.JSON) (sql.Result, int64, bool, error) {
	return t.upsert(aepr.Context, aepr, data, where)
}

func (t *DXTable) upsert(ctx context.Context, aepr *api.DXAPIEndPointRequest, data utils.JSON, where utils.JSON) (sql.Result, int64, bool, error) {
	if err := t.EnsureDatabase(); err != nil {
		return nil, 0, false, err
	}
	insertData, updateData := t.upsertData(aepr, data, where)
	return db.Upsert(ctx, t.Database.Connection, t.GetFullTableName(), insertData, updateData, where, t.FieldNameForRowId)
}

// TxUpsert is the transactional variant of Upsert. Same audit semantics.
func (t *DXTable) TxUpsert(dtx *databases.DXDatabaseTx, data utils.JSON, where utils.JSON) (sql.Result, int64, bool, error) {
	insertData, updateData := t.upsertData(nil, data, where)
	return db.TxUpsert(dtx.Ctx, dtx.Tx, t.GetFullTableName(), insertData, updateData, where, t.FieldNameForRowId)
}

// TxUpsertWithAudit is TxUpsert from a request handler that owns its Tx, with
// the audit semantics of UpsertWithAudit.
func (t *DXTable) TxUpsertWithAudit(aepr *api.DXAPIEndPointRequest, dtx *databases.DXDatabaseTx, data utils.JSON, where utils.JSON) (sql.Result, int64, bool, error) {
	insertData, updateData := t.upsertData(aepr, data, where)
	return db.TxUpsert(dtx.Ctx, dtx.Tx, t.GetFullTableName(), insertData, updateData, where, t.FieldNameForRowId)
}

// upsertData builds the insert and update rows of an upsert with their audit
// fields.
func (t *DXTable) upsertData(aepr *api.DXAPIEndPointRequest, data utils.JSON, where utils.JSON) (utils.JSON, utils.JSON) {
	insertData := utilsJson.DeepMerge2(data, where)
	t.SetInsertAuditFields(aepr, insertData)

	updateData := utils.JSON{}
	for k, v := range data {
		updateData[k] = v
	}
	t.SetUpdateAuditFields(aepr, updateData)
	return insertData, updateData
}

// API Request Helpers

// RequestSoftDelete handles soft delete by ID API requests
func (t *DXTable) RequestSoftDelete(aepr *api.DXAPIEndPointRequest) error {
	_, id, err := aepr.GetParameterValueAsInt64(t.FieldNameForRowId)
	if err != nil {
		return err
	}

	return t.DoSoftDelete(aepr, id)
}

// RequestHardDelete handles hard delete by ID API requests (bypasses soft-delete)
func (t *DXTable) RequestHardDelete(aepr *api.DXAPIEndPointRequest) error {
	_, id, err := aepr.GetParameterValueAsInt64(t.FieldNameForRowId)
	if err != nil {
		return err
	}

	_, row, err := t.GetByIdNotDeletedAuto(aepr.Context, &aepr.Log, id)
	if err != nil {
		return err
	}
	if row == nil {
		return aepr.WriteResponseAndNewErrorf(http.StatusNotFound, "", "RECORD_NOT_FOUND:%d", id)
	}

	_, err = t.DXRawTable.DeleteById(aepr.Context, &aepr.Log, id)
	if err != nil {
		return insertError(t.GetFullTableName(), err)
	}

	aepr.WriteResponseAsJSON(http.StatusOK, nil, nil)
	return nil
}

// RequestSearchPagingList overrides DXRawTable to add NotDeleted filter by default
func (t *DXTable) RequestSearchPagingList(aepr *api.DXAPIEndPointRequest) error {
	qb := t.DXRawTable.NewTableSelectQueryBuilder()

	// DXTable always has is_deleted — apply filter unless explicitly including deleted.
	// This is a safety net: even if is_deleted is missing from FilterableFieldNames,
	// DXTable search_paging will still exclude soft-deleted rows by default.
	isIncludeDeletedExist, isIncludeDeleted, err := aepr.GetParameterValueAsBool("is_include_deleted")
	if err != nil {
		return err
	}
	if !isIncludeDeletedExist || !isIncludeDeleted {
		qb.Eq("is_deleted", false)
	}

	return t.DoRequestSearchPagingList(aepr, qb, nil)
}

// RequestSearchPagingDownload overrides DXRawTable to add NotDeleted filter by default
func (t *DXTable) RequestSearchPagingDownload(aepr *api.DXAPIEndPointRequest) error {
	_, searchText, err := aepr.GetParameterValueAsString("search_text")
	if err != nil {
		return err
	}

	isFilterKeyValuesExist, filterKeyValues, err := aepr.GetParameterValueAsJSON("filter_key_values")
	if err != nil {
		return err
	}

	_, orderByArray, err := aepr.GetParameterValueAsArrayOfAny("order_by")
	if err != nil {
		return err
	}

	if err := t.EnsureDatabase(); err != nil {
		return err
	}

	qb := t.DXRawTable.NewTableSelectQueryBuilder()
	if searchText != "" {
		qb.SearchLike(searchText, t.SearchTextFieldNames...)
	}
	if isFilterKeyValuesExist && filterKeyValues != nil {
		err = applyListParameter(qb, "filter_key_values", func() error {
			return t.processFilterKeyValues(qb, filterKeyValues)
		})
		if err != nil {
			return err
		}
	}

	// DXTable always has is_deleted — apply filter unless explicitly including deleted
	isIncludeDeletedExist, isIncludeDeleted, err := aepr.GetParameterValueAsBool("is_include_deleted")
	if err != nil {
		return err
	}
	if !isIncludeDeletedExist || !isIncludeDeleted {
		qb.Eq("is_deleted", false)
	}

	// Parse order_by into OrderBy calls with validation
	err = applyListParameter(qb, "order_by", func() error {
		qb.ParseOrderByFromArray(orderByArray)
		return nil
	})
	if err != nil {
		return err
	}

	return t.DoRequestSearchPagingDownload(aepr, qb)
}

// RequestSoftDeleteByUid handles soft delete by UID API requests
func (t *DXTable) RequestSoftDeleteByUid(aepr *api.DXAPIEndPointRequest) error {
	_, uid, err := aepr.GetParameterValueAsString(t.FieldNameForRowUid)
	if err != nil {
		return err
	}

	_, row, err := t.GetByUidNotDeletedAuto(aepr.Context, &aepr.Log, uid)
	if err != nil {
		return err
	}
	if row == nil {
		return aepr.WriteResponseAndNewErrorf(http.StatusNotFound, "", "RECORD_NOT_FOUND:%s", uid)
	}

	id, ok := row[t.FieldNameForRowId].(int64)
	if !ok {
		return aepr.WriteResponseAndNewErrorf(http.StatusInternalServerError, "", "CANNOT_GET_ID_FROM_ROW")
	}

	return t.DoSoftDelete(aepr, id)
}

// RequestHardDeleteByUid handles hard delete by UID API requests
func (t *DXTable) RequestHardDeleteByUid(aepr *api.DXAPIEndPointRequest) error {
	_, uid, err := aepr.GetParameterValueAsString(t.FieldNameForRowUid)
	if err != nil {
		return err
	}

	_, row, err := t.GetByUidNotDeletedAuto(aepr.Context, &aepr.Log, uid)
	if err != nil {
		return err
	}
	if row == nil {
		return aepr.WriteResponseAndNewErrorf(http.StatusNotFound, "", "RECORD_NOT_FOUND:%s", uid)
	}

	id, ok := row[t.FieldNameForRowId].(int64)
	if !ok {
		return aepr.WriteResponseAndNewErrorf(http.StatusInternalServerError, "", "CANNOT_GET_ID_FROM_ROW")
	}

	_, err = t.DXRawTable.DeleteById(aepr.Context, &aepr.Log, id)
	if err != nil {
		return insertError(t.GetFullTableName(), err)
	}

	aepr.WriteResponseAsJSON(http.StatusOK, nil, nil)
	return nil
}
