package tables

import (
	"context"
	"database/sql"
	"net/http"
	"reflect"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
	utilsJson "github.com/donnyhardyanto/dxlib/utils/json"
)

// Update Operations (with audit fields)

// Update updates with audit fields
func (t *DXTable) Update(ctx context.Context, l *log.DXLog, data utils.JSON, where utils.JSON, returningFieldNames []string) (sql.Result, []utils.JSON, error) {
	t.SetUpdateAuditFields(nil, data)
	return t.DXRawTable.Update(ctx, l, data, where, returningFieldNames)
}

// TxUpdate updates within a transaction with audit fields
func (t *DXTable) TxUpdate(dtx *databases.DXDatabaseTx, data utils.JSON, where utils.JSON, returningFieldNames []string) (sql.Result, []utils.JSON, error) {
	t.SetUpdateAuditFields(nil, data)
	return t.DXRawTable.TxUpdate(dtx, data, where, returningFieldNames)
}

// UpdateById updates with audit fields
func (t *DXTable) UpdateById(ctx context.Context, l *log.DXLog, id int64, data utils.JSON) (sql.Result, error) {
	t.SetUpdateAuditFields(nil, data)
	return t.DXRawTable.UpdateById(ctx, l, id, data)
}

// TxUpdateById updates within a transaction with audit fields
func (t *DXTable) TxUpdateById(dtx *databases.DXDatabaseTx, id int64, data utils.JSON) (sql.Result, error) {
	t.SetUpdateAuditFields(nil, data)
	return t.DXRawTable.TxUpdateById(dtx, id, data)
}

// DoUpdate is an API helper with audit fields
func (t *DXTable) DoUpdate(aepr *api.DXAPIEndPointRequest, id int64, data utils.JSON) error {
	// RequestEdit passes the request's "new" object, nil when it is left out;
	// the audit fields are written into data.
	if data == nil {
		data = utils.JSON{}
	}
	_, row, err := t.GetByIdNotDeletedAuto(aepr.Context, &aepr.Log, id)
	if err != nil {
		return err
	}
	if row == nil {
		return aepr.WriteResponseAndNewErrorf(http.StatusNotFound, "", "RECORD_NOT_FOUND:%d", id)
	}

	for k, v := range data {
		if v == nil {
			delete(data, k)
		}
	}

	t.SetUpdateAuditFields(aepr, data)

	_, err = t.DXRawTable.UpdateByIdAuto(aepr.Context, &aepr.Log, id, data)
	if err != nil {
		return insertError(t.GetFullTableName(), err)
	}

	// Re-fetch and return the updated row
	_, updatedRow, err := t.ShouldGetByIdNotDeletedAuto(aepr.Context, &aepr.Log, id)
	if err != nil {
		return err
	}

	responseData := utilsJson.Encapsulate(t.ResponseEnvelopeObjectName, utils.JSON{
		t.ResultObjectName: updatedRow,
	})
	aepr.WriteResponseAsJSON(http.StatusOK, nil, responseData)
	return nil
}

// DoEdit is an alias for DoUpdate (backward compatibility)
func (t *DXTable) DoEdit(aepr *api.DXAPIEndPointRequest, id int64, data utils.JSON) error {
	return t.DoUpdate(aepr, id, data)
}

// RequestEdit handles edit by ID API requests (with is_deleted filter and audit fields)
func (t *DXTable) RequestEdit(aepr *api.DXAPIEndPointRequest) error {
	_, id, err := aepr.GetParameterValueAsInt64(t.FieldNameForRowId)
	if err != nil {
		return err
	}

	_, newKeyValues, err := aepr.GetParameterValueAsJSON("new")
	if err != nil {
		return err
	}

	// Remove nil values
	for k, v := range newKeyValues {
		if v == nil {
			delete(newKeyValues, k)
		}
	}

	return t.DoUpdate(aepr, id, newKeyValues)
}

// RequestEditByUid handles edit by UID API requests
func (t *DXTable) RequestEditByUid(aepr *api.DXAPIEndPointRequest) error {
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

	_, data, err := aepr.GetParameterValueAsJSON("new")
	if err != nil {
		return err
	}

	return t.DoEdit(aepr, id, data)
}

// rowIsDeleted says whether is_deleted of a row that was read says deleted. It
// is the one place that reads this value. PostgreSQL and SQL Server give a
// bool; MariaDB and Oracle, which have no boolean type, give a number, and each
// number but 0 is deleted, as the condition is_deleted = false of the reads has
// it. Any other value (NULL, a text, bytes) and a row without the column say
// nothing about the row: the error stops the caller, and names the type and not
// the value.
func rowIsDeleted(tableName string, row utils.JSON) (bool, error) {
	value, isThere := row[base.FieldNameIsDeleted]
	if !isThere {
		return false, errors.Errorf("ROW_HAS_NO_COLUMN:TABLE=%s:FIELD=%s", tableName, base.FieldNameIsDeleted)
	}
	switch v := reflect.ValueOf(value); v.Kind() {
	case reflect.Bool:
		return v.Bool(), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int() != 0, nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return v.Uint() != 0, nil
	case reflect.Float32, reflect.Float64:
		return v.Float() != 0, nil
	}
	return false, errors.Errorf("VALUE_IS_NOT_A_BOOL_OR_A_NUMBER:TABLE=%s:FIELD=%s:TYPE=%T", tableName, base.FieldNameIsDeleted, value)
}

// DoUpdateWithValidation updates with unique field validation, merging current row data with new data for validation
func (t *DXTable) DoUpdateWithValidation(aepr *api.DXAPIEndPointRequest, id int64, data utils.JSON) error {
	// RequestEdit passes the request's "new" object, nil when it is left out;
	// the audit fields are written into data.
	if data == nil {
		data = utils.JSON{}
	}
	_, row, err := t.DirectGetById(aepr.Context, &aepr.Log, id)
	if err != nil {
		return err
	}
	if row == nil {
		return aepr.WriteResponseAndNewErrorf(http.StatusNotFound, "", "RECORD_NOT_FOUND:%d", id)
	}
	// The read above leaves out a deleted row; this is the second check.
	isDeleted, err := rowIsDeleted(t.GetFullTableName(), row)
	if err != nil {
		return err
	}
	if isDeleted {
		return aepr.WriteResponseAndNewErrorf(http.StatusNotFound, "", "RECORD_NOT_FOUND:%d", id)
	}

	for k, v := range data {
		if v == nil {
			delete(data, k)
		}
	}

	t.SetUpdateAuditFields(aepr, data)

	err = t.EnsureDatabase()
	if err != nil {
		return err
	}

	txErr := t.Database.Tx(aepr.Context, &aepr.Log, sql.LevelReadCommitted, func(dtx *databases.DXDatabaseTx) error {
		// Merge the current row with new data for validation
		mergedData := utils.JSON{}
		for k, v := range row {
			mergedData[k] = v
		}
		for k, v := range data {
			mergedData[k] = v
		}

		err := t.TxCheckValidationUniqueFieldNameGroupsForUpdate(dtx, id, mergedData)
		if err != nil {
			return err
		}

		return t.DXRawTable.txUpdateOfRequest(dtx, id, data)
	})
	if txErr != nil {
		return insertError(t.GetFullTableName(), txErr)
	}

	// Re-fetch and return the updated row, from the view: the table can hold
	// columns that a caller must not see.
	_, updatedRow, err := t.DXRawTable.ShouldGetById(aepr.Context, &aepr.Log, id)
	if err != nil {
		return err
	}

	responseData := utilsJson.Encapsulate(t.ResponseEnvelopeObjectName, utils.JSON{
		t.ResultObjectName: updatedRow,
	})
	aepr.WriteResponseAsJSON(http.StatusOK, nil, responseData)
	return nil
}

// RequestEditWithValidation handles edit by ID API requests with unique field validation
func (t *DXTable) RequestEditWithValidation(aepr *api.DXAPIEndPointRequest) error {
	_, id, err := aepr.GetParameterValueAsInt64(t.FieldNameForRowId)
	if err != nil {
		return err
	}

	_, newKeyValues, err := aepr.GetParameterValueAsJSON("new")
	if err != nil {
		return err
	}

	for k, v := range newKeyValues {
		if v == nil {
			delete(newKeyValues, k)
		}
	}

	return t.DoUpdateWithValidation(aepr, id, newKeyValues)
}

// RequestEditByUidWithValidation handles edit by UID API requests with unique field validation
func (t *DXTable) RequestEditByUidWithValidation(aepr *api.DXAPIEndPointRequest) error {
	_, uid, err := aepr.GetParameterValueAsString(t.FieldNameForRowUid)
	if err != nil {
		return err
	}

	// Use Direct to just get the id
	_, row, err := t.DirectGetByUid(aepr.Context, &aepr.Log, uid)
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

	_, data, err := aepr.GetParameterValueAsJSON("new")
	if err != nil {
		return err
	}

	return t.DoUpdateWithValidation(aepr, id, data)
}
