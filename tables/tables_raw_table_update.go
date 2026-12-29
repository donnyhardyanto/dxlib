package tables

import (
	"context"
	"database/sql"
	"net/http"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
	utilsJson "github.com/donnyhardyanto/dxlib/utils/json"
)

// Update updates rows matching where condition
func (t *DXRawTable) Update(ctx context.Context, l *log.DXLog, data utils.JSON, where utils.JSON, returningFieldNames []string) (sql.Result, []utils.JSON, error) {
	if err := t.EnsureDatabase(); err != nil {
		return nil, nil, err
	}
	return t.Database.Update(ctx, t.GetFullTableName(), data, where, returningFieldNames)
}

// TxUpdate updates within a transaction
func (t *DXRawTable) TxUpdate(dtx *databases.DXDatabaseTx, data utils.JSON, where utils.JSON, returningFieldNames []string) (sql.Result, []utils.JSON, error) {
	return dtx.Update(dtx.Ctx, t.GetFullTableName(), data, where, returningFieldNames)
}

// UpdateSimple is a simplified update that just takes data and where
func (t *DXRawTable) UpdateSimple(ctx context.Context, data utils.JSON, where utils.JSON) (sql.Result, error) {
	result, _, err := t.Update(ctx, nil, data, where, nil)
	return result, err
}

// TxUpdateSimple is a simplified transaction update (backward compatible)
func (t *DXRawTable) TxUpdateSimple(dtx *databases.DXDatabaseTx, data utils.JSON, where utils.JSON) (sql.Result, error) {
	result, _, err := t.TxUpdate(dtx, data, where, nil)
	return result, err
}

// UpdateById updates a single row by ID
func (t *DXRawTable) UpdateById(ctx context.Context, l *log.DXLog, id int64, data utils.JSON) (sql.Result, error) {
	result, _, err := t.Update(ctx, l, data, utils.JSON{t.FieldNameForRowId: id}, nil)
	return result, err
}

// TxUpdateById updates a single row by ID within a transaction
func (t *DXRawTable) TxUpdateById(dtx *databases.DXDatabaseTx, id int64, data utils.JSON) (sql.Result, error) {
	result, _, err := t.TxUpdate(dtx, data, utils.JSON{t.FieldNameForRowId: id}, nil)
	return result, err
}

// DoUpdate is an API helper that updates and writes response
func (t *DXRawTable) DoUpdate(aepr *api.DXAPIEndPointRequest, id int64, data utils.JSON) error {
	// A value for a built-in security field is dropped, as on every table
	// write with a request; a raw table writes no audit fields of its own.
	t.dropRequestBuiltInSecurityFields(aepr, data)
	_, row, err := t.ShouldGetById(aepr.Context, &aepr.Log, id)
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

	_, err = t.UpdateByIdAuto(aepr.Context, &aepr.Log, id, data)
	if err != nil {
		return insertError(t.GetFullTableName(), err)
	}

	// Re-fetch and return updated row
	_, updatedRow, err := t.ShouldGetById(aepr.Context, &aepr.Log, id)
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
func (t *DXRawTable) DoEdit(aepr *api.DXAPIEndPointRequest, id int64, data utils.JSON) error {
	return t.DoUpdate(aepr, id, data)
}

// RequestEdit handles edit by ID API requests
func (t *DXRawTable) RequestEdit(aepr *api.DXAPIEndPointRequest) error {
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

// DoUpdateWithValidation updates with unique field validation, merging current row data with new data for validation
func (t *DXRawTable) DoUpdateWithValidation(aepr *api.DXAPIEndPointRequest, id int64, data utils.JSON) error {
	// A value for a built-in security field is dropped, as on every table
	// write with a request; a raw table writes no audit fields of its own.
	t.dropRequestBuiltInSecurityFields(aepr, data)
	return t.doUpdateWithValidation(aepr, id, data, nil)
}

// doUpdateWithValidation is DoUpdateWithValidation without the drop. setAudit,
// when not nil, writes the audit fields into data after the nil values are
// removed and before the update, for DXTableAuditOnly.
func (t *DXRawTable) doUpdateWithValidation(aepr *api.DXAPIEndPointRequest, id int64, data utils.JSON, setAudit func(utils.JSON)) error {
	if data == nil {
		data = utils.JSON{}
	}
	_, row, err := t.ShouldGetById(aepr.Context, &aepr.Log, id)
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
	if setAudit != nil {
		setAudit(data)
	}

	err = t.EnsureDatabase()
	if err != nil {
		return err
	}

	txErr := t.Database.Tx(aepr.Context, &aepr.Log, sql.LevelReadCommitted, func(dtx *databases.DXDatabaseTx) error {
		// Merge current row with new data for validation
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

		return t.txUpdateOfRequest(dtx, id, data)
	})
	if txErr != nil {
		return insertError(t.GetFullTableName(), txErr)
	}

	// Re-fetch and return updated row
	_, updatedRow, err := t.ShouldGetById(aepr.Context, &aepr.Log, id)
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
func (t *DXRawTable) RequestEditWithValidation(aepr *api.DXAPIEndPointRequest) error {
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
func (t *DXRawTable) RequestEditByUidWithValidation(aepr *api.DXAPIEndPointRequest) error {
	_, uid, err := aepr.GetParameterValueAsString(t.FieldNameForRowUid)
	if err != nil {
		return err
	}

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
