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

// Insert Operations (with audit fields)

// Insert inserts with audit fields
func (t *DXTable) Insert(ctx context.Context, l *log.DXLog, data utils.JSON, returningFieldNames []string) (sql.Result, utils.JSON, error) {
	t.SetInsertAuditFields(nil, data)
	return t.DXRawTable.Insert(ctx, l, data, returningFieldNames)
}

// TxInsert inserts within a transaction with audit fields
func (t *DXTable) TxInsert(dtx *databases.DXDatabaseTx, data utils.JSON, returningFieldNames []string) (sql.Result, utils.JSON, error) {
	t.SetInsertAuditFields(nil, data)
	return t.DXRawTable.TxInsert(dtx, data, returningFieldNames)
}

// TxInsertWithAudit inserts within a transaction and records the caller as the
// auditing user. Use this from authenticated handlers that open their own Tx
// closure (where DoInsert/DoCreate aren't usable because they own the Tx).
func (t *DXTable) TxInsertWithAudit(aepr *api.DXAPIEndPointRequest, dtx *databases.DXDatabaseTx, data utils.JSON, returningFieldNames []string) (sql.Result, utils.JSON, error) {
	t.SetInsertAuditFields(aepr, data)
	return t.DXRawTable.TxInsert(dtx, data, returningFieldNames)
}

// InsertWithAudit is the non-transactional variant of TxInsertWithAudit.
func (t *DXTable) InsertWithAudit(aepr *api.DXAPIEndPointRequest, data utils.JSON, returningFieldNames []string) (sql.Result, utils.JSON, error) {
	t.SetInsertAuditFields(aepr, data)
	return t.DXRawTable.Insert(aepr.Context, &aepr.Log, data, returningFieldNames)
}

// DoInsert is an API helper with audit fields
func (t *DXTable) DoInsert(aepr *api.DXAPIEndPointRequest, data utils.JSON) (int64, error) {
	t.SetInsertAuditFields(aepr, data)
	return t.DXRawTable.doInsert(aepr, data)
}

// DoCreate inserts a row with audit fields and writes API response. A row the
// database refused for the client's reason is returned as ErrInsertRefused
// (409 for a duplicate key, 422 for a constraint violation), which the route
// handler answers with a sanitized body; any other error is returned as it is
// and answers a sanitized 500.
func (t *DXTable) DoCreate(aepr *api.DXAPIEndPointRequest, data utils.JSON) (int64, error) {
	t.SetInsertAuditFields(aepr, data)
	_, returningValues, err := t.DXRawTable.insertOfRequest(aepr.Context, &aepr.Log, data, []string{t.FieldNameForRowId, t.FieldNameForRowUid})
	if err != nil {
		return 0, insertError(t.GetFullTableName(), err)
	}
	newId, err := utilsJson.GetInt64(returningValues, t.FieldNameForRowId)
	if err != nil {
		return 0, err
	}
	newUid := ""
	if uid, ok := returningValues[t.FieldNameForRowUid].(string); ok {
		newUid = uid
	}
	aepr.WriteResponseAsJSON(http.StatusOK, nil, utilsJson.Encapsulate(t.ResponseEnvelopeObjectName, utils.JSON{
		t.FieldNameForRowUid: newUid,
	}))
	return newId, nil
}

// DoCreateReturnId inserts a row with audit fields and writes API response
// with id. A row the database refused for the client's reason is returned as
// ErrInsertRefused
// (409 for a duplicate key, 422 for a constraint violation), which the route
// handler answers with a sanitized body; any other error is returned as it is
// and answers a sanitized 500.
func (t *DXTable) DoCreateReturnId(aepr *api.DXAPIEndPointRequest, data utils.JSON) (int64, error) {
	t.SetInsertAuditFields(aepr, data)
	_, returningValues, err := t.DXRawTable.insertOfRequest(aepr.Context, &aepr.Log, data, []string{t.FieldNameForRowId, t.FieldNameForRowUid})
	if err != nil {
		return 0, insertError(t.GetFullTableName(), err)
	}
	newId, err := utilsJson.GetInt64(returningValues, t.FieldNameForRowId)
	if err != nil {
		return 0, err
	}
	aepr.WriteResponseAsJSON(http.StatusOK, nil, utilsJson.Encapsulate(t.ResponseEnvelopeObjectName, utils.JSON{
		t.FieldNameForRowId: newId,
	}))
	return newId, nil
}

// RequestCreate handles create API requests (reads parameters and inserts)
func (t *DXTable) RequestCreate(aepr *api.DXAPIEndPointRequest) error {
	data := utils.JSON{}
	for k, v := range aepr.ParameterValues {
		data[k] = v.Value
	}
	_, err := t.DoCreate(aepr, data)
	return err
}

// RequestCreate handles create API requests (reads parameters and inserts)
func (t *DXTable) RequestCreateReturnId(aepr *api.DXAPIEndPointRequest) error {
	data := utils.JSON{}
	for k, v := range aepr.ParameterValues {
		data[k] = v.Value
	}
	_, err := t.DoCreateReturnId(aepr, data)
	return err
}

// DoCreateReturnUid inserts a row with audit fields and writes API response
// with uid (not id). A row the database refused for the client's reason is
// returned as ErrInsertRefused
// (409 for a duplicate key, 422 for a constraint violation), which the route
// handler answers with a sanitized body; any other error is returned as it is
// and answers a sanitized 500.
func (t *DXTable) DoCreateReturnUid(aepr *api.DXAPIEndPointRequest, data utils.JSON) (string, error) {
	t.SetInsertAuditFields(aepr, data)
	_, returningValues, err := t.DXRawTable.insertOfRequest(aepr.Context, &aepr.Log, data, []string{t.FieldNameForRowUid})
	if err != nil {
		return "", insertError(t.GetFullTableName(), err)
	}
	newUid := ""
	if uid, ok := returningValues[t.FieldNameForRowUid].(string); ok {
		newUid = uid
	}
	aepr.WriteResponseAsJSON(http.StatusOK, nil, utilsJson.Encapsulate(t.ResponseEnvelopeObjectName, utils.JSON{
		t.FieldNameForRowUid: newUid,
	}))
	return newUid, nil
}

// RequestCreateReturnUid handles create API requests and returns uid in response
func (t *DXTable) RequestCreateReturnUid(aepr *api.DXAPIEndPointRequest) error {
	data := utils.JSON{}
	for k, v := range aepr.ParameterValues {
		data[k] = v.Value
	}
	_, err := t.DoCreateReturnUid(aepr, data)
	return err
}

// DoCreateReturnUidWithValidation inserts with unique field validation, audit fields, and returns uid
func (t *DXTable) DoCreateReturnUidWithValidation(aepr *api.DXAPIEndPointRequest, data utils.JSON) (string, error) {
	t.SetInsertAuditFields(aepr, data)

	err := t.EnsureDatabase()
	if err != nil {
		return "", err
	}

	newUid := ""
	txErr := t.Database.Tx(aepr.Context, &aepr.Log, sql.LevelReadCommitted, func(dtx *databases.DXDatabaseTx) error {
		err := t.TxCheckValidationUniqueFieldNameGroupsForInsert(dtx, data)
		if err != nil {
			return err
		}
		_, returningValues, err := t.DXRawTable.txInsertOfRequest(dtx, data, []string{t.FieldNameForRowUid})
		if err != nil {
			return err
		}
		if uid, ok := returningValues[t.FieldNameForRowUid].(string); ok {
			newUid = uid
		}
		return nil
	})
	if txErr != nil {
		return "", insertError(t.GetFullTableName(), txErr)
	}

	aepr.WriteResponseAsJSON(http.StatusOK, nil, utilsJson.Encapsulate(t.ResponseEnvelopeObjectName, utils.JSON{
		t.FieldNameForRowUid: newUid,
	}))
	return newUid, nil
}

// RequestCreateReturnUidWithValidation handles create API requests with unique field validation
func (t *DXTable) RequestCreateReturnUidWithValidation(aepr *api.DXAPIEndPointRequest) error {
	data := utils.JSON{}
	for k, v := range aepr.ParameterValues {
		data[k] = v.Value
	}
	_, err := t.DoCreateReturnUidWithValidation(aepr, data)
	return err
}

// DoCreateWithValidation inserts with unique field validation, audit fields, and returns uid
func (t *DXTable) DoCreateWithValidation(aepr *api.DXAPIEndPointRequest, data utils.JSON) (int64, error) {
	t.SetInsertAuditFields(aepr, data)

	err := t.EnsureDatabase()
	if err != nil {
		return 0, err
	}

	var newId int64
	var newUid string
	txErr := t.Database.Tx(aepr.Context, &aepr.Log, sql.LevelReadCommitted, func(dtx *databases.DXDatabaseTx) error {
		err := t.TxCheckValidationUniqueFieldNameGroupsForInsert(dtx, data)
		if err != nil {
			return err
		}
		_, returningValues, err := t.DXRawTable.txInsertOfRequest(dtx, data, []string{t.FieldNameForRowId, t.FieldNameForRowUid})
		if err != nil {
			return err
		}
		newId, err = utilsJson.GetInt64(returningValues, t.FieldNameForRowId)
		if err != nil {
			return err
		}
		if uid, ok := returningValues[t.FieldNameForRowUid].(string); ok {
			newUid = uid
		}
		return nil
	})
	if txErr != nil {
		return 0, insertError(t.GetFullTableName(), txErr)
	}

	aepr.WriteResponseAsJSON(http.StatusOK, nil, utilsJson.Encapsulate(t.ResponseEnvelopeObjectName, utils.JSON{
		t.FieldNameForRowUid: newUid,
	}))
	return newId, nil
}

// RequestCreateWithValidation handles create API requests with unique field validation (returns id)
func (t *DXTable) RequestCreateWithValidation(aepr *api.DXAPIEndPointRequest) error {
	data := utils.JSON{}
	for k, v := range aepr.ParameterValues {
		data[k] = v.Value
	}
	_, err := t.DoCreateWithValidation(aepr, data)
	return err
}
