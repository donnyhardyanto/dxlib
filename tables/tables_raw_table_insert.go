package tables

import (
	"context"
	"database/sql"
	"net/http"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
	utilsJson "github.com/donnyhardyanto/dxlib/utils/json"
)

// Insert inserts a new row and returns result
func (t *DXRawTable) Insert(ctx context.Context, l *log.DXLog, data utils.JSON, returningFieldNames []string) (sql.Result, utils.JSON, error) {
	if err := t.EnsureDatabase(); err != nil {
		return nil, nil, err
	}
	return t.Database.Insert(ctx, t.GetFullTableName(), data, returningFieldNames)
}

// TxInsert inserts within a transaction
func (t *DXRawTable) TxInsert(dtx *databases.DXDatabaseTx, data utils.JSON, returningFieldNames []string) (sql.Result, utils.JSON, error) {
	return dtx.Insert(dtx.Ctx, t.GetFullTableName(), data, returningFieldNames)
}

// InsertReturningId is a simplified insert that returns just the new ID (backward compatible)
func (t *DXRawTable) InsertReturningId(ctx context.Context, l *log.DXLog, data utils.JSON) (int64, error) {
	_, returningValues, err := t.Insert(ctx, l, data, []string{t.FieldNameForRowId})
	if err != nil {
		return 0, err
	}
	// Not a discarded error: Oracle returns a NUMBER row id as a decimal string,
	// and an empty string where the driver reported no value. Swallowing that
	// handed the caller id 0 with a nil error, so it went on to write child rows
	// against row 0 and failed somewhere unrelated.
	newId, err := utilsJson.GetInt64(returningValues, t.FieldNameForRowId)
	if err != nil {
		return 0, err
	}
	return newId, nil
}

// TxInsertReturningId is a simplified TxInsert that returns just the new ID (backward compatible)
func (t *DXRawTable) TxInsertReturningId(dtx *databases.DXDatabaseTx, data utils.JSON) (int64, error) {
	_, returningValues, err := t.TxInsert(dtx, data, []string{t.FieldNameForRowId})
	if err != nil {
		return 0, err
	}
	// Not a discarded error: Oracle returns a NUMBER row id as a decimal string,
	// and an empty string where the driver reported no value. Swallowing that
	// handed the caller id 0 with a nil error, so it went on to write child rows
	// against row 0 and failed somewhere unrelated.
	newId, err := utilsJson.GetInt64(returningValues, t.FieldNameForRowId)
	if err != nil {
		return 0, err
	}
	return newId, nil
}

// DoInsert is an API helper that inserts and writes response. A raw table
// writes no audit fields; a value data carries for a built-in security field
// (base.BuiltInSecurityFields) is dropped, as on every table write with a
// request.
func (t *DXRawTable) DoInsert(aepr *api.DXAPIEndPointRequest, data utils.JSON) (int64, error) {
	t.dropRequestBuiltInSecurityFields(aepr, data)
	return t.doInsert(aepr, data)
}

// doInsert is DoInsert without the drop, for DXTable and DXTableAuditOnly,
// whose audit setter has already dropped the request's values and written the
// library's own.
func (t *DXRawTable) doInsert(aepr *api.DXAPIEndPointRequest, data utils.JSON) (int64, error) {
	if err := t.EnsureDatabase(); err != nil {
		return 0, err
	}

	returningFields := []string{t.FieldNameForRowId}
	if t.FieldNameForRowUid != "" {
		returningFields = append(returningFields, t.FieldNameForRowUid)
	}

	_, returningValues, err := t.insertOfRequest(aepr.Context, &aepr.Log, data, returningFields)
	if err != nil {
		return 0, insertError(t.GetFullTableName(), err)
	}

	newId, err := utilsJson.GetInt64(returningValues, t.FieldNameForRowId)
	if err != nil {
		return 0, err
	}

	response := utils.JSON{}

	if t.FieldNameForRowUid != "" {
		if uid, ok := returningValues[t.FieldNameForRowUid].(string); ok {
			response[t.FieldNameForRowUid] = uid
		}
	}

	responseData := utilsJson.Encapsulate(t.ResponseEnvelopeObjectName, response)
	aepr.WriteResponseAsJSON(http.StatusOK, nil, responseData)

	return newId, nil
}

// writeInsertError answers a failed insert for DoCreate, which writes its own
// error response and returns nil. A duplicate key (409) or a foreign-key, check
// or not-null violation (422) is classified by insertError and answered as the
// route handler answers that domain error: the body names only the reason code,
// and the table, the driver message and (for a 422) the masked data go to the
// log at Warn. Everything else is the server's and answers the route handler's
// sanitized 500 with an error_log_ref, the full error logged at Error. The body
// never carries the insert error's text, which names the table, the columns,
// the constraint and the driver message.
func writeInsertError(aepr *api.DXAPIEndPointRequest, tableName string, err error) {
	var refused *ErrInsertRefused
	if errors.As(insertError(tableName, err), &refused) {
		aepr.WriteResponseAsDomainError(refused)
		return
	}
	aepr.WriteResponseAsInternalServerError("INSERT_ERROR", err)
}

// DoCreate inserts a row and writes API response (suppresses errors). A value
// for a built-in security field is dropped first, as in DoInsert.
func (t *DXRawTable) DoCreate(aepr *api.DXAPIEndPointRequest, data utils.JSON) (int64, error) {
	t.dropRequestBuiltInSecurityFields(aepr, data)
	returningFields := []string{t.FieldNameForRowId}
	if t.FieldNameForRowUid != "" {
		returningFields = append(returningFields, t.FieldNameForRowUid)
	}

	_, returningValues, err := t.insertOfRequest(aepr.Context, &aepr.Log, data, returningFields)
	if err != nil {
		writeInsertError(aepr, t.GetFullTableName(), err)
		return 0, nil
	}

	newId, err := utilsJson.GetInt64(returningValues, t.FieldNameForRowId)
	if err != nil {
		return 0, err
	}

	response := utils.JSON{}

	if t.FieldNameForRowUid != "" {
		if uid, ok := returningValues[t.FieldNameForRowUid].(string); ok {
			response[t.FieldNameForRowUid] = uid
		}
	}

	aepr.WriteResponseAsJSON(http.StatusOK, nil, utilsJson.Encapsulate(t.ResponseEnvelopeObjectName, response))
	return newId, nil
}

// RequestCreate handles create API requests (alias for backward compatibility)
func (t *DXRawTable) RequestCreate(aepr *api.DXAPIEndPointRequest) error {
	data := utils.JSON{}
	for k, v := range aepr.ParameterValues {
		data[k] = v.Value
	}
	_, err := t.DoCreate(aepr, data)
	return err
}

// DoCreateWithValidation inserts with unique field validation and writes API response
func (t *DXRawTable) DoCreateWithValidation(aepr *api.DXAPIEndPointRequest, data utils.JSON) (int64, error) {
	t.dropRequestBuiltInSecurityFields(aepr, data)
	return t.doCreateWithValidation(aepr, data)
}

// doCreateWithValidation is DoCreateWithValidation without the drop, for
// DXTableAuditOnly, whose audit setter has already run.
func (t *DXRawTable) doCreateWithValidation(aepr *api.DXAPIEndPointRequest, data utils.JSON) (int64, error) {
	err := t.EnsureDatabase()
	if err != nil {
		return 0, err
	}

	returningFields := []string{t.FieldNameForRowId}
	if t.FieldNameForRowUid != "" {
		returningFields = append(returningFields, t.FieldNameForRowUid)
	}

	var newId int64
	var response utils.JSON
	txErr := t.Database.Tx(aepr.Context, &aepr.Log, sql.LevelReadCommitted, func(dtx *databases.DXDatabaseTx) error {
		err := t.TxCheckValidationUniqueFieldNameGroupsForInsert(dtx, data)
		if err != nil {
			return err
		}
		_, returningValues, err := t.txInsertOfRequest(dtx, data, returningFields)
		if err != nil {
			return err
		}
		newId, err = utilsJson.GetInt64(returningValues, t.FieldNameForRowId)
		if err != nil {
			return err
		}
		response = utils.JSON{}
		if t.FieldNameForRowUid != "" {
			if uid, ok := returningValues[t.FieldNameForRowUid].(string); ok {
				response[t.FieldNameForRowUid] = uid
			}
		}
		return nil
	})
	if txErr != nil {
		return 0, insertError(t.GetFullTableName(), txErr)
	}

	aepr.WriteResponseAsJSON(http.StatusOK, nil, utilsJson.Encapsulate(t.ResponseEnvelopeObjectName, response))
	return newId, nil
}

// RequestCreateWithValidation handles create API requests with unique field validation
func (t *DXRawTable) RequestCreateWithValidation(aepr *api.DXAPIEndPointRequest) error {
	data := utils.JSON{}
	for k, v := range aepr.ParameterValues {
		data[k] = v.Value
	}
	_, err := t.DoCreateWithValidation(aepr, data)
	return err
}
