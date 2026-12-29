package tables

import (
	"context"
	"database/sql"

	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
)

// The writes of the functions that answer a create, or an update with
// validation. Data with a value for a column of EncryptionColumnDefs is
// encrypted; any other data is written by the plain statement.

// hasValueToEncrypt reports whether data holds the data field of an encrypted
// column.
func (t *DXRawTable) hasValueToEncrypt(data utils.JSON) bool {
	for _, def := range t.EncryptionColumnDefs {
		if _, ok := data[def.DataFieldName]; ok {
			return true
		}
	}
	return false
}

func (t *DXRawTable) insertOfRequest(ctx context.Context, l *log.DXLog, data utils.JSON, returningFieldNames []string) (result sql.Result, returning utils.JSON, err error) {
	if !t.hasValueToEncrypt(data) {
		return t.Insert(ctx, l, data, returningFieldNames)
	}
	if err = t.EnsureDatabase(); err != nil {
		return nil, nil, err
	}
	err = t.Database.Tx(ctx, l, databases.LevelReadCommitted, func(dtx *databases.DXDatabaseTx) (err error) {
		result, returning, err = t.TxInsertAuto(dtx, data, returningFieldNames)
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	return result, returning, nil
}

func (t *DXRawTable) txInsertOfRequest(dtx *databases.DXDatabaseTx, data utils.JSON, returningFieldNames []string) (sql.Result, utils.JSON, error) {
	if !t.hasValueToEncrypt(data) {
		return t.TxInsert(dtx, data, returningFieldNames)
	}
	return t.TxInsertAuto(dtx, data, returningFieldNames)
}

func (t *DXRawTable) txUpdateOfRequest(dtx *databases.DXDatabaseTx, id int64, data utils.JSON) error {
	if !t.hasValueToEncrypt(data) {
		_, err := t.TxUpdateById(dtx, id, data)
		return err
	}
	_, _, err := t.TxUpdateAuto(dtx, data, utils.JSON{t.FieldNameForRowId: id}, nil)
	return err
}
