package databases

import (
	"context"
	"database/sql"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/utils"
)

func (dtx *DXDatabaseTx) TxDelete(ctx context.Context, tableName string, whereAndFieldNameValues utils.JSON, returningFieldNames []string) (result sql.Result, returningFieldValues []utils.JSON, err error) {
	// The result and the error go back as db.TxDelete gave them. The check
	// here was inverted: a delete that succeeded came back with a nil result,
	// and one that failed came back with no error.
	return db.TxDelete(ctx, dtx.Tx, tableName, whereAndFieldNameValues, returningFieldNames)
}

func (dtx *DXDatabaseTx) TxSoftDelete(ctx context.Context, tableName string, whereAndFieldNameValues utils.JSON, returningFieldNames []string) (result sql.Result, returningFieldValues []utils.JSON, err error) {
	return dtx.Update(ctx, tableName, utils.JSON{
		"is_deleted": true,
	}, whereAndFieldNameValues, returningFieldNames)
}
