package databases

import (
	"context"
	"database/sql"

	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
)

func (d *DXDatabase) Delete(ctx context.Context, tableName string, whereAndFieldNameValues utils.JSON, returningFieldNames []string) (result sql.Result, returningFieldValues []utils.JSON, err error) {
	err = d.EnsureConnection()
	if err != nil {
		return nil, nil, err
	}

	for tryCount := 0; tryCount < 4; tryCount++ {
		result, returningFieldValues, err = db.Delete(ctx, d.Connection, tableName, whereAndFieldNameValues, returningFieldNames)
		if err == nil {
			return result, returningFieldValues, nil
		}
		log.Log.Warnf("DELETE_ERROR:%s=%v", tableName, err.Error())
		if !db.IsConnectionError(err) {
			return nil, nil, err
		}
		// The reconnect has its own error: err keeps the statement's, which is
		// what the caller gets if every try fails.
		if rerr := d.CheckConnectionAndReconnect(); rerr != nil {
			log.Log.Warnf("RECONNECT_ERROR:%s", rerr.Error())
		}
	}
	return nil, nil, err
}

func (d *DXDatabase) SoftDelete(ctx context.Context, tableName string, whereAndFieldNameValues utils.JSON, returningFieldNames []string) (result sql.Result, returningFieldValues []utils.JSON, err error) {
	return d.Update(ctx, tableName, utils.JSON{
		"is_deleted": true,
	}, whereAndFieldNameValues, returningFieldNames)
}
