package databases

import (
	"context"
	"database/sql"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
)

func (d *DXDatabase) Insert(ctx context.Context, tableName string, setFieldValues utils.JSON, returningFieldNames []string) (result sql.Result, returningFieldValues utils.JSON, err error) {
	err = d.EnsureConnection()
	if err != nil {
		return nil, nil, err
	}

	for tryCount := 0; tryCount < 4; tryCount++ {
		result, returningFieldValues, err = db.Insert(ctx, d.Connection, tableName, setFieldValues, returningFieldNames)
		if err == nil {
			return result, returningFieldValues, nil
		}
		err = CheckDatabaseError(err)
		if err == nil {
			return nil, nil, err
		}
		if err.Error() != "ERROR_DB_NOT_CONNECTED" {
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
