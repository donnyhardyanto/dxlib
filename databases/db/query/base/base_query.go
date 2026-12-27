package base

import (
	"context"

	databaseDb "github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/jmoiron/sqlx"
)

// BaseQueryRows2 executes a named query and returns all matching rows
// It supports both named parameters (map/struct) and positional parameters (slice)
// If fieldTypeMapping is provided, applies type conversion to the results
func BaseQueryRows2(ctx context.Context, db *sqlx.DB, query string, arg any, fieldTypeMapping databaseDb.DXDatabaseTableFieldTypeMapping) (rowsInfo *databaseDb.DXDatabaseTableRowsInfo, r []utils.JSON, err error) {
	ctx, endOtel := databaseDb.DbOtelStartForDriver(ctx, db.DriverName(), "db.SELECT", query, 3)
	defer func() { endOtel(err, int64(len(r))) }()

	r = []utils.JSON{}
	if arg == nil {
		arg = utils.JSON{}
	}

	// Check if arg is a slice (positional parameters) or map/struct (named parameters)
	var rows *sqlx.Rows
	switch v := arg.(type) {
	case []any:
		// Positional parameters - use QueryxContext
		if len(v) == 0 {
			rows, err = db.QueryxContext(ctx, query)
		} else {
			rows, err = db.QueryxContext(ctx, query, v...)
		}
	default:
		// Named parameters - use NamedQueryContext
		rows, err = sqlx.NamedQueryContext(ctx, db, query, arg)
	}
	if err != nil {
		return nil, nil, errors.Wrapf(err, "NAMED_QUERY_ROWS_ERROR:QUERY=%s", query)
	}
	defer func() {
		_ = rows.Close()
	}()

	rowsInfo = &databaseDb.DXDatabaseTableRowsInfo{}
	rowsInfo.Columns, err = rows.Columns()
	if err != nil {
		return nil, r, errors.Wrapf(err, "NAMED_QUERY_ROWS_COLUMNS_ERROR:QUERY=%s", query)
	}

	// Give every driver's values the same Go type. This has to happen here, in
	// the scan loop: the plan is keyed by the driver's own column names, and by
	// the time the DeformatKeys loop below runs the rows are closed and the
	// metadata is gone. nil on PostgreSQL and whenever no column needs work.
	normalizeRow := databaseDb.NewRowNormalizer(db.DriverName(), rows)

	for rows.Next() {
		rowJSON := make(utils.JSON)
		err = rows.MapScan(rowJSON)
		if err != nil {
			return nil, nil, errors.Wrapf(err, "NAMED_QUERY_ROWS_SCAN_ERROR:QUERY=%s", query)
		}
		if normalizeRow != nil {
			normalizeRow(rowJSON)
		}
		r = append(r, rowJSON)
	}
	if err = rows.Err(); err != nil {
		return nil, nil, errors.Wrapf(err, "NAMED_QUERY_ROWS_ITERATION_ERROR:QUERY=%s", query)
	}

	// Deformat keys (lowercase; case-folding engines like Oracle return UPPERCASE
	// column names) and apply field type conversion — unconditional, matching
	// RawQueryRows (DeformatKeys with a nil mapping only lowercases the keys).
	for i, row := range r {
		convertedRow, err := databaseDb.DeformatKeys(row, db.DriverName(), fieldTypeMapping)
		if err != nil {
			return nil, nil, errors.Wrapf(err, "FIELD_TYPE_CONVERSION_ERROR:QUERY=%s", query)
		}
		r[i] = convertedRow
	}

	return rowsInfo, r, nil
}

// BaseQueryRow2 executes a named query and returns a single row
func BaseQueryRow2(ctx context.Context, db *sqlx.DB, query string, arg any, fieldTypeMapping databaseDb.DXDatabaseTableFieldTypeMapping) (rowsInfo *databaseDb.DXDatabaseTableRowsInfo, r utils.JSON, err error) {
	rowsInfo, rows, err := BaseQueryRows2(ctx, db, query, arg, fieldTypeMapping)
	if err != nil {
		return rowsInfo, nil, err
	}
	if len(rows) == 0 {
		return rowsInfo, nil, nil
	}
	return rowsInfo, rows[0], nil
}
