package query

import (
	"context"
	"database/sql"
	"strings"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db/query/builder"
	"github.com/donnyhardyanto/dxlib/databases/db/query/named"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/jmoiron/sqlx"
)

// buildDeleteSQL builds DELETE SQL and args from DeleteQueryBuilder.
func buildDeleteSQL(driverName string, qb *builder.DeleteQueryBuilder) (string, utils.JSON, error) {
	if qb.SourceName == "" {
		return "", nil, errors.New("QUERY_BUILDER_SOURCE_NAME_NOT_SET")
	}

	// Build WHERE clause
	whereClause, _, err := qb.BuildWhereClause()
	if err != nil {
		return "", nil, err
	}

	args := utils.JSON{}
	for k, v := range qb.Args {
		args[k] = v
	}

	// Build: DELETE FROM table WHERE cond
	query := "DELETE FROM" + " " + qb.SourceName

	if whereClause != "" {
		query += " WHERE " + whereClause
	}

	// Handle RETURNING/OUTPUT
	if len(qb.OutFields) > 0 {
		switch driverName {
		case "postgres", "mariadb":
			returningClause, err := qb.BuildReturningClause()
			if err != nil {
				return "", nil, err
			}
			query += " " + returningClause
		case "sqlserver", "mssql":
			outputClause, err := qb.BuildOutputClause()
			if err != nil {
				return "", nil, err
			}
			// SQL Server: DELETE FROM table OUTPUT DELETED.field WHERE ...
			// Need to insert OUTPUT between FROM table and WHERE
			whereIdx := strings.Index(query, " WHERE ")
			if whereIdx >= 0 {
				query = query[:whereIdx] + " " + outputClause + query[whereIdx:]
			} else {
				query += " " + outputClause
			}
		case "oracle":
			// Oracle RETURNING INTO is handled in the execution function, not in SQL build
		default:
			return "", nil, errors.Errorf("RETURNING_NOT_SUPPORTED_FOR_DRIVER:%s", driverName)
		}
	}

	return query, args, nil
}

// requireDeleteWhere refuses a builder with no WHERE condition, which would
// delete every row of the table, before any statement is sent, the Oracle
// pre-delete SELECT included (BUG-186).
func requireDeleteWhere(qb *builder.DeleteQueryBuilder) error {
	whereClause, _, err := qb.BuildWhereClause()
	if err != nil {
		return err
	}
	if whereClause == "" {
		return errors.Errorf("DELETE without WHERE clause is not allowed: table=%s", qb.SourceName)
	}
	return nil
}

// DeleteWithDeleteQueryBuilder2 executes a DELETE using DeleteQueryBuilder.
// If RETURNING fields are specified, returns the deleted rows.
// Otherwise, returns sql.Result info. A builder with no WHERE condition is
// refused before anything is sent.
func DeleteWithDeleteQueryBuilder2(ctx context.Context, db *sqlx.DB, qb *builder.DeleteQueryBuilder) (result sql.Result, returningRows []utils.JSON, err error) {
	if qb.Error != nil {
		return nil, nil, qb.Error
	}

	if err := requireDeleteWhere(qb); err != nil {
		return nil, nil, err
	}

	driverName := base.NormalizeDriverName(db.DriverName())

	// Oracle: two-step SELECT-then-DELETE for RETURNING support
	if driverName == "oracle" && len(qb.OutFields) > 0 {
		return oracleDeleteWithReturning(ctx, db, qb)
	}

	query, args, err := buildDeleteSQL(driverName, qb)
	if err != nil {
		return nil, nil, err
	}

	if len(qb.OutFields) > 0 {
		_, rows, err := named.NamedQueryRows2(ctx, db, query, args, nil)
		if err != nil {
			return nil, nil, errors.Wrapf(err, "DELETE_WITH_RETURNING_ERROR")
		}
		return nil, rows, nil
	}

	result, err = named.NamedExec2(ctx, db, query, args)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "DELETE_ERROR")
	}
	return result, nil, nil
}
