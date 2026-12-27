package db

import (
	"context"
	"database/sql"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/jmoiron/sqlx"
)

func RawExec(ctx context.Context, db *sqlx.DB, query string, arg []any) (result sql.Result, err error) {
	ctx, endOtel := DbOtelStartForDriver(ctx, db.DriverName(), "db.EXEC", query, 3)
	defer func() {
		var ra int64 = -1
		if result != nil {
			if n, raErr := result.RowsAffected(); raErr == nil {
				ra = n
			}
		}
		endOtel(err, ra)
	}()

	result, err = db.ExecContext(ctx, query, arg...)
	if err != nil {
		return nil, errors.Wrapf(err, "DB_EXEC_ERROR sql=%s", query)
	}

	log.Log.Debugf("DB_RAW_EXEC sql=%s", query)
	return result, nil
}

func RawTxExec(ctx context.Context, tx *sqlx.Tx, query string, arg []any) (result sql.Result, err error) {
	ctx, endOtel := DbOtelStartForDriver(ctx, tx.DriverName(), "db.TX_EXEC", query, 3)
	defer func() {
		var ra int64 = -1
		if result != nil {
			if n, raErr := result.RowsAffected(); raErr == nil {
				ra = n
			}
		}
		endOtel(err, ra)
	}()

	result, err = tx.ExecContext(ctx, query, arg...)
	if err != nil {
		return nil, errors.Wrapf(err, "DB_TX_EXEC_ERROR sql=%s", query)
	}

	log.Log.Debugf("DB_RAW_TX_EXEC sql=%s", query)
	return result, nil
}

func Exec(ctx context.Context, db *sqlx.DB, sqlStatement string, sqlArguments utils.JSON) (result sql.Result, err error) {
	var (
		modifiedSQL string
		args        []interface{}
	)

	dbt := base.StringToDXDatabaseType(db.DriverName())

	// Convert named parameters to positional (? placeholders) for the engines
	// that consume sqlx's output. Oracle is skipped deliberately: its branch
	// below re-derives from the ORIGINAL SQL because go-ora binds by name, so
	// running this could only ever fail -- and it does. A SQLExpression reaches
	// Oracle with its colons intact (they must not be doubled, since nothing
	// un-doubles them there), and sqlx reads ':30' inside a literal as a named
	// parameter it cannot find.
	if dbt != base.DXDatabaseTypeOracle {
		modifiedSQL, args, err = sqlx.Named(sqlStatement, sqlArguments)
		if err != nil {
			return nil, errors.Wrap(err, "failed to convert named parameters")
		}
	}

	// Then handle databases-specific parameter styles
	switch dbt {
	case base.DXDatabaseTypePostgreSQL:
		// PostgreSQL uses $1, $2, etc.
		modifiedSQL = db.Rebind(modifiedSQL)

	case base.DXDatabaseTypeOracle:
		// go-ora binds by :name — start from the ORIGINAL SQL (sqlx.Named above
		// rewrote :name to `?`), then rewrite each bind to a reserved-word-safe
		// ":p_<name>" paired with matching sql.Named args (ORA-01745 otherwise).
		modifiedSQL, args = OracleSafeBindNames(sqlStatement, sqlArguments)

	case base.DXDatabaseTypeMariaDB:
		// MariaDB uses ? placeholders
		// Convert to question mark format if needed for IN clauses
		modifiedSQL, args, err = sqlx.In(modifiedSQL, args...)
		if err != nil {
			return nil, errors.Wrap(err, "failed to convert to MariaDB parameter format")
		}
		modifiedSQL = db.Rebind(modifiedSQL)

	case base.DXDatabaseTypeSQLServer:
		// SQL Server uses @p1, @p2, etc.
		modifiedSQL = db.Rebind(modifiedSQL)

	default:
		return nil, errors.Errorf("unsupported databases driver: %s", db.DriverName())
	}

	// Call the RawExec function with the modified SQL and arguments
	return RawExec(ctx, db, modifiedSQL, args)
}

func TxExec(
	ctx context.Context,
	tx *sqlx.Tx,
	sqlStatement string,
	sqlArguments utils.JSON,
) (result sql.Result, err error) {
	var (
		modifiedSQL string
		args        []interface{}
	)

	dbt := base.StringToDXDatabaseType(tx.DriverName())

	// Convert named parameters to positional (? placeholders) for the engines
	// that consume sqlx's output. Oracle is skipped deliberately: its branch
	// below re-derives from the ORIGINAL SQL because go-ora binds by name, so
	// running this could only ever fail -- and it does. A SQLExpression reaches
	// Oracle with its colons intact (they must not be doubled, since nothing
	// un-doubles them there), and sqlx reads ':30' inside a literal as a named
	// parameter it cannot find.
	if dbt != base.DXDatabaseTypeOracle {
		modifiedSQL, args, err = sqlx.Named(sqlStatement, sqlArguments)
		if err != nil {
			return nil, errors.Wrap(err, "failed to convert named parameters")
		}
	}

	// Then handle databases-specific parameter styles
	switch dbt {
	case base.DXDatabaseTypePostgreSQL:
		// PostgreSQL uses $1, $2, etc.
		modifiedSQL = tx.Rebind(modifiedSQL)

	case base.DXDatabaseTypeOracle:
		// go-ora binds by :name — start from the ORIGINAL SQL (sqlx.Named above
		// rewrote :name to `?`), then rewrite each bind to a reserved-word-safe
		// ":p_<name>" paired with matching sql.Named args (ORA-01745 otherwise).
		modifiedSQL, args = OracleSafeBindNames(sqlStatement, sqlArguments)

	case base.DXDatabaseTypeMariaDB:
		// MariaDB uses ? placeholders
		// Convert to question mark format if needed for IN clauses
		modifiedSQL, args, err = sqlx.In(modifiedSQL, args...)
		if err != nil {
			return nil, errors.Wrap(err, "failed to convert to MariaDB parameter format")
		}
		modifiedSQL = tx.Rebind(modifiedSQL)

	case base.DXDatabaseTypeSQLServer:
		// SQL Server uses @p1, @p2, etc.
		modifiedSQL = tx.Rebind(modifiedSQL)

	default:
		return nil, errors.Errorf("unsupported databases driver: %s", tx.DriverName())
	}

	// Call the RawTxExec function with the modified SQL and arguments
	return RawTxExec(ctx, tx, modifiedSQL, args)
}
