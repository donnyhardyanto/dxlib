package db

import (
	"fmt"
	"strings"

	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/internal/spanreason"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	mssql "github.com/microsoft/go-mssqldb"
	"github.com/sijms/go-ora/v2/network"
)

const dbOtelTextLeftOut = "its text is left out, it can hold a value"

// dbOtelDatabaseClosed is the text of an error that database/sql does not
// export.
const dbOtelDatabaseClosed = "sql: database is closed"

// dbOtelErrorText is the status text of the span of a failed call: the
// operation and the reason. The reason is the error code of the server, or a
// text of spanreason, or the Go type of the error. The text of a server is
// never in it, since a server quotes the value it refuses. The caller still
// gets the whole error.
func dbOtelErrorText(operation string, err error) string {
	return "database " + operation + ": " + dbOtelErrorReason(err)
}

func dbOtelErrorReason(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return dbOtelServerError("PostgreSQL error", pgErr.Code)
	}
	var mariaDBErr *mysql.MySQLError
	if errors.As(err, &mariaDBErr) {
		return dbOtelServerError(fmt.Sprintf("MariaDB error %d", mariaDBErr.Number), string(mariaDBErr.SQLState[:]))
	}
	var sqlServerErr mssql.Error
	if errors.As(err, &sqlServerErr) {
		return dbOtelServerError(fmt.Sprintf("SQL Server error %d", sqlServerErr.Number), "")
	}
	var oracleErr *network.OracleError
	if errors.As(err, &oracleErr) {
		return dbOtelServerError(fmt.Sprintf("Oracle error ORA-%05d", oracleErr.ErrCode), "")
	}
	if errors.Is(err, mysql.ErrInvalidConn) {
		return "MariaDB: " + mysql.ErrInvalidConn.Error()
	}
	if reason, ok := spanreason.Of(err); ok {
		return reason
	}
	cause := errors.Cause(err)
	if cause.Error() == dbOtelDatabaseClosed {
		return dbOtelDatabaseClosed
	}
	return fmt.Sprintf("error of type %T; %s", cause, dbOtelTextLeftOut)
}

// dbOtelServerError adds the SQLSTATE when it has the form of one: five
// digits and capital letters.
func dbOtelServerError(code, sqlState string) string {
	if len(sqlState) == 5 && strings.Trim(sqlState, "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ") == "" {
		code += ", SQLSTATE " + sqlState
	}
	return code + " (" + dbOtelTextLeftOut + ")"
}
