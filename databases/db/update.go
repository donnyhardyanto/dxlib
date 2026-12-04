package db

import (
	"context"
	"database/sql"
	"strconv"
	"strings"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/jmoiron/sqlx"
)

// SQLPartUpdateSetFieldValues generates the SET clause for UPDATE statements
func SQLPartUpdateSetFieldValues(setFieldValues utils.JSON, driverName string) (s string) {
	return sqlPartUpdateSetFieldValues(setFieldValues, driverName, nil)
}

// sqlPartUpdateSetFieldValues is SQLPartUpdateSetFieldValues with the
// placeholder name of each column taken from paramNames when it is there.
func sqlPartUpdateSetFieldValues(setFieldValues utils.JSON, driverName string, paramNames map[string]string) (s string) {
	if len(setFieldValues) == 0 {
		return ""
	}

	var setParts []string
	for k, v := range setFieldValues {
		// Oracle: column quoted-uppercase (reserved-word-safe, matches the DDL);
		// the ":placeholder" keeps the ORIGINAL key (same rule as the WHERE builder).
		formattedKey := k
		switch driverName {
		case "oracle":
			formattedKey = DbDriverFormatIdentifier(driverName, k)
		default:
		}

		var setPart string
		if v == nil {
			setPart = formattedKey + "=NULL"
		} else {
			switch v := v.(type) {
			case SQLExpression:
				setPart = formattedKey + "=" + SQLExpressionForDriver(v, driverName)
			default:
				paramName := k
				if n, ok := paramNames[k]; ok {
					paramName = n
				}
				setPart = formattedKey + "=:" + paramName
			}
		}
		setParts = append(setParts, setPart)
	}

	return strings.Join(setParts, ", ")
}

// updateClausesAndParams builds the SET and WHERE clauses of an UPDATE and
// the parameters they bind, converted for the driver. SET and WHERE are bound
// by name, so a column in both would share one placeholder and one value: the
// SET placeholder of such a column gets a name of its own instead. Columns in
// only one of the two keep their own name, so the statement is unchanged for
// them.
func updateClausesAndParams(setFieldValues utils.JSON, whereAndFieldNameValues utils.JSON, driverName string) (setClause string, whereClause string, params utils.JSON, err error) {
	params = utils.JSON{}
	setParamNames := map[string]string{}
	for k, v := range setFieldValues {
		if _, ok := v.(SQLExpression); ok {
			continue
		}
		name := k
		if _, clash := whereAndFieldNameValues[name]; clash {
			name = k + "__set"
			for i := 2; ; i++ {
				_, inWhere := whereAndFieldNameValues[name]
				_, inSet := setFieldValues[name]
				if !inWhere && !inSet {
					break
				}
				name = k + "__set" + strconv.Itoa(i)
			}
		}
		setParamNames[k] = name
		convertedValue, convErr := DbDriverConvertValueTypeToDBCompatible(driverName, v)
		if convErr != nil {
			return "", "", nil, errors.Wrapf(convErr, "failed to convert SET field value: %s", k)
		}
		params[name] = convertedValue
	}
	for k, v := range whereAndFieldNameValues {
		if _, ok := v.(SQLExpression); ok {
			continue
		}
		convertedValue, convErr := DbDriverConvertValueTypeToDBCompatible(driverName, v)
		if convErr != nil {
			return "", "", nil, errors.Wrapf(convErr, "failed to convert WHERE field value: %s", k)
		}
		params[k] = convertedValue
	}
	if err := MergeSQLExpressionArguments(driverName, params, setFieldValues); err != nil {
		return "", "", nil, err
	}
	if err := MergeSQLExpressionArguments(driverName, params, whereAndFieldNameValues); err != nil {
		return "", "", nil, err
	}
	setClause = sqlPartUpdateSetFieldValues(setFieldValues, driverName, setParamNames)
	whereClause = SQLPartWhereAndFieldNameValues(whereAndFieldNameValues, driverName)
	return setClause, whereClause, params, nil
}

// Update executes an SQL UPDATE statement with support for returning values
//
// Parameters:
//   - db: Database connection
//   - tableName: Name of the table to update
//   - setFieldValues: Map of field names to new values
//   - whereAndFieldNameValues: Conditions for filtering which rows to update
//   - returningFieldNames: List of field names to return after update
//
// Returns:
//   - rowsAffected: Number of rows affected by the update
//   - returningFieldValues: Map of returned field names to their values (if requested)
//   - err: Any error that occurred during the operation
//
// Supports different returning clause implementations for:
//   - PostgreSQL/MariaDB: RETURNING clause
//   - SQL Server: OUTPUT INSERTED clause (the values after the update, as RETURNING gives them)
//   - Oracle: not implemented, an error
//
// An empty or nil whereAndFieldNameValues is refused before anything is sent,
// as Delete refuses it: an UPDATE without a WHERE clause would change every row
// of the table (BUG-141).
func Update(ctx context.Context, db *sqlx.DB, tableName string, setFieldNameValues utils.JSON, whereAndFieldNameValues utils.JSON, returningFieldNames []string) (result sql.Result, returningFieldValues []utils.JSON, err error) {
	defer func() {
		if err != nil {
			err = NewDBOperationErrorWithWhereAndSet("UPDATE", tableName, setFieldNameValues, whereAndFieldNameValues, err)
		} else {
			log.Log.Debugf("DB_UPDATE table=%s set=%s where=%s", tableName, formatJSONForLog(setFieldNameValues), formatJSONForLog(whereAndFieldNameValues))
		}
	}()
	// Basic input validation
	if db == nil {
		return nil, nil, errors.New("databases connection is nil")
	}
	if tableName == "" {
		return nil, nil, errors.New("table name cannot be empty")
	}
	if len(setFieldNameValues) == 0 {
		return nil, nil, errors.New("no fields to update")
	}
	// Like Delete: an UPDATE without a WHERE clause would change every row.
	if len(whereAndFieldNameValues) == 0 {
		return nil, nil, errors.New("UPDATE without WHERE clause is not allowed")
	}

	// Get the databases driver name
	driverName := base.NormalizeDriverName(strings.ToLower(db.DriverName()))
	dbType := base.StringToDXDatabaseType(driverName)

	// Validate table name
	// MariaDB virtual-schema: collapse schema.table to a single backtick id (no-op on other engines).
	tableName = QualifyTableNameForExec(dbType, tableName)
	if err := CheckIdentifier(dbType, tableName); err != nil {
		return nil, nil, errors.Wrap(err, "invalid table name")
	}

	// Validate SET field names. The key is the column even when the value is
	// a SQLExpression ("col = <expression>"), so it is checked either way.
	for fieldName := range setFieldNameValues {
		if err := CheckIdentifier(dbType, fieldName); err != nil {
			return nil, nil, errors.Wrapf(err, "invalid SET field name: %s", fieldName)
		}
	}

	// Validate WHERE field names
	for fieldName := range whereAndFieldNameValues {
		// Skip SQL expressions
		if _, ok := whereAndFieldNameValues[fieldName].(SQLExpression); ok {
			continue
		}

		if err := CheckIdentifier(dbType, fieldName); err != nil {
			return nil, nil, errors.Wrapf(err, "invalid WHERE field name: %s", fieldName)
		}
	}

	// Validate RETURNING field names
	for _, fieldName := range returningFieldNames {
		if err := CheckIdentifier(dbType, fieldName); err != nil {
			return nil, nil, errors.Wrapf(err, "invalid RETURNING field name: %s", fieldName)
		}
	}

	// Prepare SET and WHERE clauses
	setClause, whereClause, combinedParams, err := updateClausesAndParams(setFieldNameValues, whereAndFieldNameValues, driverName)
	if err != nil {
		return nil, nil, err
	}

	var effectiveWhere string
	if whereClause != "" {
		effectiveWhere = " WHERE " + whereClause
	}

	// Initialize result values
	returningFieldValues = []utils.JSON{}

	// Handle databases-specific UPDATE with RETURNING
	switch driverName {
	case "postgres", "mariadb":
		// PostgreSQL and MariaDB support RETURNING clause
		baseSQL := strings.Join([]string{
			"UPDATE",
			tableName,
			"SET",
			setClause,
			effectiveWhere,
		}, " ")

		if len(returningFieldNames) == 0 {
			// Simple update without returning
			result, err := Exec(ctx, db, baseSQL, combinedParams)
			if err != nil {
				return nil, nil, errors.Wrap(err, "error executing update")
			}
			return result, returningFieldValues, nil
		}

		// Update with RETURNING clause
		returningClause := strings.Join(returningFieldNames, ", ")
		sqlStatement := strings.Join([]string{
			baseSQL,
			"RETURNING",
			returningClause,
		}, " ")

		_, rows, err := QueryRows(ctx, db, nil, sqlStatement, combinedParams)
		if err != nil {
			return nil, nil, errors.Wrap(err, "error executing update with RETURNING clause")
		}

		return result, rows, nil

	case "sqlserver", "mssql":
		// SQL Server uses OUTPUT clause
		if len(returningFieldNames) == 0 {
			// Simple update without returning
			baseSQL := strings.Join([]string{
				"UPDATE",
				tableName,
				"SET",
				setClause,
				effectiveWhere,
			}, " ")
			result, err := Exec(ctx, db, baseSQL, combinedParams)
			if err != nil {
				return nil, nil, errors.Wrap(err, "error executing update")
			}
			return result, returningFieldValues, nil
		}

		// Build OUTPUT clause. INSERTED holds the row after the update, which is
		// what RETURNING gives on PostgreSQL and MariaDB; DELETED would give the
		// values before it (BUG-140).
		var outputFields []string
		for _, key := range returningFieldNames {
			outputFields = append(outputFields, "INSERTED."+key)
		}

		outputClause := strings.Join(outputFields, ", ")
		sqlStatement := strings.Join([]string{
			"UPDATE",
			tableName,
			"SET",
			setClause,
			"OUTPUT",
			outputClause,
			effectiveWhere,
		}, " ")

		_, rows, err := QueryRows(ctx, db, nil, sqlStatement, combinedParams)
		if err != nil {
			return nil, nil, errors.Wrap(err, "error executing update with OUTPUT clause")
		}

		return nil, rows, nil

	case "oracle":
		// Oracle uses RETURNING INTO syntax
		baseSQL := strings.Join([]string{
			"UPDATE",
			tableName,
			"SET",
			setClause,
			effectiveWhere,
		}, " ")

		if len(returningFieldNames) == 0 {
			// Simple update without returning
			result, err := Exec(ctx, db, baseSQL, combinedParams)
			if err != nil {
				return nil, nil, errors.Wrap(err, "error executing oracle update")
			}
			return result, returningFieldValues, nil
		}

		// For returning values in Oracle, use a specialized approach similar to the Insert function
		// This would require building RETURNING INTO parameters similar to the Insert function
		// For brevity, this implementation returns a not supported error
		return nil, nil, errors.New("Oracle RETURNING INTO for UPDATE not implemented in this version")

	default:
		// Unsupported databases type
		return nil, nil, errors.Errorf("unsupported databases driver: %s", driverName)
	}
}

// TxUpdate is Update inside a transaction: the same statements, the same
// OUTPUT INSERTED on SQL Server and the same refusal of an empty WHERE.
func TxUpdate(ctx context.Context, tx *sqlx.Tx, tableName string, setFieldValues utils.JSON, whereAndFieldNameValues utils.JSON, returningFieldNames []string) (result sql.Result, returningFieldValues []utils.JSON, err error) {
	defer func() {
		if err != nil {
			err = NewDBOperationErrorWithWhereAndSet("UPDATE", tableName, setFieldValues, whereAndFieldNameValues, err)
		} else {
			log.Log.Debugf("DB_UPDATE table=%s set=%s where=%s", tableName, formatJSONForLog(setFieldValues), formatJSONForLog(whereAndFieldNameValues))
		}
	}()

	// Basic input validation
	if tx == nil {
		return nil, nil, errors.New("databases transaction connection is nil")
	}
	if tableName == "" {
		return nil, nil, errors.New("table name cannot be empty")
	}
	if len(setFieldValues) == 0 {
		return nil, nil, errors.New("no fields to update")
	}
	// Like Delete: an UPDATE without a WHERE clause would change every row.
	if len(whereAndFieldNameValues) == 0 {
		return nil, nil, errors.New("UPDATE without WHERE clause is not allowed")
	}

	// Get the databases driver name
	driverName := base.NormalizeDriverName(strings.ToLower(tx.DriverName()))
	dbType := base.StringToDXDatabaseType(driverName)

	// Validate table name
	// MariaDB virtual-schema: collapse schema.table to a single backtick id (no-op on other engines).
	tableName = QualifyTableNameForExec(dbType, tableName)
	if err := CheckIdentifier(dbType, tableName); err != nil {
		return nil, nil, errors.Wrap(err, "invalid table name")
	}

	// Validate SET field names. The key is the column even when the value is
	// a SQLExpression ("col = <expression>"), so it is checked either way.
	for fieldName := range setFieldValues {
		if err := CheckIdentifier(dbType, fieldName); err != nil {
			return nil, nil, errors.Wrapf(err, "invalid SET field name: %s", fieldName)
		}
	}

	// Validate WHERE field names
	for fieldName := range whereAndFieldNameValues {
		// Skip SQL expressions
		if _, ok := whereAndFieldNameValues[fieldName].(SQLExpression); ok {
			continue
		}

		if err := CheckIdentifier(dbType, fieldName); err != nil {
			return nil, nil, errors.Wrapf(err, "invalid WHERE field name: %s", fieldName)
		}
	}

	// Validate RETURNING field names
	for _, fieldName := range returningFieldNames {
		if err := CheckIdentifier(dbType, fieldName); err != nil {
			return nil, nil, errors.Wrapf(err, "invalid RETURNING field name: %s", fieldName)
		}
	}

	// Prepare SET and WHERE clauses
	setClause, whereClause, combinedParams, err := updateClausesAndParams(setFieldValues, whereAndFieldNameValues, driverName)
	if err != nil {
		return nil, nil, err
	}

	var effectiveWhere string
	if whereClause != "" {
		effectiveWhere = " WHERE " + whereClause
	}

	// Initialize result values
	returningFieldValues = []utils.JSON{}

	// Handle databases-specific UPDATE with RETURNING
	switch driverName {
	case "postgres", "mariadb":
		// PostgreSQL and MariaDB support RETURNING clause
		baseSQL := strings.Join([]string{
			"UPDATE",
			tableName,
			"SET",
			setClause,
			effectiveWhere,
		}, " ")

		if len(returningFieldNames) == 0 {
			// Simple update without returning
			result, err := TxExec(ctx, tx, baseSQL, combinedParams)
			if err != nil {
				return nil, nil, errors.Wrap(err, "error executing update")
			}
			return result, returningFieldValues, nil
		}

		// Update with RETURNING clause
		returningClause := strings.Join(returningFieldNames, ", ")
		sqlStatement := strings.Join([]string{
			baseSQL,
			"RETURNING",
			returningClause,
		}, " ")

		_, rows, err := TxQueryRows(ctx, tx, nil, sqlStatement, combinedParams)
		if err != nil {
			return nil, nil, errors.Wrap(err, "error executing update with RETURNING clause")
		}

		return result, rows, nil

	case "sqlserver", "mssql":
		// SQL Server uses OUTPUT clause
		if len(returningFieldNames) == 0 {
			// Simple update without returning
			baseSQL := strings.Join([]string{
				"UPDATE",
				tableName,
				"SET",
				setClause,
				effectiveWhere,
			}, " ")
			result, err := TxExec(ctx, tx, baseSQL, combinedParams)
			if err != nil {
				return nil, nil, errors.Wrap(err, "error executing update")
			}
			return result, returningFieldValues, nil
		}

		// Build OUTPUT clause. INSERTED holds the row after the update, which is
		// what RETURNING gives on PostgreSQL and MariaDB; DELETED would give the
		// values before it (BUG-140).
		var outputFields []string
		for _, key := range returningFieldNames {
			outputFields = append(outputFields, "INSERTED."+key)
		}

		outputClause := strings.Join(outputFields, ", ")
		sqlStatement := strings.Join([]string{
			"UPDATE",
			tableName,
			"SET",
			setClause,
			"OUTPUT",
			outputClause,
			effectiveWhere,
		}, " ")

		_, rows, err := TxQueryRows(ctx, tx, nil, sqlStatement, combinedParams)
		if err != nil {
			return nil, nil, errors.Wrap(err, "error executing update with OUTPUT clause")
		}

		return result, rows, nil

	case "oracle":
		// Oracle uses RETURNING INTO syntax
		baseSQL := strings.Join([]string{
			"UPDATE",
			tableName,
			"SET",
			setClause,
			effectiveWhere,
		}, " ")

		if len(returningFieldNames) == 0 {
			// Simple update without returning
			result, err := TxExec(ctx, tx, baseSQL, combinedParams)
			if err != nil {
				return nil, nil, errors.Wrap(err, "error executing oracle update")
			}
			return result, returningFieldValues, nil
		}

		// For returning values in Oracle, use a specialized approach similar to the Insert function
		// This would require building RETURNING INTO parameters similar to the Insert function
		// For brevity, this implementation returns a not supported error
		return nil, nil, errors.New("Oracle RETURNING INTO for UPDATE not implemented in this version")

	default:
		// Unsupported databases type
		return nil, nil, errors.Errorf("unsupported databases driver: %s", driverName)
	}
}
