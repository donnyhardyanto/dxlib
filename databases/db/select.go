package db

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/jmoiron/sqlx"
)

// FieldsOrderBy is a map that defines ordering directions for fields
// The key is the field name, and the value is the direction ("ASC" or "DESC")

// SQLPartFieldNames formats field names for use in a SELECT clause
//
// Parameters:
//   - fieldNames: Array of fields to include in the SELECT clause
//   - driverName: Database driver name for proper identifier formatting
//
// Returns:
//   - Properly formatted field list for the SELECT statement
//
// If fieldNames is nil, returns "*" to select all fields
// Otherwise, joins the field names with commas after formatting each identifier
// according to databases-specific rules
func SQLPartFieldNames(fieldNames []string, driverName string) (s string) {
	showFieldNames := ""
	if fieldNames == nil {
		return "*"
	}
	for _, v := range fieldNames {
		if showFieldNames != "" {
			showFieldNames = showFieldNames + ", "
		}
		showFieldNames = showFieldNames + DbDriverFormatIdentifier(driverName, v)
	}
	return showFieldNames
}

// SQLPartOrderByFieldNameDirections generates ORDER BY clause for different databases types
//
// Parameters:
//   - orderByKeyValues: Map of field names to sort directions
//   - driverName: Database driver name for proper identifier formatting
//
// Returns:
//   - Properly formatted ORDER BY clause string (without the "ORDER BY" keyword)
//   - Error if formatting fails for any field
//
// The function formats each field and direction according to databases-specific rules
// and joins them with commas
func SQLPartOrderByFieldNameDirections(orderByKeyValues map[string]string, driverName string) (string, error) {
	if len(orderByKeyValues) == 0 {
		return "", nil
	}

	var orderParts []string

	for fieldName, direction := range orderByKeyValues {
		formattedPart, err := DbDriverFormatOrderByFieldName(driverName, fieldName, direction)
		if err != nil {
			return "", errors.Errorf("error formatting ORDER BY for fieldName %s: %+v", fieldName, err)
		}
		orderParts = append(orderParts, formattedPart)
	}

	return strings.Join(orderParts, ", "), nil
}

// SQLPartConstructSelect creates a SELECT query with support for all major SQL features
//
// Parameters:
//   - driverName: Database driver name
//   - tableName: The table name or subquery to select from
//   - fieldNames: OutFields to select (use []string{"*"} for all fields)
//   - whereAndFieldNameValues: Conditions for filtering results
//   - joinSQLPart: Optional JOIN clause
//   - orderByFieldNameDirections: Optional ORDER BY specifications
//   - limit: Maximum number of rows to return
//   - offset: Number of rows to skip before returning results
//   - forUpdatePart: Whether to lock rows with FOR UPDATE
//   - groupByFields: OutFields to group by
//   - havingClause: Optional HAVING clause for filtering grouped results
//   - withCTE: Optional Common Table Expression (WITH clause)
//
// Returns:
//   - The complete SQL query string
//   - Any error that occurred during query construction
//
// This function builds a complete SQL query by combining all the provided parts
// in the correct order according to SQL syntax rules. It handles various databases-specific
// formatting requirements.
func SQLPartConstructSelect(driverName string, tableName string, fieldNames []string,
	whereAndFieldNameValues utils.JSON, joinSQLPart any,
	orderByFieldNameDirections DXDatabaseTableFieldsOrderBy, limit any, offset any, forUpdatePart any,
	groupByFields []string, havingClause utils.JSON, withCTE string) (s string, err error) {

	// Common parts preparation
	f := SQLPartFieldNames(fieldNames, driverName)
	w := SQLPartWhereAndFieldNameValues(whereAndFieldNameValues, driverName)
	effectiveWhere := ""
	if w != "" {
		effectiveWhere = " where " + w
	}

	j := ""
	if joinSQLPart != nil {
		joinText, ok := joinSQLPart.(string)
		if !ok {
			return "", errors.Errorf("JOIN_TYPE_NOT_SUPPORTED:%T; allowed: nil or a string", joinSQLPart)
		}
		j = " " + joinText
	}

	o, err := SQLPartOrderByFieldNameDirections(orderByFieldNameDirections, driverName)
	if err != nil {
		return "", err
	}
	effectiveOrderBy := ""
	if o != "" {
		effectiveOrderBy = " order by " + o
	}

	// Handle WITH clause (Common Table Expressions) if provided
	effectiveWith := ""
	if withCTE != "" {
		effectiveWith = "with " + withCTE + " "
	}

	// Handle GROUP BY if provided
	effectiveGroupBy := ""
	if groupByFields != nil && len(groupByFields) > 0 {
		groupByColumns := make([]string, len(groupByFields))
		for i, field := range groupByFields {
			groupByColumns[i] = DbDriverFormatIdentifier(driverName, field)
		}
		effectiveGroupBy = " group by " + strings.Join(groupByColumns, ", ")
	}

	// Handle HAVING clause if provided
	// HAVING binds under names of its own: a column in both WHERE and HAVING
	// would otherwise share one value.
	havingClauseAsString := sqlPartWhereAndFieldNameValues(havingClause, driverName, havingParamPrefix)

	effectiveHaving := ""
	if havingClauseAsString != "" && effectiveGroupBy != "" {
		effectiveHaving = " having " + havingClauseAsString
	}

	// Convert limit to int64 if provided
	var limitAsInt64 int64
	if limit != nil {
		switch v := limit.(type) {
		case int:
			limitAsInt64 = int64(v)
		case int16:
			limitAsInt64 = int64(v)
		case int32:
			limitAsInt64 = int64(v)
		case int64:
			limitAsInt64 = v
		default:
			return "", errors.New("SHOULD_NOT_HAPPEN:CANT_CONVERT_LIMIT_TO_INT64")
		}
	}

	// Convert offset to int64, defaulting to 0 if not provided
	var offsetAsInt64 int64 = 0 // Default to 0
	if offset != nil {
		switch v := offset.(type) {
		case int:
			offsetAsInt64 = int64(v)
		case int16:
			offsetAsInt64 = int64(v)
		case int32:
			offsetAsInt64 = int64(v)
		case int64:
			offsetAsInt64 = v
		default:
			return "", errors.New("SHOULD_NOT_HAPPEN:CANT_CONVERT_OFFSET_TO_INT64")
		}
	}

	// Handle FOR UPDATE (row locking) — engine-specific.
	//   PostgreSQL / MariaDB / Oracle: a trailing "FOR UPDATE" clause.
	//   SQL Server: "FOR UPDATE" is allowed only inside a DECLARE CURSOR, so a
	//     plain SELECT ... FOR UPDATE is a syntax error. The equivalent is a table
	//     locking HINT, "WITH (UPDLOCK, ROWLOCK)", placed right after the table
	//     name (it locks that table's rows for the transaction, same intent).
	u := ""             // trailing clause (PG/MariaDB/Oracle)
	forUpdateHint := "" // table hint after the table name (SQL Server)
	lockRows, err := locksRows(forUpdatePart)
	if err != nil {
		return "", err
	}
	if lockRows {
		if driverName == "sqlserver" {
			forUpdateHint = " WITH (UPDLOCK, ROWLOCK)"
		} else {
			u = " for update"
		}
	}

	// Oracle cannot combine FOR UPDATE with OFFSET/FETCH (the engine wraps them
	// into an inline view -> ORA-02014). A row LIMIT under lock is expressed with
	// the ROWNUM predicate instead — but ROWNUM filters BEFORE the final ORDER BY
	// sort, so LIMIT+ORDER BY+FOR UPDATE would silently lock arbitrary rows, not
	// the first N: that combination and a non-zero OFFSET under lock are rejected
	// loudly (a "claim oldest N" query needs a hand-written nested claim like the
	// relay's outboxClaimSQL). Un-ordered LIMIT under lock (e.g. a unique-key
	// SelectOne with limit 1) is safe.
	if driverName == "oracle" && lockRows {
		if offsetAsInt64 > 0 {
			return "", errors.New("oracle: OFFSET with FOR UPDATE is not supported")
		}
		if limit != nil && limitAsInt64 > 0 {
			if len(orderByFieldNameDirections) > 0 {
				return "", errors.New("oracle: LIMIT with ORDER BY under FOR UPDATE is not supported (ROWNUM filters before the sort; write a nested claim query instead)")
			}
			rowLimit := "rownum <= " + strconv.FormatInt(limitAsInt64, 10)
			if effectiveWhere == "" {
				effectiveWhere = " where " + rowLimit
			} else {
				effectiveWhere += " and " + rowLimit
			}
		}
		limit = nil // suppress the OFFSET/FETCH clause below (zero offset emits nothing)
	}

	// Generate databases-specific limit and offset clauses
	effectiveLimitOffsetClause, additionalOrderBy, err := DBDriverGenerateLimitOffsetClause(driverName, limitAsInt64, offsetAsInt64, limit != nil, effectiveOrderBy, orderByFieldNameDirections)
	if err != nil {
		return "", err
	}

	// Use the additionalOrderBy if it was modified in generateLimitOffsetClause
	if additionalOrderBy != "" {
		effectiveOrderBy = additionalOrderBy
	}

	// Generate the final SQL. forUpdateHint (SQL Server) sits right after the table
	// name; u (the trailing FOR UPDATE, other engines) goes at the very end.
	s = effectiveWith + "select " + f + " from " + tableName + forUpdateHint + j + effectiveWhere +
		effectiveGroupBy + effectiveHaving + effectiveOrderBy + effectiveLimitOffsetClause + u

	return s, nil
}

// locksRows reads a forUpdatePart: nil, false and "" take no lock, true and the
// text "FOR UPDATE" lock the rows. Any other value is refused, since a caller
// that asks for a lock must not go on without one.
func locksRows(forUpdatePart any) (bool, error) {
	switch v := forUpdatePart.(type) {
	case nil:
		return false, nil
	case bool:
		return v, nil
	case string:
		if v == "" {
			return false, nil
		}
		if strings.EqualFold(strings.Join(strings.Fields(v), " "), "for update") {
			return true, nil
		}
	}
	return false, errors.Errorf("FOR_UPDATE_NOT_SUPPORTED:%#v; allowed: nil, false, true or the text \"FOR UPDATE\"", forUpdatePart)
}

// BaseSelect is the foundational function for executing SQL SELECT queries.
// It supports all major SQL features including GROUP BY, HAVING, and Common Table Expressions (CTE).
//
// Parameters:
//   - db: The databases connection
//   - fieldTypeMapping: Type conversion mapping for fields
//   - tableName: The table name or subquery to select from
//   - fieldNames: OutFields to select (use []string{"*"} for all fields)
//   - whereAndFieldNameValues: Conditions for filtering results (nil for no conditions)
//   - joinSQLPart: Optional JOIN clause (nil for no joins)
//   - orderByFieldNameDirections: Optional ORDER BY specifications (nil for no ordering)
//   - limit: Maximum number of rows to return (nil for no limit)
//   - offset: Number of rows to skip before returning results (nil for no offset)
//   - forUpdatePart: Whether to lock rows with FOR UPDATE: true or the text "FOR UPDATE" (nil, false or "" for no locking)
//   - groupByFields: OutFields to group by (nil for no grouping)
//   - havingClause: Optional HAVING clause for filtering grouped results (empty string for none)
//   - withCTE: Optional Common Table Expression (WITH clause) (empty string for none)
//
// Returns:
//   - rowsInfo: Information about the returned columns
//   - r: The query results as a slice of JSON objects
//   - err: Any error that occurred during query execution
//
// Examples:
//
//	// Simple select
//	rows, err := BaseSelect(db, mapping, "users", []string{"id", "name"}, nil, nil, nil, nil, nil, nil, nil, "", "")
//	// Generates: SELECT id, name FROM users
//
//	// Select with GROUP BY and HAVING
//	rows, err := BaseSelect(db, mapping, "orders", []string{"customer_id", "COUNT(*) as order_count"},
//	  nil, nil, nil, nil, nil, nil, []string{"customer_id"}, "COUNT(*) > 5", "")
//	// Generates: SELECT customer_id, COUNT(*) as order_count FROM orders GROUP BY customer_id HAVING COUNT(*) > 5
//
//	// Select with CTE
//	cte := "recent_orders AS (SELECT * FROM orders WHERE order_date > '2023-01-01')"
//	rows, err := BaseSelect(db, mapping, "recent_orders", []string{"*"}, nil, nil, nil, nil, nil, nil, nil, "", cte)
//	// Generates: WITH recent_orders AS (SELECT * FROM orders WHERE order_date > '2023-01-01') SELECT * FROM recent_orders
func BaseSelect(ctx context.Context, db *sqlx.DB, tableName string, fieldTypeMapping DXDatabaseTableFieldTypeMapping,
	fieldNames []string, whereAndFieldNameValues utils.JSON, joinSQLPart any,
	groupByFields []string, havingClause utils.JSON, orderByFieldNameDirections DXDatabaseTableFieldsOrderBy, limit any, offset any, forUpdatePart any,
	withCTE string) (rowsInfo *DXDatabaseTableRowsInfo, r []utils.JSON, err error) {
	return baseSelect(ctx, db, tableName, fieldTypeMapping, fieldNames, whereAndFieldNameValues, joinSQLPart,
		groupByFields, havingClause, orderByFieldNameDirections, limit, offset, forUpdatePart, withCTE, false)
}

// havingParamPrefix names the HAVING clause's parameters apart from WHERE's.
const havingParamPrefix = "having__"

// integerLiteral is a select-list entry such as the "1" Count selects per group.
var integerLiteral = regexp.MustCompile(`^[0-9]+$`)

// baseSelect is BaseSelect. sourceIsSubquery marks tableName as a wrapped
// subquery Count built from its caller's SQL: it is not a table name, so it is
// neither qualified nor checked as one.
func baseSelect(ctx context.Context, db *sqlx.DB, tableName string, fieldTypeMapping DXDatabaseTableFieldTypeMapping,
	fieldNames []string, whereAndFieldNameValues utils.JSON, joinSQLPart any,
	groupByFields []string, havingClause utils.JSON, orderByFieldNameDirections DXDatabaseTableFieldsOrderBy, limit any, offset any, forUpdatePart any,
	withCTE string, sourceIsSubquery bool) (rowsInfo *DXDatabaseTableRowsInfo, r []utils.JSON, err error) {

	if fieldNames == nil {
		fieldNames = []string{"*"}
	}
	if whereAndFieldNameValues == nil {
		whereAndFieldNameValues = utils.JSON{}
	}

	driverName := base.NormalizeDriverName(db.DriverName())

	dbType := base.StringToDXDatabaseType(driverName)

	// Validate table name
	// MariaDB virtual-schema: collapse schema.table to a single backtick id (no-op on other engines).
	if !sourceIsSubquery {
		tableName = QualifyTableNameForExec(dbType, tableName)
		if err := CheckIdentifier(dbType, tableName); err != nil {
			return nil, nil, errors.Wrap(err, "invalid table name")
		}
	}

	// Validate field names (except for "*" which is handled specially)
	for _, fieldName := range fieldNames {
		if fieldName != "*" {
			// Skip validation for expressions (functions, etc.)
			if strings.Contains(fieldName, "(") || strings.Contains(fieldName, " ") || integerLiteral.MatchString(fieldName) {
				continue
			}
			if err := CheckIdentifier(dbType, fieldName); err != nil {
				return nil, nil, errors.Wrapf(err, "invalid field name: %s", fieldName)
			}
		}
	}

	// Validate WHERE field names
	for fieldName := range whereAndFieldNameValues {
		if _, ok := whereAndFieldNameValues[fieldName].(SQLExpression); ok {
			continue
		}
		if err := CheckIdentifier(dbType, fieldName); err != nil {
			return nil, nil, errors.Wrapf(err, "invalid WHERE field name: %s", fieldName)
		}
	}

	// Validate HAVING field names (written into the statement like WHERE's)
	for fieldName, v := range havingClause {
		if _, ok := v.(SQLExpression); ok {
			continue
		}
		if err := CheckIdentifier(dbType, fieldName); err != nil {
			return nil, nil, errors.Wrapf(err, "invalid HAVING field name: %s", fieldName)
		}
	}

	// Validate ORDER BY field names
	for fieldName := range orderByFieldNameDirections {
		if err := CheckIdentifier(dbType, fieldName); err != nil {
			return nil, nil, errors.Wrapf(err, "invalid ORDER BY field name: %s", fieldName)
		}
	}

	// Validate GROUP BY field names
	if groupByFields != nil {
		for _, fieldName := range groupByFields {
			if err := CheckIdentifier(dbType, fieldName); err != nil {
				return nil, nil, errors.Wrapf(err, "invalid GROUP BY field name: %s", fieldName)
			}
		}
	}

	s, err := SQLPartConstructSelect(driverName, tableName, fieldNames, whereAndFieldNameValues,
		joinSQLPart, orderByFieldNameDirections, limit, offset, forUpdatePart,
		groupByFields, havingClause, withCTE)
	if err != nil {
		return nil, nil, err
	}

	wKV, err := DBDriverExcludeSQLExpressionFromWhereKeyValues(driverName, whereAndFieldNameValues)
	if err != nil {
		return nil, nil, err
	}
	// SQLPartConstructSelect writes HAVING only after a GROUP BY.
	if len(groupByFields) > 0 && len(havingClause) > 0 {
		hKV, err := DBDriverExcludeSQLExpressionFromWhereKeyValues(driverName, havingClause)
		if err != nil {
			return nil, nil, err
		}
		for k, v := range hKV {
			wKV[havingParamPrefix+k] = v
		}
		if err := MergeSQLExpressionArguments(driverName, wKV, havingClause); err != nil {
			return nil, nil, err
		}
	}
	if err := MergeSQLExpressionArguments(driverName, wKV, whereAndFieldNameValues); err != nil {
		return nil, nil, err
	}

	rowsInfo, r, err = QueryRows(ctx, db, fieldTypeMapping, s, wKV)
	if err != nil {
		// err holds the statement; the values are masked as those of an UPDATE.
		return nil, nil, NewDBOperationErrorWithWhere("SELECT", tableName, wKV, err)
	}
	return rowsInfo, r, err
}

// BaseTxSelect is the transaction version of BaseSelect for executing SQL SELECT queries within a transaction.
// It supports all major SQL features including GROUP BY, HAVING, and Common Table Expressions (CTE).
//
// Parameters:
//   - tx: The databases transaction
//   - fieldTypeMapping: Type conversion mapping for fields
//   - tableName: The table name or subquery to select from
//   - fieldNames: OutFields to select (use []string{"*"} for all fields)
//   - whereAndFieldNameValues: Conditions for filtering results (nil for no conditions)
//   - joinSQLPart: Optional JOIN clause (nil for no joins)
//   - orderByFieldNameDirections: Optional ORDER BY specifications (nil for no ordering)
//   - limit: Maximum number of rows to return (nil for no limit)
//   - offset: Number of rows to skip before returning results (nil for no offset)
//   - forUpdatePart: Whether to lock rows with FOR UPDATE: true or the text "FOR UPDATE" (nil, false or "" for no locking)
//   - groupByFields: OutFields to group by (nil for no grouping)
//   - havingClause: Optional HAVING clause for filtering grouped results (empty string for none)
//   - withCTE: Optional Common Table Expression (WITH clause) (empty string for none)
//
// Returns:
//   - rowsInfo: Information about the returned columns
//   - r: The query results as a slice of JSON objects
//   - err: Any error that occurred during query execution
//
// This function is similar to BaseSelect but operates within a transaction context,
// allowing for consistent reads and potential row locking when used with forUpdatePart=true
func BaseTxSelect(ctx context.Context, tx *sqlx.Tx, tableName string, fieldTypeMapping DXDatabaseTableFieldTypeMapping,
	fieldNames []string, whereAndFieldNameValues utils.JSON, joinSQLPart any, groupByFields []string, havingClause utils.JSON,
	orderByFieldNameDirections DXDatabaseTableFieldsOrderBy, limit any, offset any, forUpdatePart any,
	withCTE string) (rowsInfo *DXDatabaseTableRowsInfo, r []utils.JSON, err error) {
	return baseTxSelect(ctx, tx, tableName, fieldTypeMapping, fieldNames, whereAndFieldNameValues, joinSQLPart,
		groupByFields, havingClause, orderByFieldNameDirections, limit, offset, forUpdatePart, withCTE, false)
}

// baseTxSelect is BaseTxSelect; sourceIsSubquery as in baseSelect.
func baseTxSelect(ctx context.Context, tx *sqlx.Tx, tableName string, fieldTypeMapping DXDatabaseTableFieldTypeMapping,
	fieldNames []string, whereAndFieldNameValues utils.JSON, joinSQLPart any, groupByFields []string, havingClause utils.JSON,
	orderByFieldNameDirections DXDatabaseTableFieldsOrderBy, limit any, offset any, forUpdatePart any,
	withCTE string, sourceIsSubquery bool) (rowsInfo *DXDatabaseTableRowsInfo, r []utils.JSON, err error) {

	if fieldNames == nil {
		fieldNames = []string{"*"}
	}
	if whereAndFieldNameValues == nil {
		whereAndFieldNameValues = utils.JSON{}
	}

	driverName := base.NormalizeDriverName(tx.DriverName())

	dbType := base.StringToDXDatabaseType(driverName)

	// Validate table name explicitly
	// MariaDB virtual-schema: collapse schema.table to a single backtick id (no-op on other engines).
	if !sourceIsSubquery {
		tableName = QualifyTableNameForExec(dbType, tableName)
		if err := CheckIdentifier(dbType, tableName); err != nil {
			return nil, nil, errors.Wrap(err, "invalid table name")
		}
	}

	// Validate field names (except for "*" which is handled specially)
	for _, fieldName := range fieldNames {
		if fieldName != "*" {
			// Skip validation for expressions (functions, etc.)
			if strings.Contains(fieldName, "(") || strings.Contains(fieldName, " ") || integerLiteral.MatchString(fieldName) {
				continue
			}

			if err := CheckIdentifier(dbType, fieldName); err != nil {
				return nil, nil, errors.Wrapf(err, "invalid field name: %s", fieldName)
			}
		}
	}

	for fieldName := range whereAndFieldNameValues {
		// Skip SQL expressions
		if _, ok := whereAndFieldNameValues[fieldName].(SQLExpression); ok {
			continue
		}

		if err := CheckIdentifier(dbType, fieldName); err != nil {
			return nil, nil, errors.Wrapf(err, "invalid WHERE field name: %s", fieldName)
		}
	}

	// Validate HAVING field names (written into the statement like WHERE's)
	for fieldName, v := range havingClause {
		if _, ok := v.(SQLExpression); ok {
			continue
		}
		if err := CheckIdentifier(dbType, fieldName); err != nil {
			return nil, nil, errors.Wrapf(err, "invalid HAVING field name: %s", fieldName)
		}
	}

	// Validate ORDER BY field names
	for fieldName := range orderByFieldNameDirections {
		if err := CheckIdentifier(dbType, fieldName); err != nil {
			return nil, nil, errors.Wrapf(err, "invalid ORDER BY field name: %s", fieldName)
		}
	}

	// Validate GROUP BY field names if present
	if groupByFields != nil {
		for _, fieldName := range groupByFields {
			if err := CheckIdentifier(dbType, fieldName); err != nil {
				return nil, nil, errors.Wrapf(err, "invalid GROUP BY field name: %s", fieldName)
			}
		}
	}

	s, err := SQLPartConstructSelect(driverName, tableName, fieldNames, whereAndFieldNameValues,
		joinSQLPart, orderByFieldNameDirections, limit, offset, forUpdatePart,
		groupByFields, havingClause, withCTE)
	if err != nil {
		return nil, nil, err
	}

	wKV, err := DBDriverExcludeSQLExpressionFromWhereKeyValues(driverName, whereAndFieldNameValues)
	if err != nil {
		return nil, nil, err
	}
	// SQLPartConstructSelect writes HAVING only after a GROUP BY.
	if len(groupByFields) > 0 && len(havingClause) > 0 {
		hKV, err := DBDriverExcludeSQLExpressionFromWhereKeyValues(driverName, havingClause)
		if err != nil {
			return nil, nil, err
		}
		for k, v := range hKV {
			wKV[havingParamPrefix+k] = v
		}
		if err := MergeSQLExpressionArguments(driverName, wKV, havingClause); err != nil {
			return nil, nil, err
		}
	}
	if err := MergeSQLExpressionArguments(driverName, wKV, whereAndFieldNameValues); err != nil {
		return nil, nil, err
	}

	rowsInfo, r, err = TxQueryRows(ctx, tx, fieldTypeMapping, s, wKV)
	return rowsInfo, r, err
}

// Select is a simplified version of BaseSelect that maintains compatibility with existing code.
// It doesn't include the additional GROUP BY, HAVING, and CTE features.
//
// Parameters:
//   - db: The databases connection
//   - fieldTypeMapping: Type conversion mapping for fields
//   - tableName: The table name to select from
//   - fieldNames: OutFields to select
//   - whereAndFieldNameValues: Conditions for filtering results
//   - joinSQLPart: Optional JOIN clause
//   - orderByFieldNameDirections: Optional ORDER BY specifications
//   - limit: Maximum number of rows to return
//   - offset: Number of rows to skip before returning results
//   - forUpdatePart: Whether to lock rows with FOR UPDATE
//
// Returns:
//   - rowsInfo: Information about the returned columns
//   - r: The query results as a slice of JSON objects
//   - err: Any error that occurred during query execution
//
// This function is a backward-compatible wrapper around BaseSelect.
// It passes nil or empty values for the GROUP BY, HAVING, and CTE parameters.
func Select(ctx context.Context, db *sqlx.DB, tableName string, fieldTypeMapping DXDatabaseTableFieldTypeMapping, fieldNames []string,
	whereAndFieldNameValues utils.JSON, joinSQLPart any, groupByFields []string, havingClause utils.JSON, orderByFieldNameDirections DXDatabaseTableFieldsOrderBy,
	limit any, offset any, forUpdatePart any) (rowsInfo *DXDatabaseTableRowsInfo, r []utils.JSON, err error) {

	return BaseSelect(ctx, db, tableName, fieldTypeMapping, fieldNames, whereAndFieldNameValues,
		joinSQLPart, groupByFields, havingClause, orderByFieldNameDirections, limit, offset, forUpdatePart, "")
}

// TxSelect is a transaction-based version of the Select function that maintains compatibility with existing code.
// It doesn't include the additional GROUP BY, HAVING, and CTE features.
//
// Parameters:
//   - tx: The databases transaction
//   - fieldTypeMapping: Type conversion mapping for fields
//   - tableName: The table name to select from
//   - fieldNames: OutFields to select
//   - whereAndFieldNameValues: Conditions for filtering results
//   - joinSQLPart: Optional JOIN clause
//   - orderByFieldNameDirections: Optional ORDER BY specifications
//   - limit: Maximum number of rows to return
//   - offset: Number of rows to skip before returning results
//   - forUpdatePart: Whether to lock rows with FOR UPDATE
//
// Returns:
//   - rowsInfo: Information about the returned columns
//   - r: The query results as a slice of JSON objects
//   - err: Any error that occurred during query execution
//
// This function is a transaction-based wrapper around BaseTxSelect.
// It passes nil or empty values for the GROUP BY, HAVING, and CTE parameters.
func TxSelect(ctx context.Context, tx *sqlx.Tx, tableName string, fieldTypeMapping DXDatabaseTableFieldTypeMapping, fieldNames []string,
	whereAndFieldNameValues utils.JSON, joinSQLPart any, groupByFields []string, havingClause utils.JSON, orderByFieldNameDirections DXDatabaseTableFieldsOrderBy,
	limit any, offset any, forUpdatePart any) (rowsInfo *DXDatabaseTableRowsInfo, r []utils.JSON, err error) {

	return BaseTxSelect(ctx, tx, tableName, fieldTypeMapping, fieldNames, whereAndFieldNameValues,
		joinSQLPart, groupByFields, havingClause, orderByFieldNameDirections, limit, offset, forUpdatePart, "")
}

// SelectPaging executes a paged SELECT query, returning both the total row count and the page results.
func SelectPaging(ctx context.Context, db *sqlx.DB, pageIndex int64, rowsPerPage int64, tableName string, fieldTypeMapping DXDatabaseTableFieldTypeMapping, fieldNames []string,
	whereAndFieldNameValues utils.JSON, joinSQLPart any, groupByFields []string, havingClause utils.JSON, orderByFieldNameDirections DXDatabaseTableFieldsOrderBy) (totalRowCount int64, rowsInfo *DXDatabaseTableRowsInfo, r []utils.JSON, err error) {

	dtx, err := db.BeginTxx(ctx, nil)
	if err != nil {
		return 0, nil, nil, err
	}
	defer func() {
		if err != nil {
			errTx := dtx.Rollback()
			if errTx != nil {
				fmt.Printf("Suppressed Error rolling back transaction:%s from %s", errTx.Error(), err.Error())
			}
			return
		}
		errTx := dtx.Commit()
		if errTx != nil {
			// The commit failed, so the page read in it is not to be trusted:
			// hand the commit's own error back instead of the rows.
			totalRowCount, rowsInfo, r = 0, nil, nil
			err = errors.Wrap(errTx, "SELECT_PAGING_COMMIT_ERROR")
		}
	}()
	rowCount, err := TxCount(ctx, dtx, tableName, "", whereAndFieldNameValues, joinSQLPart, groupByFields, havingClause, "")
	if err != nil {
		return 0, nil, nil, err
	}

	limit := rowsPerPage
	offset := pageIndex * limit

	rowsInfo, r, err = BaseTxSelect(ctx, dtx, tableName, fieldTypeMapping, fieldNames, whereAndFieldNameValues,
		joinSQLPart, groupByFields, havingClause, orderByFieldNameDirections, limit, offset, nil, "")
	if err != nil {
		return rowCount, nil, nil, err
	}
	return rowCount, rowsInfo, r, nil
}
