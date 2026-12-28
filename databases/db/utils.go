package db

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/types"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/shopspring/decimal"
	go_ora "github.com/sijms/go-ora/v2/network"
)

// QualifyTableNameForExec adapts a logical `schema.table` name to the target
// engine for EXECUTED SQL. PostgreSQL/SQL Server/Oracle have real schemas, so
// `schema.table` resolves natively — returned unchanged (byte-identical, no
// behavior change). MariaDB has NO schema layer: the "schema" is virtual, carried
// as a SINGLE quoted identifier `schema.table` (the dot is part of the table
// name), so a dotted name is collapsed into one backtick-quoted identifier.
// Idempotent (already-backtick-quoted or bare names pass through).
func QualifyTableNameForExec(dbType base.DXDatabaseType, tableName string) string {
	if dbType != base.DXDatabaseTypeMariaDB {
		return tableName
	}
	if tableName == "" || strings.HasPrefix(tableName, "`") || !strings.Contains(tableName, ".") {
		return tableName
	}
	return "`" + strings.ReplaceAll(tableName, "`", "``") + "`"
}

// DbDriverFormatIdentifier formats an identifier (column/table name) according to databases requirements
func DbDriverFormatIdentifier(driverName string, identifier string) string {
	switch driverName {
	case "oracle":
		// Oracle DDL creates quoted-UPPERCASE objects (see models.quoteIdent), so a
		// plain identifier is emitted quoted-uppercase too — quoting keeps reserved
		// words like UID (a built-in function) resolving to the COLUMN, not the
		// function. Non-plain strings (e.g. "name NULLS FIRST") keep the legacy
		// bare-uppercase behavior — quoting them whole would break the expression.
		if identifierPatterns[base.DXDatabaseTypeOracle].MatchString(identifier) {
			return `"` + strings.ToUpper(identifier) + `"`
		}
		return strings.ToUpper(identifier)
	case "db2", "sqlserver", "mariadb":
		// Use uppercase for all case-insensitive databases for consistency
		return strings.ToUpper(identifier)
	case "postgres":
		// PostgreSQL is case-sensitive but folds unquoted identifiers to lowercase
		return identifier // Keep as-is for PostgreSQL
	default:
		return identifier
	}
}

// OracleSelectListField formats ONE select-list item for Oracle: a plain
// identifier becomes quoted-UPPERCASE (matching the DDL — an unquoted reserved
// word like uid silently resolves to the BUILT-IN FUNCTION, returning wrong
// data with no error); anything else (expression, alias, star) is untouched.
func OracleSelectListField(field string) string {
	if identifierPatterns[base.DXDatabaseTypeOracle].MatchString(field) {
		return `"` + strings.ToUpper(field) + `"`
	}
	return field
}

// OracleSafeBindNames prepares a ":name"-parameterized statement for go-ora.
// Oracle bind-variable names share the identifier rules — a RESERVED WORD as a
// bind name (":uid", ":level", ...) is ORA-01745 — and generated SQL derives
// bind names from COLUMN names, so any reserved-word column breaks the bind.
// Fix: every ":<argName>" placeholder is rewritten to ":p_<argName>" and the
// sql.Named args are keyed "p_<argName>" to match. Only placeholders whose name
// EXACTLY matches a provided arg key are rewritten, so out-binds like
// ":uid_out" and caller-authored bind names not in the args stay untouched.
// The SQL is scanned ONCE, token by token (never re-scanning rewritten output —
// a progressive search-and-replace corrupts args whose name is "p_"+another
// arg's name); string literals ('...'), casts (::) and PL/SQL assignments (:=)
// are copied through verbatim.
func OracleSafeBindNames(sqlStatement string, sqlArguments utils.JSON) (string, []any) {
	isWordChar := func(c byte) bool {
		return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'
	}

	var b strings.Builder
	b.Grow(len(sqlStatement) + 8*len(sqlArguments))
	i := 0
	for i < len(sqlStatement) {
		c := sqlStatement[i]

		// Copy string literals verbatim ('' is the escaped quote).
		if c == '\'' {
			b.WriteByte(c)
			i++
			for i < len(sqlStatement) {
				b.WriteByte(sqlStatement[i])
				if sqlStatement[i] == '\'' {
					if i+1 < len(sqlStatement) && sqlStatement[i+1] == '\'' {
						b.WriteByte(sqlStatement[i+1])
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			continue
		}

		if c == ':' {
			// "::" (cast) and ":=" (PL/SQL assignment) are not binds.
			if i+1 < len(sqlStatement) && (sqlStatement[i+1] == ':' || sqlStatement[i+1] == '=') {
				b.WriteByte(sqlStatement[i])
				b.WriteByte(sqlStatement[i+1])
				i += 2
				continue
			}
			start := i + 1
			end := start
			for end < len(sqlStatement) && isWordChar(sqlStatement[end]) {
				end++
			}
			name := sqlStatement[start:end]
			if _, ok := sqlArguments[name]; ok && name != "" {
				b.WriteString(":p_")
				b.WriteString(name)
			} else {
				b.WriteString(sqlStatement[i:end])
			}
			i = end
			continue
		}

		b.WriteByte(c)
		i++
	}

	args := make([]any, 0, len(sqlArguments))
	for name, value := range sqlArguments {
		// A SQLExpression is written into the SQL text by the builders and has
		// no placeholder; bound as well, go-ora refuses the struct ("call
		// register type before use user defined type (UDT)").
		if _, isSQLExpression := value.(SQLExpression); isSQLExpression {
			continue
		}
		args = append(args, sql.Named("p_"+name, value))
	}
	return b.String(), args
}

func DBDriverExcludeSQLExpressionFromWhereKeyValues(driverName string, kv utils.JSON) (r utils.JSON, err error) {
	r = utils.JSON{}
	for k, v := range kv {
		// Key the sqlx named-parameter map by the ORIGINAL field name, NOT the
		// engine-formatted (e.g. upper-cased) identifier. This map is matched
		// against the ":placeholder" names emitted by SQLPartWhereAndFieldNameValues,
		// which bind by the original key; sqlx placeholder lookup is case-sensitive.
		// Upper-casing the key here produced ":uid" vs arg "UID" on the case-folding
		// engines (MariaDB/SQL Server/Oracle) -> "could not find name uid". UPDATE and
		// DELETE already key their arg maps by the original name; this makes SELECT/
		// COUNT consistent. Value conversion (below) still applies. PostgreSQL is
		// unaffected (original == formatted there).
		// A SQLExpression is inlined into the SQL text by
		// SQLPartWhereAndFieldNameValues, which emits no :placeholder for it, so it
		// must not also become a bind parameter. Oracle binds every key in this map
		// (OracleSafeBindNames), so leaving it in handed the struct to go-ora and
		// produced "call register type before use user defined type (UDT)".
		// OracleSafeBindNames also drops it now, for every caller.
		if _, isSQLExpression := v.(SQLExpression); isSQLExpression {
			continue
		}
		v, err := DbDriverConvertValueTypeToDBCompatible(driverName, v)
		if err != nil {
			return nil, err
		}
		r[k] = v
	}
	return r, nil
}

// validateOrderDirection ensures the order direction is valid
func validateOrderDirection(direction string) (string, error) {
	// Normalize the direction to uppercase for comparison
	upperDir := strings.ToUpper(strings.TrimSpace(direction))

	switch upperDir {
	case "ASC", "DESC":
		return upperDir, nil
	case "": // Default to ASC if empty
		return "ASC", nil
	default:
		return "", errors.Errorf("invalid sort direction: %s. Must be ASC or DESC", direction)
	}
}

func DbDriverFormatOrderByFieldName(driverName string, fieldName string, direction string) (string, error) {
	// Format the identifier according to databases requirements
	fieldName = DbDriverFormatIdentifier(driverName, fieldName)

	// Validate direction
	validDirection, err := validateOrderDirection(direction)
	if err != nil {
		return "", err
	}

	switch driverName {
	case "oracle", "postgres", "mariadb", "db2":
		// These databases either support NULLS FIRST/LAST syntax directly
		// or just need standard ORDER BY syntax
		return fieldName + " " + validDirection, nil

	case "sqlserver":
		// SQL Server needs special handling for NULLS FIRST/LAST
		// Since fieldName is now in uppercase (due to DbDriverFormatIdentifier),
		// we need to check for "NULLS FIRST" and "NULLS LAST" in uppercase

		if strings.Contains(fieldName, "NULLS FIRST") {
			cleanField := strings.TrimSpace(strings.Replace(fieldName, "NULLS FIRST", "", -1))

			if validDirection == "ASC" {
				// Default behavior: NULLS FIRST for ASC
				return cleanField + " " + validDirection, nil
			} else { // DESC with NULLS FIRST
				return fmt.Sprintf("CASE WHEN %s IS NULL THEN 0 ELSE 1 END, %s %s", cleanField, cleanField, validDirection), nil
			}
		} else if strings.Contains(fieldName, "NULLS LAST") {
			cleanField := strings.TrimSpace(strings.Replace(fieldName, "NULLS LAST", "", -1))

			if validDirection == "DESC" {
				// Default behavior: NULLS LAST for DESC
				return cleanField + " " + validDirection, nil
			} else { // ASC with NULLS LAST
				return fmt.Sprintf("CASE WHEN %s IS NULL THEN 1 ELSE 0 END, %s %s", cleanField, cleanField, validDirection), nil
			}
		}

		// No NULLS specification, return as is
		return fieldName + " " + validDirection, nil

	default:
		return fieldName + " " + validDirection, nil
	}
}

func DbDriverConvertValueTypeToDBCompatible(driverName string, v any) (any, error) {
	switch v.(type) {
	case bool:
		// PostgreSQL has native boolean support; pgx requires actual bool values
		if driverName == "postgres" || driverName == "postgresql" {
			return v, nil
		}
		// Oracle, SQL Server, MySQL, MariaDB all work with 0/1 for boolean values
		if v.(bool) {
			return 1, nil
		} else {
			return 0, nil
		}

	case SQLExpression:
		// Keep SQL expressions as is since they're handled specially
		return v, nil

	case []string:
		// Convert to JSON string for cross-databases compatibility (jsonb/json columns)
		vx, err := utils.ArrayToJSON(v.([]string))
		if err != nil {
			return nil, err
		}
		return vx, nil

	case []int:
		// Convert to JSON string for cross-databases compatibility (jsonb/json columns)
		vx, err := utils.ArrayToJSON(v.([]int))
		if err != nil {
			return nil, err
		}
		return vx, nil

	case []int64:
		// Convert to JSON string for cross-databases compatibility (jsonb/json columns)
		vx, err := utils.ArrayToJSON(v.([]int64))
		if err != nil {
			return nil, err
		}
		return vx, nil

	case []float32:
		// Convert to JSON string for cross-databases compatibility (jsonb/json columns)
		vx, err := utils.ArrayToJSON(v.([]float32))
		if err != nil {
			return nil, err
		}
		return vx, nil

	case []float64:
		// Convert to JSON string for cross-databases compatibility (jsonb/json columns)
		vx, err := utils.ArrayToJSON(v.([]float64))
		if err != nil {
			return nil, err
		}
		return vx, nil

	case []bool:
		// Convert to JSON string for cross-databases compatibility (jsonb/json columns)
		vx, err := utils.ArrayToJSON(v.([]bool))
		if err != nil {
			return nil, err
		}
		return vx, nil

	case time.Time:
		// Ensure consistent time formatting across databases
		switch driverName {
		case "postgres", "postgresql":
			// pgx is strict about types: time.Time cannot be encoded into varchar columns.
			// Convert to string so it works for both timestamp and varchar columns.
			return v.(time.Time).Format("2006-01-02 15:04:05.999999Z07:00"), nil
		case "oracle":
			// go-ora binds time.Time natively as TIMESTAMP. Formatting to a bare
			// string here made Oracle implicitly parse it with NLS_TIMESTAMP_FORMAT
			// (DD-MON-RR...) -> ORA-01843 "invalid month" on every timestamp column.
			return v, nil
		default:
			// All the other major databases support standard time format
			return v, nil
		}

	case uuid.UUID:
		// UUID handling
		switch driverName {
		case "postgres", "postgresql":
			// PostgreSQL has native UUID support
			return v, nil
		case "oracle", "sqlserver", "mariadb":
			// For databases without native UUID support, convert to string
			return v.(uuid.UUID).String(), nil
		default:
			return v.(uuid.UUID).String(), nil
		}

	case json.RawMessage:
		// JSON handling
		switch driverName {
		case "postgres", "postgresql":
			// PostgreSQL has native JSON support
			return v, nil
		case "mariadb":
			// MariaDB 10.2+ has JSON support
			return v, nil
		case "sqlserver":
			// SQL Server 2016+ has JSON support but as NVARCHAR
			return string(v.(json.RawMessage)), nil
		case "oracle":
			// Oracle has limited JSON support, convert to string
			return string(v.(json.RawMessage)), nil
		default:
			return string(v.(json.RawMessage)), nil
		}

	case big.Int:
		// Big integers - convert to string for all databases to avoid overflow
		bigInt := v.(big.Int)
		return bigInt.String(), nil

		// Or if you're using pointer to big.Int:
	case *big.Int:
		// Big integers - convert to string for all databases to avoid overflow
		return v.(*big.Int).String(), nil

	case decimal.Decimal:
		// Decimal types (assuming github.com/shopspring/decimal)
		// Convert to string for all databases to preserve precision
		return v.(decimal.Decimal).String(), nil

	case nil:
		// Return nil as is for all databases
		return nil, nil

	default:
		// Pass through all other types unchanged
		return v, nil
	}
}

// DBDriverGenerateLimitOffsetClause generates the appropriate LIMIT/OFFSET clause for each databases type

func DBDriverGenerateLimitOffsetClause(driverName string, limitAsInt64, offsetAsInt64 int64, hasLimit bool, currentOrderBy string, orderbyFieldNameDirections DXDatabaseTableFieldsOrderBy) (string, string, error) {
	effectiveLimitOffsetClause := ""
	effectiveOrderBy := currentOrderBy

	switch driverName {
	case "sqlserver":
		// SQL Server (2012+) uses OFFSET-FETCH for pagination
		if orderbyFieldNameDirections == nil || len(orderbyFieldNameDirections) == 0 {
			// SQL Server requires ORDER BY for OFFSET-FETCH
			// Add a default ORDER BY if none exists
			effectiveOrderBy = " order by (select null)"
		}

		// Always include OFFSET clause
		effectiveLimitOffsetClause = " offset " + strconv.FormatInt(offsetAsInt64, 10) + " rows"

		if hasLimit && limitAsInt64 > 0 {
			effectiveLimitOffsetClause += " fetch next " + strconv.FormatInt(limitAsInt64, 10) + " rows only"
		}

	case "postgres":
		// PostgreSQL uses LIMIT and OFFSET clauses after ORDER BY
		if hasLimit && limitAsInt64 > 0 {
			effectiveLimitOffsetClause = " limit " + strconv.FormatInt(limitAsInt64, 10)
		}

		// Always include OFFSET clause
		effectiveLimitOffsetClause += " offset " + strconv.FormatInt(offsetAsInt64, 10)

	case "oracle":
		// Oracle 12c+ uses OFFSET n ROWS FETCH NEXT m ROWS ONLY.
		// Emit NOTHING for a zero offset with no limit: Oracle implements
		// OFFSET/FETCH by wrapping the query in an inline view, which breaks
		// SELECT ... FOR UPDATE (ORA-02014) — and "offset 0 rows" is a no-op.
		if offsetAsInt64 > 0 || (hasLimit && limitAsInt64 > 0) {
			effectiveLimitOffsetClause = " offset " + strconv.FormatInt(offsetAsInt64, 10) + " rows"

			if hasLimit && limitAsInt64 > 0 {
				effectiveLimitOffsetClause += " fetch next " + strconv.FormatInt(limitAsInt64, 10) + " rows only"
			}
		}

	case "mariadb":
		// MariaDB uses LIMIT clause with optional OFFSET
		if hasLimit && limitAsInt64 > 0 {
			effectiveLimitOffsetClause = " limit " + strconv.FormatInt(limitAsInt64, 10)
		} else {
			// MariaDB requires a limit when using offset
			effectiveLimitOffsetClause = " limit 18446744073709551615" // Max value for MariaDB
		}

		// Always include OFFSET clause
		effectiveLimitOffsetClause += " offset " + strconv.FormatInt(offsetAsInt64, 10)

	default:
		return "", "", errors.New("UNKNOWN_DATABASE_TYPE:" + driverName)
	}

	return effectiveLimitOffsetClause, effectiveOrderBy, nil
}

func DeformatIdentifier(identifier string, driverName string) string {
	// Remove the quotes from the identifier
	deformattedIdentifier := strings.Trim(identifier, " ")
	deformattedIdentifier = strings.ToLower(deformattedIdentifier)
	return deformattedIdentifier
}

func DeformatKeys(kv map[string]interface{}, driverName string, fieldTypeMapping DXDatabaseTableFieldTypeMapping) (r map[string]interface{}, err error) {
	r = map[string]interface{}{}
	for k, v := range kv {
		newKey := DeformatIdentifier(k, driverName)
		if fieldTypeMapping != nil {
			fieldValueType, isExist := fieldTypeMapping[newKey]
			if isExist {
				switch fieldValueType {
				case types.APIParameterTypeArrayString:
					v, err = utils.GetArrayFromV(v)
					if err != nil {
						return nil, err
					}
				case types.APIParameterTypeJSON:
					v, err = utils.GetJSONFromV(v)
					if err != nil {
						return nil, err
					}
				case types.APIParameterTypeMapStringString:
					v, err = utils.GetMapStringStringFromV(v)
					if err != nil {
						return nil, err
					}
				default:

				}
			}
		}
		r[newKey] = v
	}
	return r, nil
}

// SQLPartWhereAndFieldNameValues generates WHERE clause conditions for different databases types
//
// Parameters:
//   - whereKeyValues: JSON object mapping field names to values for filtering
//   - driverName: Database driver name for proper identifier formatting
//
// Returns:
//   - A properly formatted WHERE clause string (without the "WHERE" keyword)
//
// The function handles different value types:
//   - nil values are converted to "IS NULL" conditions
//   - SQLExpression values are converted to their string representation
//   - Regular values use parameterized queries with "=" operator
//
// All conditions are joined with "AND" operators
func SQLPartWhereAndFieldNameValues(whereKeyValues utils.JSON, driverName string) string {
	return sqlPartWhereAndFieldNameValues(whereKeyValues, driverName, "")
}

// sqlPartWhereAndFieldNameValues is SQLPartWhereAndFieldNameValues with each
// placeholder named paramPrefix+<key>.
func sqlPartWhereAndFieldNameValues(whereKeyValues utils.JSON, driverName string, paramPrefix string) string {
	if len(whereKeyValues) == 0 {
		return ""
	}

	var conditions []string

	for k, v := range whereKeyValues {
		// Format the COLUMN identifier per the engine's rules, but bind the named
		// parameter by the ORIGINAL key. This mirrors the SET-clause builder
		// (SQLPartUpdateSetFieldValues): the arg map handed to sqlx.Named is keyed
		// by the original field name, and sqlx placeholder lookup is always
		// case-sensitive. Reusing the formatted (e.g. upper-cased) name for the
		// ":placeholder" would emit ":ID" while the arg map still holds "id",
		// which fails on the case-folding engines (MariaDB/SQL Server/Oracle) with
		// "could not find name ID". On PostgreSQL formattedColumn == k, so this is
		// byte-identical to before.
		formattedColumn := DbDriverFormatIdentifier(driverName, k)

		var condition string
		if v == nil {
			// Handle NULL values according to SQL standard (works in all databases)
			condition = formattedColumn + " IS NULL"
		} else {
			switch v := v.(type) {
			case SQLExpression:
				// Raw on Oracle, colon-doubled everywhere else: only the sqlx
				// engines run the named-parameter pass that un-doubles it.
				condition = SQLExpressionForDriver(v, driverName)
			default:
				// Handle regular equality conditions
				condition = formattedColumn + "=:" + paramPrefix + k
			}
		}
		conditions = append(conditions, condition)
	}

	// Join all conditions with AND
	return strings.Join(conditions, " AND ")
}

// Define error codes as constants for readability
const (
	// PostgreSQL connection error class
	pgConnectionErrorClass = "08" // Class 08 - Connection Exception
)

var (
	// Oracle connection error codes
	oracleConnectionErrors = map[int]bool{
		3113:  true, // End-of-file on communication channel
		3114:  true, // Not connected to Oracle
		12170: true, // TNS connect timeout
		12541: true, // No listener
		12543: true, // TNS destination host unreachable
		12571: true, // TNS packet writer failure
	}

	// MariaDB/MySQL connection error codes
	mariadbConnectionErrors = map[uint16]bool{
		1042: true, // Can't get hostname
		1043: true, // Bad handshake
		1044: true, // Access denied
		1045: true, // Access denied
		1047: true, // Connection refused
		1129: true, // Host blocked
		1130: true, // Not allowed to connect
		2002: true, // Can't connect
		2003: true, // Can't connect
		2004: true, // Can't create TCP/IP socket
		2005: true, // Unknown host
		2006: true, // Server gone away
	}

	// Generic connection error patterns for SQL Server and others
	genericConnectionErrorPatterns = []string{
		"connection reset",
		"connection refused",
		"connection closed",
		"network error",
		"dial tcp",
		"broken pipe",
		"no connection",
		"connection timed out",
		"timeout expired",
		"net/http: request canceled",
		"read: connection reset by peer",
		"write: broken pipe",
		// Connect replaced the pool after the caller took it; nothing was sent.
		"sql: database is closed",
		"closed pool",
	}
)

// IsConnectionError checks if the error is a databases connection error
func IsConnectionError(err error) bool {
	if err == nil {
		return false
	}

	// Check vendor-specific error types
	switch e := err.(type) {
	case *go_ora.OracleError: // Oracle
		return oracleConnectionErrors[e.ErrCode]

	case *pgconn.PgError: // PostgreSQL
		return strings.HasPrefix(e.Code, pgConnectionErrorClass)

	case *mysql.MySQLError: // MariaDB/MySQL
		return mariadbConnectionErrors[e.Number]
	default:
	}

	// Generic check for all databases drivers based on error message
	msg := strings.ToLower(err.Error())
	for _, pattern := range genericConnectionErrorPatterns {
		if strings.Contains(msg, pattern) {
			return true
		}
	}

	return false
}
