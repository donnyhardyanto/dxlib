package utils

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
)

// IsValidIdentifier checks if a string is a valid SQL identifier (alphanumeric + underscore, optionally with dot for table.field)
func IsValidIdentifier(s string) bool {
	if s == "" {
		return false
	}
	// Allow table.field format
	for i, c := range s {
		if i == 0 {
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_') {
				return false
			}
		} else {
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '.') {
				return false
			}
		}
	}
	return true
}

// QuoteIdentifierByDbType quotes a SQL identifier based on database type to prevent SQL injection
func QuoteIdentifierByDbType(dbType base.DXDatabaseType, identifier string) string {
	switch dbType {
	case base.DXDatabaseTypeSQLServer:
		// SQL Server uses [identifier] - escape ] as ]]
		return "[" + strings.ReplaceAll(identifier, "]", "]]") + "]"
	case base.DXDatabaseTypeOracle:
		// Oracle quoted identifiers are case-SENSITIVE and the DDL creates
		// UPPERCASE objects (models.quoteIdent) — a quoted-lowercase name never
		// resolves (ORA-00904), so fold to uppercase before quoting.
		return "\"" + strings.ReplaceAll(strings.ToUpper(identifier), "\"", "\"\"") + "\""
	case base.DXDatabaseTypeMariaDB:
		// MariaDB quotes identifiers with BACKTICKS: without ANSI_QUOTES (the
		// default) a double-quoted "name" is a STRING LITERAL, so e.g.
		// ORDER BY "created_at" silently sorts by a constant (no error, no sort).
		return "`" + strings.ReplaceAll(identifier, "`", "``") + "`"
	case base.DXDatabaseTypePostgreSQL:
		// PostgreSQL uses "identifier" - escape " as ""
		return "\"" + strings.ReplaceAll(identifier, "\"", "\"\"") + "\""
	default:
		// PostgreSQL style as fallback
		return "\"" + strings.ReplaceAll(identifier, "\"", "\"\"") + "\""
	}
}

// QuoteFieldWithPrefixByDbType quotes a field that may have table prefix (e.g., "t.field_name" -> "t"."field_name")
func QuoteFieldWithPrefixByDbType(dbType base.DXDatabaseType, field string) string {
	parts := strings.SplitN(field, ".", 2)
	if len(parts) == 2 {
		return QuoteIdentifierByDbType(dbType, parts[0]) + "." + QuoteIdentifierByDbType(dbType, parts[1])
	}
	return QuoteIdentifierByDbType(dbType, field)
}

// === SQL Utility Functions ===

// SQLBuildWhereInClauseStrings builds a WHERE IN clause for string values.
//
// Deprecated: it writes each value into the statement between quotes, which a
// backslash defeats on MariaDB and MySQL (BUG-024). Use
// SQLBuildWhereInClauseStringsFor, which binds the values, or
// SelectQueryBuilder.BuildInClause and TableSelectQueryBuilder.In.
func SQLBuildWhereInClauseStrings(fieldName string, values []string) string {
	l := len(values)
	if l == 0 {
		return ""
	}
	quotedValues := make([]string, l)
	for i, v := range values {
		quotedValues[i] = fmt.Sprintf("'%s'", strings.ReplaceAll(v, "'", "''"))
	}
	if l == 1 {
		return fieldName + " = " + quotedValues[0]
	}
	return "(" + fieldName + " IN (" + strings.Join(quotedValues, ",") + "))"
}

// SQLBuildWhereInClauseInt64 builds a WHERE IN clause for int64 values.
//
// Deprecated: it returns an empty string for an empty list, which drops the
// filter, and has no database type to quote the field or split a long list
// for. Use SQLBuildWhereInClauseInt64For, or SelectQueryBuilder.BuildInClause
// and TableSelectQueryBuilder.In.
func SQLBuildWhereInClauseInt64(fieldName string, values []int64) string {
	l := len(values)
	if l == 0 {
		return ""
	}
	valueStrings := make([]string, l)
	for i, v := range values {
		valueStrings[i] = fmt.Sprintf("%d", v)
	}
	if l == 1 {
		return fieldName + " = " + valueStrings[0]
	}
	return fieldName + " IN (" + strings.Join(valueStrings, ",") + ")"
}

// Bound IN clauses (BUG-024).

// sqlInClauseOracleListLimit is the most expressions one Oracle IN list takes
// (ORA-01795: maximum number of expressions in a list is 1000).
const sqlInClauseOracleListLimit = 1000

// SQLInClauseParameterLimit returns how many bound values an IN clause built by
// SQLBuildWhereInClauseStringsFor or SQLBuildWhereInClauseInt64For may hold on
// dbType, the most parameters one statement takes on that engine:
//
//   - PostgreSQL: 65535, the 16-bit parameter count of the extended query
//     protocol's Bind message.
//   - MariaDB and MySQL: 65535, error 1390 ER_PS_MANY_PARAM ("Prepared statement
//     contains too many placeholders"); the binary protocol counts them in 16 bits.
//   - Oracle: 65535; a statement with 65536 binds is refused (ORA-01745).
//   - SQL Server: 2098. The server takes 2100 parameters per request (error
//     8003), and go-mssqldb sends a statement with arguments as an
//     sp_executesql call whose first two parameters are the statement text
//     (@stmt) and its declarations (@params), so 2098 are left for values.
//
// The limit is the statement's, and the clause's values are only part of it: the
// statement's other arguments count too, so the engine can still refuse a
// statement whose clause alone is under the limit.
func SQLInClauseParameterLimit(dbType base.DXDatabaseType) (int, error) {
	switch dbType {
	case base.DXDatabaseTypePostgreSQL, base.DXDatabaseTypePostgresSQLV2, base.DXDatabaseTypeMariaDB, base.DXDatabaseTypeOracle:
		return 65535, nil
	case base.DXDatabaseTypeSQLServer:
		return 2100 - 2, nil
	default:
		return 0, errors.Errorf("SQL_IN_CLAUSE_UNKNOWN_DATABASE_TYPE:%s", dbType.String())
	}
}

// isPlainIdentifier reports whether s is a letter or underscore followed by
// letters, digits and underscores.
func isPlainIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		letter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		if !letter && (i == 0 || c < '0' || c > '9') {
			return false
		}
	}
	return true
}

// SQLBuildWhereInClauseStringsFor builds "fieldName IN (...)" for dbType with
// every value bound, and returns the clause and its arguments.
//
// Each value is bound as the named argument <argPrefix>_<n> (n from 0), written
// ":<argPrefix>_<n>" in the clause; argPrefix must be an identifier
// (letters, digits, underscore, not starting with a digit). fieldName is a
// column or alias.column, quoted for the engine; anything else is refused.
//
//   - One value: fieldName = :<argPrefix>_0.
//   - No values: 1=0, which matches no row, and no arguments. Never an empty
//     string, which would drop the filter.
//   - Oracle, more than 1000 values: (f IN (...) OR f IN (...)), 1000 per list
//     (ORA-01795).
//   - More values than SQLInClauseParameterLimit gives for dbType: an error
//     naming the count and the limit.
//
// The clause goes into a statement whose arguments include the returned ones:
// a builder's And with the arguments added to its Args, or a where map as a
// db.SQLExpression carrying them:
//
//	clause, args, err := SQLBuildWhereInClauseStringsFor(dbType, "code", codes, "code_in")
//	where := utils.JSON{"code": db.SQLExpression{Expression: clause, Arguments: args}}
func SQLBuildWhereInClauseStringsFor(dbType base.DXDatabaseType, fieldName string, values []string, argPrefix string) (string, utils.JSON, error) {
	anyValues := make([]any, len(values))
	for i, v := range values {
		anyValues[i] = v
	}
	return sqlBuildWhereInClauseFor(dbType, fieldName, anyValues, argPrefix)
}

// SQLBuildWhereInClauseInt64For is SQLBuildWhereInClauseStringsFor for int64
// values, which are bound the same way.
func SQLBuildWhereInClauseInt64For(dbType base.DXDatabaseType, fieldName string, values []int64, argPrefix string) (string, utils.JSON, error) {
	anyValues := make([]any, len(values))
	for i, v := range values {
		anyValues[i] = v
	}
	return sqlBuildWhereInClauseFor(dbType, fieldName, anyValues, argPrefix)
}

func sqlBuildWhereInClauseFor(dbType base.DXDatabaseType, fieldName string, values []any, argPrefix string) (string, utils.JSON, error) {
	limit, err := SQLInClauseParameterLimit(dbType)
	if err != nil {
		return "", nil, err
	}
	if !isPlainIdentifier(argPrefix) {
		return "", nil, errors.Errorf("SQL_IN_CLAUSE_INVALID_ARGUMENT_PREFIX:%q (want letters, digits and underscores, not starting with a digit)", argPrefix)
	}
	parts := strings.Split(fieldName, ".")
	if len(parts) > 2 || !isPlainIdentifier(parts[0]) || (len(parts) == 2 && !isPlainIdentifier(parts[1])) {
		return "", nil, errors.Errorf("SQL_IN_CLAUSE_INVALID_FIELD_NAME:%q (want column or alias.column)", fieldName)
	}
	if len(values) > limit {
		return "", nil, errors.Errorf("SQL_IN_CLAUSE_TOO_MANY_VALUES:%d values, %s takes at most %d parameters in one statement", len(values), dbType.String(), limit)
	}
	if len(values) == 0 {
		return "1=0", utils.JSON{}, nil
	}

	field := QuoteFieldWithPrefixByDbType(dbType, fieldName)
	args := make(utils.JSON, len(values))
	refs := make([]string, len(values))
	for i, v := range values {
		name := argPrefix + "_" + strconv.Itoa(i)
		args[name] = v
		refs[i] = ":" + name
	}
	if len(refs) == 1 {
		return field + " = " + refs[0], args, nil
	}

	listLimit := len(refs)
	if dbType == base.DXDatabaseTypeOracle {
		listLimit = sqlInClauseOracleListLimit
	}
	var lists []string
	for start := 0; start < len(refs); start += listLimit {
		end := min(start+listLimit, len(refs))
		lists = append(lists, field+" IN ("+strings.Join(refs[start:end], ",")+")")
	}
	return "(" + strings.Join(lists, " OR ") + ")", args, nil
}
