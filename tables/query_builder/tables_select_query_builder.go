package query_builder

import (
	"fmt"
	"slices"
	"strings"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/databases/db/query/builder"
	utils2 "github.com/donnyhardyanto/dxlib/databases/db/query/utils"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
)

// TableInterface defines the interface for table-level field validation.
// This avoids import cycle with the tables package.
type TableInterface interface {
	GetSearchTextFieldNames() []string
	GetOrderByFieldNames() []string
	GetFullTableName() string
	GetFilterableFieldNames() []string
	GetEncryptedFieldAliasNames() []string
}

// TableSelectQueryBuilder wraps builder.SelectQueryBuilder with table-specific field validation.
// Drop-in replacement for the old TableQueryBuilder in the tables package.
type TableSelectQueryBuilder struct {
	*builder.SelectQueryBuilder
	TableInterface TableInterface

	// ListColumns names the columns a paging list answers, when set and
	// OutFields is not. The table turns each encrypted one into its
	// decryption expression, as it does for OrderByFieldNames, which it
	// answers when this is empty.
	ListColumns []string
}

// NewTableSelectQueryBuilder creates a new TableSelectQueryBuilder with table interface for validation
func NewTableSelectQueryBuilder(dbType base.DXDatabaseType, tableInterface TableInterface) *TableSelectQueryBuilder {
	return &TableSelectQueryBuilder{
		SelectQueryBuilder: builder.NewSelectQueryBuilder(dbType),
		TableInterface:     tableInterface,
	}
}

// NewTableSelectQueryBuilderWithSource creates a new TableSelectQueryBuilder with explicit source name
func NewTableSelectQueryBuilderWithSource(dbType base.DXDatabaseType, sourceName string, tableInterface TableInterface) *TableSelectQueryBuilder {
	return &TableSelectQueryBuilder{
		SelectQueryBuilder: builder.NewSelectQueryBuilderWithSource(dbType, sourceName),
		TableInterface:     tableInterface,
	}
}

// === Fluent Wrappers (return *TableSelectQueryBuilder for chaining) ===

// Select specifies fields for SELECT clause (wraps base method for chaining)
func (tqb *TableSelectQueryBuilder) Select(fields ...string) *TableSelectQueryBuilder {
	tqb.SelectQueryBuilder.Select(fields...)
	return tqb
}

// Limit sets the LIMIT clause value (wraps base method for chaining)
func (tqb *TableSelectQueryBuilder) Limit(limit int64) *TableSelectQueryBuilder {
	tqb.SelectQueryBuilder.Limit(limit)
	return tqb
}

// ForUpdate sets the FOR UPDATE clause (wraps base method for chaining)
func (tqb *TableSelectQueryBuilder) ForUpdate() *TableSelectQueryBuilder {
	tqb.SelectQueryBuilder.ForUpdate()
	return tqb
}

// === Field Validation Methods ===

// IsFieldExist checks if a field exists in the table's search field names
func (tqb *TableSelectQueryBuilder) IsFieldExist(fieldName string) bool {
	if tqb.TableInterface == nil {
		return false
	}
	searchFieldNames := tqb.TableInterface.GetFilterableFieldNames()
	return slices.Contains(searchFieldNames, fieldName)
}

// CheckFieldExist validates field exists and sets error if not
func (tqb *TableSelectQueryBuilder) CheckFieldExist(fieldName string) *TableSelectQueryBuilder {
	if tqb.TableInterface == nil {
		tqb.Error = errors.New(fmt.Sprintf("SHOULD_NOT_HAPPEN:TABLE_NOT_SET:%s", fieldName))
		return tqb
	}
	// Check against all valid field names (search, order, filter, and encrypted aliases)
	searchFields := tqb.TableInterface.GetSearchTextFieldNames()
	orderFields := tqb.TableInterface.GetOrderByFieldNames()
	filterFields := tqb.TableInterface.GetFilterableFieldNames()
	encryptedAliases := tqb.TableInterface.GetEncryptedFieldAliasNames()

	if !slices.Contains(searchFields, fieldName) &&
		!slices.Contains(orderFields, fieldName) &&
		!slices.Contains(filterFields, fieldName) &&
		!slices.Contains(encryptedAliases, fieldName) {
		tqb.Error = errors.New(fmt.Sprintf("SHOULD_NOT_HAPPEN:INVALID_FIELD_NAME_IN_TABLE:%s:%s", tqb.TableInterface.GetFullTableName(), fieldName))
		return tqb
	}
	return tqb
}

// === WHERE Clause Methods with Field Validation ===

// Eq adds field = value condition with field validation
func (tqb *TableSelectQueryBuilder) Eq(fieldName string, value any) *TableSelectQueryBuilder {
	tqb.CheckFieldExist(fieldName)
	if tqb.Error != nil {
		return tqb
	}
	tqb.Conditions = append(tqb.Conditions, fmt.Sprintf("%s = :%s", tqb.QuoteIdentifier(fieldName), fieldName))
	tqb.Args[fieldName] = value
	return tqb
}

// EqOrIn adds field = value for single values, or field IN (values) for arrays
func (tqb *TableSelectQueryBuilder) EqOrIn(fieldName string, value any) *TableSelectQueryBuilder {
	tqb.CheckFieldExist(fieldName)
	if tqb.Error != nil {
		return tqb
	}

	switch v := value.(type) {
	case []any:
		return tqb.inFromAnySlice(fieldName, v)
	case []string:
		if len(v) == 0 {
			return tqb
		}
		return tqb.InStrings(fieldName, v)
	case []int64:
		if len(v) == 0 {
			return tqb
		}
		return tqb.InInt64(fieldName, v)
	case []float64:
		if len(v) == 0 {
			return tqb
		}
		var int64Vals []int64
		for _, f := range v {
			int64Vals = append(int64Vals, int64(f))
		}
		return tqb.InInt64(fieldName, int64Vals)
	default:
		tqb.Conditions = append(tqb.Conditions, fmt.Sprintf("%s = :%s", tqb.QuoteIdentifier(fieldName), fieldName))
		tqb.Args[fieldName] = value
		return tqb
	}
}

// inFromAnySlice handles []any from JSON parsing
func (tqb *TableSelectQueryBuilder) inFromAnySlice(fieldName string, values []any) *TableSelectQueryBuilder {
	if len(values) == 0 {
		return tqb
	}

	first := values[0]
	switch first.(type) {
	case string:
		var strVals []string
		for _, v := range values {
			if s, ok := v.(string); ok {
				strVals = append(strVals, s)
			}
		}
		return tqb.InStrings(fieldName, strVals)
	case float64:
		var int64Vals []int64
		for _, v := range values {
			if f, ok := v.(float64); ok {
				int64Vals = append(int64Vals, int64(f))
			}
		}
		return tqb.InInt64(fieldName, int64Vals)
	case int64:
		var int64Vals []int64
		for _, v := range values {
			if i, ok := v.(int64); ok {
				int64Vals = append(int64Vals, i)
			}
		}
		return tqb.InInt64(fieldName, int64Vals)
	default:
		var strVals []string
		for _, v := range values {
			strVals = append(strVals, fmt.Sprintf("%v", v))
		}
		return tqb.InStrings(fieldName, strVals)
	}
}

// Ne adds field != value condition with field validation
func (tqb *TableSelectQueryBuilder) Ne(fieldName string, value any) *TableSelectQueryBuilder {
	tqb.CheckFieldExist(fieldName)
	if tqb.Error != nil {
		return tqb
	}
	tqb.Conditions = append(tqb.Conditions, fmt.Sprintf("%s != :%s", tqb.QuoteIdentifier(fieldName), fieldName))
	tqb.Args[fieldName] = value
	return tqb
}

// OrEq adds (field1 = value1 OR field2 = value2 OR ...) condition with field validation.
// Takes pairs of fieldName and value as alternating arguments: OrEq("field1", val1, "field2", val2, ...)
func (tqb *TableSelectQueryBuilder) OrEq(fieldValuePairs ...any) *TableSelectQueryBuilder {
	if len(fieldValuePairs)%2 != 0 {
		tqb.Error = errors.New("SHOULD_NOT_HAPPEN:OR_EQ_REQUIRES_EVEN_NUMBER_OF_ARGS")
		return tqb
	}
	var orParts []string
	for i := 0; i < len(fieldValuePairs); i += 2 {
		fieldName, ok := fieldValuePairs[i].(string)
		if !ok {
			tqb.Error = errors.New("SHOULD_NOT_HAPPEN:OR_EQ_FIELD_NAME_MUST_BE_STRING")
			return tqb
		}
		tqb.CheckFieldExist(fieldName)
		if tqb.Error != nil {
			return tqb
		}
		paramName := fmt.Sprintf("or_%s_%d", fieldName, i/2)
		orParts = append(orParts, fmt.Sprintf("%s = :%s", tqb.QuoteIdentifier(fieldName), paramName))
		tqb.Args[paramName] = fieldValuePairs[i+1]
	}
	tqb.Conditions = append(tqb.Conditions, "("+strings.Join(orParts, " OR ")+")")
	return tqb
}

// Like adds field LIKE value condition (case-sensitive) with field validation
// Escapes LIKE special characters (\, %, _) to prevent wildcard injection
func (tqb *TableSelectQueryBuilder) Like(fieldName string, value string) *TableSelectQueryBuilder {
	tqb.CheckFieldExist(fieldName)
	if tqb.Error != nil {
		return tqb
	}
	tqb.Conditions = append(tqb.Conditions, fmt.Sprintf(`%s LIKE :%s ESCAPE '\'`, tqb.QuoteIdentifier(fieldName), fieldName))
	escaped := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(value)
	tqb.Args[fieldName] = "%" + escaped + "%"
	return tqb
}

// ILike adds field ILIKE value condition (case-insensitive, PostgreSQL) with field validation
// Escapes LIKE special characters (\, %, _) to prevent wildcard injection
func (tqb *TableSelectQueryBuilder) ILike(fieldName string, value string) *TableSelectQueryBuilder {
	tqb.CheckFieldExist(fieldName)
	if tqb.Error != nil {
		return tqb
	}
	tqb.Conditions = append(tqb.Conditions, fmt.Sprintf(`%s ILIKE :%s ESCAPE '\'`, tqb.QuoteIdentifier(fieldName), fieldName))
	escaped := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(value)
	tqb.Args[fieldName] = "%" + escaped + "%"
	return tqb
}

// SearchLike adds OR condition for multiple fields with ILIKE
func (tqb *TableSelectQueryBuilder) SearchLike(value string, fieldNames ...string) *TableSelectQueryBuilder {
	if value == "" || len(fieldNames) == 0 {
		return tqb
	}
	var parts []string
	for i, fieldName := range fieldNames {
		tqb.CheckFieldExist(fieldName)
		if tqb.Error != nil {
			return tqb
		}
		argName := fmt.Sprintf("search_%d", i)
		parts = append(parts, fmt.Sprintf(`%s ILIKE :%s ESCAPE '\'`, tqb.QuoteIdentifier(fieldName), argName))
		escaped := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(value)
		tqb.Args[argName] = "%" + escaped + "%"
	}
	tqb.Conditions = append(tqb.Conditions, "("+strings.Join(parts, " OR ")+")")
	return tqb
}

// In adds field IN (values) condition with field validation
func (tqb *TableSelectQueryBuilder) In(fieldName string, values any) *TableSelectQueryBuilder {
	tqb.CheckFieldExist(fieldName)
	if tqb.Error != nil {
		return tqb
	}
	tqb.Conditions = append(tqb.Conditions, tqb.BuildInClause(fieldName, values))
	return tqb
}

// InInt64 adds field IN (values) for int64 slice with field validation
func (tqb *TableSelectQueryBuilder) InInt64(fieldName string, values []int64) *TableSelectQueryBuilder {
	if len(values) == 0 {
		return tqb
	}
	tqb.CheckFieldExist(fieldName)
	if tqb.Error != nil {
		return tqb
	}
	var strVals []string
	for _, v := range values {
		strVals = append(strVals, fmt.Sprintf("%d", v))
	}
	tqb.Conditions = append(tqb.Conditions, fmt.Sprintf("%s IN (%s)", tqb.QuoteIdentifier(fieldName), strings.Join(strVals, ", ")))
	return tqb
}

// InStrings adds field IN (values) for string slice with field validation
func (tqb *TableSelectQueryBuilder) InStrings(fieldName string, values []string) *TableSelectQueryBuilder {
	if len(values) == 0 {
		return tqb
	}
	tqb.CheckFieldExist(fieldName)
	if tqb.Error != nil {
		return tqb
	}
	var quotedVals []string
	for _, v := range values {
		quotedVals = append(quotedVals, fmt.Sprintf("'%s'", strings.ReplaceAll(v, "'", "''")))
	}
	tqb.Conditions = append(tqb.Conditions, fmt.Sprintf("%s IN (%s)", tqb.QuoteIdentifier(fieldName), strings.Join(quotedVals, ", ")))
	return tqb
}

// NotDeleted adds is_deleted = false condition (database-aware)
func (tqb *TableSelectQueryBuilder) NotDeleted() *TableSelectQueryBuilder {
	switch tqb.DbType {
	case base.DXDatabaseTypeSQLServer:
		tqb.Conditions = append(tqb.Conditions, "is_deleted = 0")
	default:
		tqb.Conditions = append(tqb.Conditions, "is_deleted = false")
	}
	return tqb
}

// OrAnyLocationCode adds OR condition for multiple location code fields
func (tqb *TableSelectQueryBuilder) OrAnyLocationCode(locationCode string, fieldNames ...string) *TableSelectQueryBuilder {
	if locationCode == "" || len(fieldNames) == 0 {
		return tqb
	}
	var parts []string
	for _, fieldName := range fieldNames {
		tqb.CheckFieldExist(fieldName)
		if tqb.Error != nil {
			return tqb
		}
		parts = append(parts, fmt.Sprintf("%s = '%s'", tqb.QuoteIdentifier(fieldName), strings.ReplaceAll(locationCode, "'", "''")))
	}
	tqb.Conditions = append(tqb.Conditions, "("+strings.Join(parts, " OR ")+")")
	return tqb
}

// === ORDER BY Methods with Field Validation ===

// OrderBy adds an ORDER BY clause with field validation
func (tqb *TableSelectQueryBuilder) OrderBy(fieldName string, direction databases.DXOrderByDirection, nullPlacement databases.DXOrderByNullPlacement) *TableSelectQueryBuilder {
	if tqb.Error != nil {
		return tqb
	}

	if !utils2.IsValidIdentifier(fieldName) {
		tqb.Error = errors.Errorf("INVALID_ORDER_BY_FIELD:%s", fieldName)
		return tqb
	}

	if tqb.TableInterface != nil {
		allowedFields := tqb.TableInterface.GetOrderByFieldNames()
		if len(allowedFields) > 0 && !slices.Contains(allowedFields, fieldName) {
			tqb.Error = errors.Errorf("FIELD_NOT_IN_ORDER_BY_WHITELIST:%s", fieldName)
			return tqb
		}
	}

	// Normalize to uppercase for case-insensitive comparison
	direction = databases.DXOrderByDirection(strings.ToUpper(string(direction)))
	if direction != databases.DXOrderByDirectionAsc && direction != databases.DXOrderByDirectionDesc {
		tqb.Error = errors.Errorf("INVALID_ORDER_BY_DIRECTION:%s", direction)
		return tqb
	}

	if nullPlacement != "" {
		nullPlacement = databases.DXOrderByNullPlacement(strings.ToUpper(string(nullPlacement)))
	}
	if nullPlacement != "" && nullPlacement != databases.DXOrderByNullPlacementFirst && nullPlacement != databases.DXOrderByNullPlacementLast {
		tqb.Error = errors.Errorf("INVALID_ORDER_BY_NULL_PLACEMENT:%s", nullPlacement)
		return tqb
	}

	tqb.OrderByDefs = append(tqb.OrderByDefs, builder.OrderByDef{
		FieldName:     fieldName,
		Direction:     string(direction),
		NullPlacement: string(nullPlacement),
	})
	return tqb
}

// OrderByAsc adds an ascending ORDER BY clause
func (tqb *TableSelectQueryBuilder) OrderByAsc(fieldName string) *TableSelectQueryBuilder {
	return tqb.OrderBy(fieldName, databases.DXOrderByDirectionAsc, "")
}

// OrderByDesc adds a descending ORDER BY clause
func (tqb *TableSelectQueryBuilder) OrderByDesc(fieldName string) *TableSelectQueryBuilder {
	return tqb.OrderBy(fieldName, databases.DXOrderByDirectionDesc, "")
}

// OrderByAscNullsFirst adds an ascending ORDER BY with NULLS FIRST
func (tqb *TableSelectQueryBuilder) OrderByAscNullsFirst(fieldName string) *TableSelectQueryBuilder {
	return tqb.OrderBy(fieldName, databases.DXOrderByDirectionAsc, databases.DXOrderByNullPlacementFirst)
}

// OrderByAscNullsLast adds an ascending ORDER BY with NULLS LAST
func (tqb *TableSelectQueryBuilder) OrderByAscNullsLast(fieldName string) *TableSelectQueryBuilder {
	return tqb.OrderBy(fieldName, databases.DXOrderByDirectionAsc, databases.DXOrderByNullPlacementLast)
}

// OrderByDescNullsFirst adds a descending ORDER BY with NULLS FIRST
func (tqb *TableSelectQueryBuilder) OrderByDescNullsFirst(fieldName string) *TableSelectQueryBuilder {
	return tqb.OrderBy(fieldName, databases.DXOrderByDirectionDesc, databases.DXOrderByNullPlacementFirst)
}

// OrderByDescNullsLast adds a descending ORDER BY with NULLS LAST
func (tqb *TableSelectQueryBuilder) OrderByDescNullsLast(fieldName string) *TableSelectQueryBuilder {
	return tqb.OrderBy(fieldName, databases.DXOrderByDirectionDesc, databases.DXOrderByNullPlacementLast)
}

// OrderByRaw adds a raw ORDER BY expression (e.g., PostGIS distance expressions).
// No field validation is performed — caller is responsible for safety.
func (tqb *TableSelectQueryBuilder) OrderByRaw(rawExpr string) *TableSelectQueryBuilder {
	tqb.SelectQueryBuilder.AddOrderByRaw(rawExpr)
	return tqb
}

// BuildOrderByString validates and builds ORDER BY clause from API input array
func (tqb *TableSelectQueryBuilder) BuildOrderByString(orderByArray []any) (string, error) {
	if tqb.TableInterface == nil {
		return "", errors.New("SHOULD_NOT_HAPPEN:TABLE_NOT_SET_FOR_ORDER_BY")
	}

	if len(orderByArray) == 0 {
		return "", nil
	}

	allowedFields := tqb.TableInterface.GetOrderByFieldNames()
	if len(allowedFields) == 0 {
		return "", errors.New("SHOULD_NOT_HAPPEN:ORDER_BY_FIELD_NAMES_NOT_CONFIGURED")
	}

	var parts []string
	for _, item := range orderByArray {
		entry, ok := item.(utils.JSON)
		if !ok {
			continue
		}

		fieldName, _ := entry["field_name"].(string)
		direction, _ := entry["direction"].(string)
		nullOrder, _ := entry["null_order"].(string)

		if fieldName == "" {
			continue
		}
		if !slices.Contains(allowedFields, fieldName) {
			return "", errors.Errorf("INVALID_ORDER_BY_FIELD_NAME:%s", fieldName)
		}

		if direction == "" {
			continue
		}
		direction = strings.ToUpper(direction)
		if direction != string(databases.DXOrderByDirectionAsc) && direction != string(databases.DXOrderByDirectionDesc) {
			return "", errors.Errorf("INVALID_ORDER_BY_DIRECTION:%s", direction)
		}

		part := tqb.QuoteIdentifier(fieldName) + " " + direction

		if nullOrder != "" {
			nullOrder = strings.ToUpper(nullOrder)
			if nullOrder != string(databases.DXOrderByNullPlacementFirst) && nullOrder != string(databases.DXOrderByNullPlacementLast) {
				return "", errors.Errorf("INVALID_ORDER_BY_NULL_PLACEMENT:%s", nullOrder)
			}
			part += " NULLS " + nullOrder
		}

		parts = append(parts, part)
	}

	return strings.Join(parts, ", "), nil
}

// OrGroups adds multiple ConditionGroups joined by OR (pass-through to base builder).
func (tqb *TableSelectQueryBuilder) OrGroups(groups []*builder.ConditionGroup) *TableSelectQueryBuilder {
	tqb.SelectQueryBuilder.OrGroups(groups)
	return tqb
}

// ParseOrderByFromArray parses order_by array from API input into OrderBy calls.
// Each array element should be a JSON object with "field_name", "direction", and optional "null_order".
func (tqb *TableSelectQueryBuilder) ParseOrderByFromArray(orderByArray []any) *TableSelectQueryBuilder {
	for _, item := range orderByArray {
		entry, ok := item.(utils.JSON)
		if !ok {
			continue
		}
		fieldName, _ := entry["field_name"].(string)
		direction, _ := entry["direction"].(string)
		nullOrder, _ := entry["null_order"].(string)
		if fieldName == "" || direction == "" {
			continue
		}
		tqb.OrderBy(fieldName, databases.DXOrderByDirection(direction), databases.DXOrderByNullPlacement(nullOrder))
	}
	return tqb
}

// === Filter Operator Methods (wrappers for base query builder) ===

// AndWithParam adds condition with a single parameter (wrapper for base method)
func (tqb *TableSelectQueryBuilder) AndWithParam(condition string, paramName string, paramValue any) *TableSelectQueryBuilder {
	tqb.SelectQueryBuilder.AndWithParam(condition, paramName, paramValue)
	return tqb
}

// AndWithParams adds condition with multiple parameters (wrapper for base method)
func (tqb *TableSelectQueryBuilder) AndWithParams(condition string, params map[string]any) *TableSelectQueryBuilder {
	tqb.SelectQueryBuilder.AndWithParams(condition, params)
	return tqb
}

// GenerateParamName creates unique parameter names (wrapper for base method)
func (tqb *TableSelectQueryBuilder) GenerateParamName(fieldName string) string {
	return tqb.SelectQueryBuilder.GenerateParamName(fieldName)
}

// NotIn adds field NOT IN (values) condition with field validation
func (tqb *TableSelectQueryBuilder) NotIn(fieldName string, values any) *TableSelectQueryBuilder {
	tqb.CheckFieldExist(fieldName)
	if tqb.Error != nil {
		return tqb
	}
	tqb.SelectQueryBuilder.NotIn(fieldName, values)
	return tqb
}

// ArrayContainsAnyInt64 adds a condition that checks whether an array-typed column
// contains any of the given int64 values.
//
// PostgreSQL: uses native array operators (= ANY or &&)
// MariaDB / MySQL: uses JSON_CONTAINS with a JSON array literal
// SQL Server / Oracle: falls back to LIKE-based membership check on the serialised JSON string
func (tqb *TableSelectQueryBuilder) ArrayContainsAnyInt64(fieldName string, values []int64) *TableSelectQueryBuilder {
	if len(values) == 0 {
		return tqb
	}
	tqb.CheckFieldExist(fieldName)
	if tqb.Error != nil {
		return tqb
	}
	var strVals []string
	for _, v := range values {
		strVals = append(strVals, fmt.Sprintf("%d", v))
	}
	switch tqb.DbType {
	case base.DXDatabaseTypePostgreSQL, base.DXDatabaseTypePostgresSQLV2:
		if len(values) == 1 {
			tqb.Conditions = append(tqb.Conditions, fmt.Sprintf("%d = ANY(%s)", values[0], tqb.QuoteIdentifier(fieldName)))
		} else {
			tqb.Conditions = append(tqb.Conditions, fmt.Sprintf("%s && ARRAY[%s]::BIGINT[]", tqb.QuoteIdentifier(fieldName), strings.Join(strVals, ", ")))
		}
	case base.DXDatabaseTypeMariaDB:
		var jsonChecks []string
		for _, v := range strVals {
			jsonChecks = append(jsonChecks, fmt.Sprintf("JSON_CONTAINS(%s, CAST(%s AS JSON))", tqb.QuoteIdentifier(fieldName), v))
		}
		tqb.Conditions = append(tqb.Conditions, "("+strings.Join(jsonChecks, " OR ")+")")
	case base.DXDatabaseTypeSQLServer:
		// SQL Server: [ is a special character in LIKE patterns (character class).
		// Use CHARINDEX on the stripped inner content to avoid unclosed-bracket errors.
		// REPLACE removes [ and ] so '[1,42,3]' becomes '1,42,3', then wrap with
		// commas so every element is surrounded by commas for exact matching.
		var charindexParts []string
		for _, v := range strVals {
			charindexParts = append(charindexParts,
				fmt.Sprintf("CHARINDEX(',%s,', ',' + REPLACE(REPLACE(%s, '[', ''), ']', '') + ',') > 0",
					v, tqb.QuoteIdentifier(fieldName)))
		}
		tqb.Conditions = append(tqb.Conditions, "("+strings.Join(charindexParts, " OR ")+")")
	default:
		// Oracle: [ is not special in LIKE — four-pattern approach covers all positions.
		var likeParts []string
		for _, v := range strVals {
			likeParts = append(likeParts, fmt.Sprintf("%s LIKE '%%[%s,%%' OR %s LIKE '%%,%s,%%' OR %s LIKE '%%,%s]' OR %s = '[%s]'",
				tqb.QuoteIdentifier(fieldName), v,
				tqb.QuoteIdentifier(fieldName), v,
				tqb.QuoteIdentifier(fieldName), v,
				tqb.QuoteIdentifier(fieldName), v,
			))
		}
		tqb.Conditions = append(tqb.Conditions, "("+strings.Join(likeParts, " OR ")+")")
	}
	return tqb
}
