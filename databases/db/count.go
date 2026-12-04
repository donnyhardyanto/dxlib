package db

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/jmoiron/sqlx"
)

// isSubquery reports whether str is a subquery that Count and TxCount may write
// into the FROM clause as it is, without the identifier check a table name gets.
//
// Only one form is accepted: the trimmed text is a single parenthesised block,
// "( ... )", whose opening parenthesis is closed by the last character and
// nowhere before it, whose inside starts with SELECT or WITH, and which holds no
// statement separator (;) and no comment (-- or /*). Anything else, a table name
// with a space, a quote or a parenthesis in it included, is treated as a table
// name and goes through CheckIdentifier, so a name such as
// "users) x; DELETE FROM accounts; --" is refused before any SQL is sent
// (BUG-019). A parenthesis inside a string literal counts like any other, so a
// subquery whose literals hold an unbalanced parenthesis is refused as well.
func isSubquery(str string) bool {
	s := strings.TrimSpace(str)
	if len(s) < 2 || s[0] != '(' || s[len(s)-1] != ')' {
		return false
	}
	if strings.Contains(s, ";") || strings.Contains(s, "--") || strings.Contains(s, "/*") {
		return false
	}
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 && i != len(s)-1 {
				return false
			}
			if depth < 0 {
				return false
			}
		}
	}
	if depth != 0 {
		return false
	}
	inner := strings.ToLower(strings.TrimSpace(s[1 : len(s)-1]))
	for _, keyword := range []string{"select", "with"} {
		if strings.HasPrefix(inner, keyword) {
			rest := inner[len(keyword):]
			if rest == "" {
				return false
			}
			switch rest[0] {
			case ' ', '\t', '\n', '\r', '(', '*':
				return true
			}
		}
	}
	return false
}

// Count executes a count query against the databases and returns the result as an int64.
// This implementation leverages BaseSelect for all databases interactions.
//
// Parameters:
//   - db: The databases connection
//   - tableOrSubquery: The table name or subquery to count from
//   - countExpr: The count expression (e.g., "count(*)", "count(distinct user_id)")
//   - whereAndFieldNameValues: Conditions for filtering results
//   - joinSQLPart: Optional JOIN clause
//   - groupByFields: OutFields to group by
//   - havingClause: Optional HAVING conditions on the groups, a map like the
//     WHERE map and bound the same way; nil for none. Written only after a
//     GROUP BY, as in TxCount (BUG-142: it was a string and never used).
//   - withCTE: Optional Common Table Expression (WITH clause)
//
// Returns:
//   - count: The count result as an int64 (with groupByFields, the number of
//     groups that pass havingClause)
//   - err: Any error that occurred during query execution
//
// When using Common Table Expressions (CTE):
//   - Define the CTE in the withCTE parameter (e.g., "recent_orders AS (SELECT * FROM orders WHERE date > '2023-01-01')")
//   - Reference the CTE name in the tableOrSubquery parameter (e.g., "recent_orders")
//
// Examples:
//
//	// Simple count
//	count, err := Count(ctx, db, "users", "", nil, nil, nil, nil, "")
//	// Generates: SELECT COUNT(*) FROM users
//
//	// Count with condition
//	count, err := Count(ctx, db, "orders", "", utils.JSON{"status": "completed"}, nil, nil, nil, "")
//	// Generates: SELECT COUNT(*) FROM orders WHERE status = 'completed'
//
//	// Count with CTE
//	cte := "active_users AS (SELECT * FROM users WHERE status = 'active')"
//	count, err := Count(ctx, db, "active_users", "", nil, nil, nil, nil, cte)
//	// Generates: WITH active_users AS (SELECT * FROM users WHERE status = 'active') SELECT COUNT(*) FROM active_users
//
//	// Count with subquery
//	count, err := Count(ctx, db, "(SELECT * FROM orders WHERE date > '2023-01-01')", "", nil, nil, nil, nil, "")
//	// Generates: SELECT COUNT(*) FROM (SELECT * FROM orders WHERE date > '2023-01-01') AS subquery__sq_[unique_id]
//
//	// Count the customers with more than five orders
//	count, err := Count(ctx, db, "orders", "", nil, nil, []string{"customer_id"},
//		utils.JSON{"c": SQLExpression{Expression: "count(*) > :min_orders", Arguments: utils.JSON{"min_orders": 5}}}, "")
//	// Generates: SELECT 1 FROM orders GROUP BY customer_id HAVING count(*) > :min_orders, and counts the rows
func Count(ctx context.Context, db *sqlx.DB, tableOrSubquery string, countExpression string, whereAndFieldNameValues utils.JSON,
	joinSQLPart any, groupByFields []string, havingClause utils.JSON, withCTE string) (count int64, err error) {

	// Determine if this is a subquery
	isSubquery := isSubquery(tableOrSubquery)

	// When using a subquery, we shouldn't apply WHERE conditions to the outer query
	if isSubquery && whereAndFieldNameValues != nil && len(whereAndFieldNameValues) > 0 {
		return 0, errors.New("cannot apply WHERE conditions to outer level of a subquery; include them in the subquery instead")
	}

	// Prepare the count expression
	effectiveCountExpression := "count(*)"
	if countExpression != "" {
		effectiveCountExpression = countExpression
	}

	// OPTIONAL: Optimize for a GROUP BY case -- WARNING: IT WILL WORK ON MARIADB BUT NOT IN MYSQL
	if len(groupByFields) > 0 && countExpression == "" {
		// When counting groups, we just need to select something
		// SELECT 1 is more efficient than COUNT(*)
		effectiveCountExpression = "1"
	}

	// For subqueries, wrap them properly
	effectiveTable := tableOrSubquery
	if isSubquery {
		// Create a unique alias
		uniqueSuffix := "__sq_" + strconv.FormatInt(time.Now().UnixNano(), 36)

		// Handle databases-specific subquery syntax
		if db.DriverName() == "oracle" {
			effectiveTable = "(" + tableOrSubquery + ") subquery" + uniqueSuffix
		} else {
			effectiveTable = "(" + tableOrSubquery + ") as subquery" + uniqueSuffix
		}

		// Clear WHERE conditions for subqueries
		whereAndFieldNameValues = utils.JSON{}
	}

	// Execute the SELECT query with a COUNT expression
	rowsInfo, rows, err := baseSelect(ctx, db, effectiveTable, nil, []string{effectiveCountExpression},
		whereAndFieldNameValues, joinSQLPart, groupByFields, havingClause, nil, nil,
		nil, nil, withCTE, isSubquery)

	if err != nil {
		return 0, err
	}

	if len(groupByFields) > 0 {
		return int64(len(rows)), nil
	}

	// Validate the result
	if len(rows) == 0 || len(rowsInfo.Columns) == 0 {
		return 0, errors.New("no results returned from count query")
	}

	// Single-column count result: read the sole value regardless of the driver's
	// reported column name. MariaDB reports the column as "COUNT(*)" (not the alias)
	// and row keys may be case-folded, so a name lookup (rowsInfo.Columns[0]) misses.
	// The count query always returns exactly one column.
	var countValue any
	for _, v := range rows[0] {
		countValue = v
		break
	}

	// Convert to int64
	return utils.ConvertToInt64(countValue)
}

// TxCount executes a count query within a transaction and returns the result as an int64.
// This implementation leverages BaseTxSelect for all databases interactions.
//
// Parameters:
//   - tx: The databases transaction
//   - tableOrSubquery: The table name or subquery to count from
//   - countExpr: The count expression (e.g., "count(*)", "count(distinct user_id)")
//   - whereAndFieldNameValues: Conditions for filtering results
//   - joinSQLPart: Optional JOIN clause
//   - groupByFields: OutFields to group by
//   - havingClause: Optional HAVING conditions on the groups (a map like the WHERE map); nil for none
//   - withCTE: Optional Common Table Expression (WITH clause)
//
// Returns:
//   - count: The count result as an int64
//   - err: Any error that occurred during query execution
//
// This function is a transaction-based version of the Count function.
// It provides the same functionality but within a transaction context,
// which ensures consistency across multiple databases operations.
func TxCount(ctx context.Context, tx *sqlx.Tx, tableOrSubquery string, countExpression string, whereAndFieldNameValues utils.JSON,
	joinSQLPart any, groupByFields []string, havingClause utils.JSON, withCTE string) (count int64, err error) {

	// Determine if this is a subquery
	isSubquery := isSubquery(tableOrSubquery)

	// When using a subquery, we shouldn't apply WHERE conditions to the outer query
	if isSubquery && whereAndFieldNameValues != nil && len(whereAndFieldNameValues) > 0 {
		return 0, errors.New("cannot apply WHERE conditions to outer level of a subquery; include them in the subquery instead")
	}

	// Prepare the count expression
	effectiveCountExpression := "count(*)"
	if countExpression != "" {
		effectiveCountExpression = countExpression
	}

	// OPTIONAL: Optimize for a GROUP BY case -- WARNING: IT WILL WORK ON MARIADB BUT NOT IN MYSQL
	if len(groupByFields) > 0 && countExpression == "" {
		// When counting groups, we just need to select something
		// SELECT 1 is more efficient than COUNT(*)
		effectiveCountExpression = "1"
	}

	// For subqueries, wrap them properly
	effectiveTable := tableOrSubquery
	if isSubquery {
		// Create a unique alias
		uniqueSuffix := "__sq_" + strconv.FormatInt(time.Now().UnixNano(), 36)

		// Handle databases-specific subquery syntax
		if tx.DriverName() == "oracle" {
			effectiveTable = "(" + tableOrSubquery + ") subquery" + uniqueSuffix
		} else {
			effectiveTable = "(" + tableOrSubquery + ") as subquery" + uniqueSuffix
		}

		// Clear WHERE conditions for subqueries
		whereAndFieldNameValues = utils.JSON{}
	}

	// Execute the SELECT query with a COUNT expression
	rowsInfo, rows, err := baseTxSelect(ctx, tx, effectiveTable, nil, []string{effectiveCountExpression},
		whereAndFieldNameValues, joinSQLPart, groupByFields, havingClause, nil, nil, nil, nil,
		withCTE, isSubquery)

	if err != nil {
		return 0, err
	}

	if len(groupByFields) > 0 {
		return int64(len(rows)), nil
	}

	// Validate the result
	if len(rows) == 0 || len(rowsInfo.Columns) == 0 {
		return 0, errors.New("no results returned from count query")
	}

	// Single-column count result: read the sole value regardless of the driver's
	// reported column name. MariaDB reports the column as "COUNT(*)" (not the alias)
	// and row keys may be case-folded, so a name lookup (rowsInfo.Columns[0]) misses.
	// The count query always returns exactly one column.
	var countValue any
	for _, v := range rows[0] {
		countValue = v
		break
	}

	// Convert to int64
	return utils.ConvertToInt64(countValue)
}
