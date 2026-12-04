package db

import (
	"reflect"
	"strings"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
)

// SQLExpression is a raw SQL fragment supplied in place of a bound value. It is
// inlined into the statement text rather than parameterised.
//
// Arguments, when set, are the values of the named placeholders the expression
// holds (":name", one entry per name). Every where map, set map and builder that
// writes the expression into a statement adds them to the statement's
// arguments, so a fragment such as the clause SQLBuildWhereInClauseStringsFor
// returns can travel through a where map with its values bound:
//
//	clause, args, err := utils.SQLBuildWhereInClauseStringsFor(dbType, "code", codes, "code_in")
//	where := utils.JSON{"code": db.SQLExpression{Expression: clause, Arguments: args}}
//
// Only ":name" with name a key of Arguments is a placeholder; every other colon
// is written as text, as for an expression without Arguments. A name that is
// already an argument of the statement with a different value is refused with
// an error naming it. An expression without Arguments is written exactly as
// before.
type SQLExpression struct {
	Expression string
	Arguments  utils.JSON
}

// String returns the expression exactly as written.
//
// It also satisfies fmt.Stringer, and that is why the raw form has to be the
// default. formatJSONForLog renders values with %v, so every DB_UPDATE and
// DB_DELETE debug line ran this method -- and until 2026-08-29 it printed
// colons that were never sent to any database, on all four engines.
func (se SQLExpression) String() string {
	return se.Expression
}

// StringForNamedQuery doubles every colon so it survives sqlx's named-parameter
// compiler, which reduces "::" back to ":".
//
// Only for statements that genuinely pass through sqlx.Named. Anything else
// receives the doubled colons verbatim and compares against a string the caller
// never wrote. Prefer SQLExpressionForDriver, which decides per engine.
func (se SQLExpression) StringForNamedQuery() string {
	return strings.ReplaceAll(se.Expression, ":", "::")
}

// SQLExpressionForDriver renders an expression for a statement that sqlx.Named
// will compile on its way to the driver.
//
// Oracle is the exception, and the whole reason this function exists. QueryRows
// and Exec discard sqlx's output for Oracle and re-derive from the ORIGINAL SQL,
// because go-ora binds by name. OracleSafeBindNames then treats "::" as a cast
// and copies both bytes through, so nothing ever un-doubles it: Oracle compared
// against the wrong string and returned the wrong rows with no error at all.
//
// The doubling cannot simply be dropped for everyone. Handing sqlx.Named a raw
// expression is a parse failure, not a difference:
//
//	unexpected `:` while reading named param at 75
//
// so PostgreSQL, MariaDB and SQL Server still need it.
func SQLExpressionForDriver(se SQLExpression, driverName string) string {
	return SQLExpressionForDatabaseType(se, base.StringToDXDatabaseType(driverName))
}

// SQLExpressionForDatabaseType is SQLExpressionForDriver for callers that
// already resolved the engine.
func SQLExpressionForDatabaseType(se SQLExpression, dbType base.DXDatabaseType) string {
	if dbType == base.DXDatabaseTypeOracle {
		return se.Expression
	}
	if len(se.Arguments) == 0 {
		return se.StringForNamedQuery()
	}
	return doubleColonsExceptArguments(se.Expression, se.Arguments)
}

// doubleColonsExceptArguments is StringForNamedQuery that leaves ":name" single
// where name is a key of arguments, so sqlx.Named binds it. A "::" pair (a
// PostgreSQL cast) is text, and is doubled whole.
func doubleColonsExceptArguments(expression string, arguments utils.JSON) string {
	isWordChar := func(c byte) bool {
		return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'
	}
	var b strings.Builder
	b.Grow(len(expression) + 8)
	for i := 0; i < len(expression); {
		c := expression[i]
		if c != ':' {
			b.WriteByte(c)
			i++
			continue
		}
		if i+1 < len(expression) && expression[i+1] == ':' {
			b.WriteString("::::")
			i += 2
			continue
		}
		end := i + 1
		for end < len(expression) && isWordChar(expression[end]) {
			end++
		}
		if _, ok := arguments[expression[i+1:end]]; ok && end > i+1 {
			b.WriteString(expression[i:end])
		} else {
			b.WriteString("::")
			b.WriteString(expression[i+1 : end])
		}
		i = end
	}
	return b.String()
}

// MergeSQLExpressionArguments adds the Arguments of every SQLExpression among
// the values of kv to dst, each converted for the driver as a where value is.
// A name already in dst with a different value is an error naming it: the
// statement binds one value per name, and overwriting it would change another
// condition without a word.
func MergeSQLExpressionArguments(driverName string, dst utils.JSON, kv utils.JSON) error {
	for key, v := range kv {
		se, ok := v.(SQLExpression)
		if !ok {
			continue
		}
		if err := mergeExpressionArguments(driverName, dst, se, key); err != nil {
			return err
		}
	}
	return nil
}

// MergeArgumentsInto adds the expression's Arguments to dst unconverted, for a
// builder that binds its own arguments as they are (SelectQueryBuilder.Args).
// A name already in dst with a different value is an error naming it.
func (se SQLExpression) MergeArgumentsInto(dst utils.JSON) error {
	return mergeExpressionArguments("", dst, se, "")
}

func mergeExpressionArguments(driverName string, dst utils.JSON, se SQLExpression, key string) error {
	for name, value := range se.Arguments {
		if driverName != "" {
			converted, err := DbDriverConvertValueTypeToDBCompatible(driverName, value)
			if err != nil {
				return errors.Wrapf(err, "SQL_EXPRESSION_ARGUMENT_CONVERSION_FAILED:%s", name)
			}
			value = converted
		}
		if existing, taken := dst[name]; taken && !reflect.DeepEqual(existing, value) {
			if key != "" {
				return errors.Errorf("SQL_EXPRESSION_ARGUMENT_NAME_CLASH:%s (expression of %q binds %v, the statement already binds %v under that name)", name, key, value, existing)
			}
			return errors.Errorf("SQL_EXPRESSION_ARGUMENT_NAME_CLASH:%s (the expression binds %v, the statement already binds %v under that name)", name, value, existing)
		}
		dst[name] = value
	}
	return nil
}
