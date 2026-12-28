package db

import (
	"database/sql"
	"fmt"
	"strings"

	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
)

// sensitiveFieldPatterns contains patterns that indicate sensitive data
var sensitiveFieldPatterns = []string{
	"password",
	"passwd",
	"secret",
	"token",
	"key",
	"credential",
	"pin",
	"auth",
	"private",
	"apikey",
	"api_key",
	"access_token",
	"refresh_token",
	"otp",
	"cvv",
	"ssn",
	"credit_card",
	"card_number",
}

// maskedValue is the string used to replace sensitive values
const maskedValue = "***MASKED***"

// isSensitiveField checks if a field name indicates sensitive data
func isSensitiveField(fieldName string) bool {
	lowerField := strings.ToLower(fieldName)
	for _, pattern := range sensitiveFieldPatterns {
		if strings.Contains(lowerField, pattern) {
			return true
		}
	}
	return false
}

// maskSensitiveArgs creates a copy of arguments with sensitive values masked.
// A named argument (sql.NamedArg) is judged by its name. A positional argument
// has no name to judge it by, so only its type is kept: logging it could print
// a password bound by position.
func maskSensitiveArgs(args []any) []any {
	if len(args) == 0 {
		return nil
	}

	masked := make([]any, len(args))
	for i, arg := range args {
		switch a := arg.(type) {
		case sql.NamedArg:
			if isSensitiveField(a.Name) {
				masked[i] = a.Name + "=" + maskedValue
			} else {
				masked[i] = fmt.Sprintf("%s=%v", a.Name, maskSensitiveValue(a.Value))
			}
		case nil:
			masked[i] = nil
		default:
			masked[i] = fmt.Sprintf("<%T>", arg)
		}
	}
	return masked
}

// maskSensitiveJSON creates a copy of JSON with sensitive values masked, at
// every level of nesting.
func maskSensitiveJSON(data utils.JSON) utils.JSON {
	if data == nil {
		return nil
	}

	masked := utils.JSON{}
	for k, v := range data {
		if isSensitiveField(k) {
			masked[k] = maskedValue
		} else {
			masked[k] = maskSensitiveValue(v)
		}
	}
	return masked
}

// maskSensitiveValue masks the sensitive keys of a nested map or of the maps
// in a slice; any other value is returned as it is.
func maskSensitiveValue(v any) any {
	switch x := v.(type) {
	case utils.JSON:
		return maskSensitiveJSON(x)
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = maskSensitiveValue(e)
		}
		return out
	case []utils.JSON:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = maskSensitiveJSON(e)
		}
		return out
	default:
		return v
	}
}

// formatArgsForLog formats arguments for logging, truncating long values
func formatArgsForLog(args []any) string {
	if len(args) == 0 {
		return "[]"
	}

	parts := make([]string, len(args))
	for i, arg := range args {
		argStr := fmt.Sprintf("%v", arg)
		if len(argStr) > 100 {
			argStr = argStr[:100] + "...(truncated)"
		}
		parts[i] = argStr
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// formatJSONForLog formats JSON for logging, masking sensitive fields
func formatJSONForLog(data utils.JSON) string {
	if len(data) == 0 {
		return "{}"
	}

	masked := maskSensitiveJSON(data)
	parts := make([]string, 0, len(masked))
	for k, v := range masked {
		valStr := fmt.Sprintf("%v", v)
		if len(valStr) > 100 {
			valStr = valStr[:100] + "...(truncated)"
		}
		parts = append(parts, fmt.Sprintf("%s=%v", k, valStr))
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

// LogDBOperation logs a databases operation with SQL and arguments
func LogDBOperation(operation, sqlStatement string, args []any, err error) {
	maskedArgs := maskSensitiveArgs(args)
	argsStr := formatArgsForLog(maskedArgs)

	if err != nil {
		log.Log.Errorf(err, "DB_%s_ERROR sql=%s args=%s", operation, sqlStatement, argsStr)
	} else {
		log.Log.Debugf("DB_%s sql=%s args=%s", operation, sqlStatement, argsStr)
	}
}

// LogDBOperationWithJSON logs a databases operation with SQL and JSON arguments
func LogDBOperationWithJSON(operation, sqlStatement string, data utils.JSON, err error) {
	dataStr := formatJSONForLog(data)

	if err != nil {
		log.Log.Errorf(err, "DB_%s_ERROR sql=%s data=%s", operation, sqlStatement, dataStr)
	} else {
		log.Log.Debugf("DB_%s sql=%s data=%s", operation, sqlStatement, dataStr)
	}
}

// LogDBInsert logs an INSERT operation
func LogDBInsert(tableName string, data utils.JSON, err error) {
	dataStr := formatJSONForLog(data)
	if err != nil {
		log.Log.Errorf(err, "DB_INSERT_ERROR table=%s data=%s", tableName, dataStr)
	} else {
		log.Log.Debugf("DB_INSERT table=%s data=%s", tableName, dataStr)
	}
}

// LogDBUpdate logs an UPDATE operation
func LogDBUpdate(tableName string, setData, whereData utils.JSON, err error) {
	setStr := formatJSONForLog(setData)
	whereStr := formatJSONForLog(whereData)
	if err != nil {
		log.Log.Errorf(err, "DB_UPDATE_ERROR table=%s set=%s where=%s", tableName, setStr, whereStr)
	} else {
		log.Log.Debugf("DB_UPDATE table=%s set=%s where=%s", tableName, setStr, whereStr)
	}
}

// LogDBDelete logs a DELETE operation
func LogDBDelete(tableName string, whereData utils.JSON, err error) {
	whereStr := formatJSONForLog(whereData)
	if err != nil {
		log.Log.Errorf(err, "DB_DELETE_ERROR table=%s where=%s", tableName, whereStr)
	} else {
		log.Log.Debugf("DB_DELETE table=%s where=%s", tableName, whereStr)
	}
}

// DBOperationError wraps a DB error with operation context for consolidated logging.
// The routeHandler extracts this context to produce a single log entry with all details.
type DBOperationError struct {
	Operation  string // "SELECT", "INSERT", "UPDATE", "DELETE", "UPSERT"
	TableName  string
	MaskedData string // pre-formatted, sensitive-masked string
	Cause      error
}

func (e *DBOperationError) Error() string {
	return fmt.Sprintf("DB_%s_ERROR table=%s data=%s: %v", e.Operation, e.TableName, e.MaskedData, e.Cause)
}

func (e *DBOperationError) Unwrap() error {
	return e.Cause
}

// Methods for structural interface matching at routeHandler (no import needed)
func (e *DBOperationError) DBOperation() string        { return e.Operation }
func (e *DBOperationError) DBTableName() string        { return e.TableName }
func (e *DBOperationError) DBMaskedDataString() string { return e.MaskedData }

func NewDBOperationError(operation, tableName string, data utils.JSON, cause error) *DBOperationError {
	return &DBOperationError{
		Operation:  operation,
		TableName:  tableName,
		MaskedData: formatJSONForLog(data),
		Cause:      cause,
	}
}

func NewDBOperationErrorWithWhereAndSet(operation, tableName string, setData, whereData utils.JSON, cause error) *DBOperationError {
	return &DBOperationError{
		Operation:  operation,
		TableName:  tableName,
		MaskedData: fmt.Sprintf("set=%s where=%s", formatJSONForLog(setData), formatJSONForLog(whereData)),
		Cause:      cause,
	}
}

func NewDBOperationErrorWithWhere(operation, tableName string, whereData utils.JSON, cause error) *DBOperationError {
	return &DBOperationError{
		Operation:  operation,
		TableName:  tableName,
		MaskedData: fmt.Sprintf("where=%s", formatJSONForLog(whereData)),
		Cause:      cause,
	}
}
