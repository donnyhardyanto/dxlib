package models

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/configuration"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/secure_memory"
)

// ResolveKeySourceValue returns the value a key source names:
//   - ModelDBKeySourceRaw: name itself
//   - ModelDBKeySourceEnv: the environment variable name; empty or unset is an error
//   - ModelDBKeySourceConfig: "configName.keyPath", a string entry of a loaded configuration
//   - ModelDBKeySourceSecureMemory: the secure memory entry name
//
// ModelDBKeySourceDbSessionCurrentSetting is read by the database itself and
// has no value here. DXDatabaseTx.TxSetSessionKey and the model's encrypted
// insert and update resolve a key through this one function, so both use the
// same value (BUG-133). Errors name the source and the setting, never the
// value.
func ResolveKeySourceValue(source ModelDBKeySource, name string) (string, error) {
	switch source {
	case ModelDBKeySourceRaw:
		return name, nil

	case ModelDBKeySourceEnv:
		value := os.Getenv(name)
		if value == "" {
			return "", errors.Errorf("ENVIRONMENT_VARIABLE_NOT_FOUND_OR_EMPTY:%s", name)
		}
		return value, nil

	case ModelDBKeySourceConfig:
		// Format: "configName.keyPath" e.g., "encryption.db_key"
		parts := strings.SplitN(name, ".", 2)
		if len(parts) != 2 {
			return "", errors.Errorf("INVALID_CONFIG_KEY_FORMAT:%s (expected: configName.keyPath)", name)
		}
		configName := parts[0]
		keyPath := parts[1]

		config, ok := configuration.Manager.Configurations[configName]
		if !ok {
			return "", errors.Errorf("CONFIGURATION_NOT_FOUND:%s", configName)
		}
		if config.Data == nil {
			return "", errors.Errorf("CONFIGURATION_DATA_IS_NIL:%s", configName)
		}
		value, ok := (*config.Data)[keyPath]
		if !ok {
			return "", errors.Errorf("CONFIGURATION_KEY_NOT_FOUND:%s.%s", configName, keyPath)
		}
		valueStr, ok := value.(string)
		if !ok {
			return "", errors.Errorf("CONFIGURATION_VALUE_NOT_STRING:%s.%s", configName, keyPath)
		}
		return valueStr, nil

	case ModelDBKeySourceSecureMemory:
		data, err := secure_memory.Manager.Get(name)
		if err != nil {
			return "", errors.Wrapf(err, "SECURE_MEMORY_GET_ERROR:%s", name)
		}
		return string(data), nil

	case ModelDBKeySourceDbSessionCurrentSetting:
		return "", errors.Errorf("INVALID_SOURCE_TYPE_FOR_SET_SESSION_KEY:DbSessionCurrentSetting")

	default:
		return "", errors.Errorf("UNKNOWN_KEY_SOURCE_TYPE:%d", source)
	}
}

// keySourceName names a key source in an error.
func keySourceName(source ModelDBKeySource) string {
	switch source {
	case ModelDBKeySourceRaw:
		return "raw"
	case ModelDBKeySourceEnv:
		return "env"
	case ModelDBKeySourceConfig:
		return "config"
	case ModelDBKeySourceDbSessionCurrentSetting:
		return "db-session"
	case ModelDBKeySourceSecureMemory:
		return "secure-memory"
	default:
		return fmt.Sprintf("source %d", source)
	}
}

// modelArgs numbers the placeholders of one statement and collects their
// arguments in the order the statement reads them, which is what MariaDB's ?
// and Oracle's positional binds need.
//
// A key or salt bound on SQL Server or PostgreSQL is kept apart in late: it
// goes after every positional argument, the caller's WHERE arguments of
// Update included, so the @pN or $N a caller numbers after the SET values
// still name the same values. On SQL Server it is a named argument
// (@dxlib_key_N); on PostgreSQL the statement holds a marker until number
// gives it its $N.
type modelArgs struct {
	dbType   base.DXDatabaseType
	next     int
	args     []any
	late     []any
	sessions []sessionRead
}

// sessionRead is a session setting a statement reads as its key or salt
// (key source DbSessionCurrentSetting), with the table and field it is for.
type sessionRead struct {
	table, field, setting string
}

// readsSession records that the statement reads setting from the session.
func (a *modelArgs) readsSession(table, field, setting string) {
	for _, r := range a.sessions {
		if r.setting == setting {
			return
		}
	}
	a.sessions = append(a.sessions, sessionRead{table, field, setting})
}

// checkSessions reads each session setting the statement needs on db, the
// executor the statement runs on, and refuses one the session does not hold.
// It runs on SQL Server only: there SESSION_CONTEXT reads NULL for such a
// setting, ENCRYPTBYPASSPHRASE then stores NULL and CONCAT reads the NULL
// salt as an empty string, so the row would be written without its key or
// salt and no error would come back (BUG-149). PostgreSQL's current_setting
// refuses an unknown setting itself.
func (a *modelArgs) checkSessions(ctx context.Context, db SQLExecutor) error {
	if a.dbType != base.DXDatabaseTypeSQLServer {
		return nil
	}
	for _, r := range a.sessions {
		query, args, err := BuildGetSessionConfigSQL(a.dbType, r.setting)
		if err != nil {
			return fmt.Errorf("MODEL_ENCRYPTION_KEY_NOT_SET: table=%s field=%s source=%s setting=%s: %w", r.table, r.field, keySourceName(ModelDBKeySourceDbSessionCurrentSetting), r.setting, err)
		}
		var v sql.NullString
		if err := db.QueryRowContext(ctx, query, args...).Scan(&v); err != nil {
			return fmt.Errorf("MODEL_ENCRYPTION_KEY_NOT_SET: table=%s field=%s source=%s setting=%s: reading the setting failed: %w", r.table, r.field, keySourceName(ModelDBKeySourceDbSessionCurrentSetting), r.setting, err)
		}
		if !v.Valid || v.String == "" {
			return fmt.Errorf("MODEL_ENCRYPTION_KEY_NOT_SET: table=%s field=%s source=%s setting=%s: the session holds no value for it; set it with WithSessionConfig and run the statement on the connection it gives", r.table, r.field, keySourceName(ModelDBKeySourceDbSessionCurrentSetting), r.setting)
		}
	}
	return nil
}

func newModelArgs(dbType base.DXDatabaseType) *modelArgs {
	return &modelArgs{dbType: dbType, next: 1}
}

// bind adds v as the next positional argument and returns its placeholder.
func (a *modelArgs) bind(v any) string {
	ph := (&ModelDBTable{}).placeholder(a.dbType, a.next)
	a.next++
	a.args = append(a.args, v)
	return ph
}

// lateMarker stands for the i-th late argument on PostgreSQL until number
// replaces it; a NUL never occurs in the statement text otherwise.
func lateMarker(i int) string {
	return fmt.Sprintf("\x00dxlib_late_%d\x00", i)
}

// bindSecret adds a key or salt value and returns the expression that reads
// it. On SQL Server it is an NVARCHAR, the type the model's views decrypt
// with (CAST(SESSION_CONTEXT(...) AS NVARCHAR(MAX))); go-mssqldb already
// sends a Go string as one, so the CAST changes no byte. A VARCHAR would turn
// a character outside the code page into '?' and derive another key (BUG-145).
func (a *modelArgs) bindSecret(v string) string {
	switch a.dbType {
	case base.DXDatabaseTypeSQLServer:
		name := fmt.Sprintf("dxlib_key_%d", len(a.late)+1)
		a.late = append(a.late, sql.Named(name, v))
		return "CAST(@" + name + " AS NVARCHAR(MAX))"
	case base.DXDatabaseTypePostgreSQL:
		a.late = append(a.late, v)
		return lateMarker(len(a.late))
	default:
		return a.bind(v)
	}
}

// number returns text with each PostgreSQL late marker replaced by its $N,
// numbered after the positional arguments and whereCount WHERE arguments.
func (a *modelArgs) number(text string, whereCount int) string {
	if a.dbType != base.DXDatabaseTypePostgreSQL {
		return text
	}
	for i := range a.late {
		text = strings.ReplaceAll(text, lateMarker(i+1), fmt.Sprintf("$%d", len(a.args)+whereCount+i+1))
	}
	return text
}

// send returns the arguments in the order number gave them: the positional
// ones, then whereArgs, then the late ones.
func (a *modelArgs) send(whereArgs ...any) []any {
	out := make([]any, 0, len(a.args)+len(whereArgs)+len(a.late))
	out = append(out, a.args...)
	out = append(out, whereArgs...)
	return append(out, a.late...)
}
