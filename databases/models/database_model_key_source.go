package models

import (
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
// A key or salt bound on SQL Server is a named argument (@dxlib_key_N) kept
// apart in named: it goes after every positional argument, the caller's
// WHERE arguments of Update included, so the @pN a caller numbers after the
// SET arguments still name the same values.
type modelArgs struct {
	dbType base.DXDatabaseType
	next   int
	args   []any
	named  []any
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

// bindSecret adds a key or salt value and returns the expression that reads
// it. On SQL Server it is an NVARCHAR, the type the model's views decrypt
// with (CAST(SESSION_CONTEXT(...) AS NVARCHAR(MAX))): ENCRYPTBYPASSPHRASE
// derives a different key from a VARCHAR passphrase.
func (a *modelArgs) bindSecret(v string) string {
	if a.dbType == base.DXDatabaseTypeSQLServer {
		name := fmt.Sprintf("dxlib_key_%d", len(a.named)+1)
		a.named = append(a.named, sql.Named(name, v))
		return "CAST(@" + name + " AS NVARCHAR(MAX))"
	}
	return a.bind(v)
}

// all returns the positional arguments, then the named ones.
func (a *modelArgs) all() []any {
	out := make([]any, 0, len(a.args)+len(a.named))
	out = append(out, a.args...)
	return append(out, a.named...)
}
