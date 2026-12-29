package databases

import (
	"fmt"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/databases/models"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/log"
)

// TxSetSessionKey sets a session-level configuration key in the transaction
//
// Parameters:
//   - dbType: databases type (PostgreSQL, SQLServer, Oracle, MariaDB)
//   - sourceType: where to get the value from
//   - sourceValue: meaning depends on sourceType:
//   - ModelDBKeySourceRaw: the actual value to set
//   - ModelDBKeySourceEnv: environment variable name
//   - ModelDBKeySourceConfig: config key name (format: "configName.keyPath")
//   - ModelDBKeySourceSecureMemory: secure memory key
//   - sessionKey: the databases session config key name (e.g., "app.encryption_key")
//
// An empty value of any source but ModelDBKeySourceRaw is an error, and nothing
// is set.
func (dtx *DXDatabaseTx) TxSetSessionKey(dbType base.DXDatabaseType, sourceType models.ModelDBKeySource, sourceValue string, sessionKey string) error {
	// For key source Raw, sourceValue is the key itself: the log lines name
	// the source without it.
	source := sourceForLog(sourceType, sourceValue)

	// Get the value based on source type
	value, err := resolveKeyValue(sourceType, sourceValue)
	if err != nil {
		log.Log.Errorf(err, "TxSetSessionKey: failed to resolve value for session key %s from source %s (type=%d)", sessionKey, source, sourceType)
		return errors.Wrapf(err, "TX_SET_SESSION_KEY_RESOLVE_VALUE_ERROR:%s", sessionKey)
	}

	// An empty key or salt encrypts and hashes without a secret. Only a caller
	// that gives the value itself can ask for it, to clear the setting.
	if value == "" && sourceType != models.ModelDBKeySourceRaw {
		err := errors.Errorf("TX_SET_SESSION_KEY_VALUE_IS_EMPTY:%s: the value of %s is empty; store the key or salt there before the first statement that needs it", sessionKey, source)
		log.Log.Errorf(err, "TxSetSessionKey: refused an empty value for session key %s from source %s (type=%d)", sessionKey, source, sourceType)
		return err
	}

	// Log value status (not the actual value for security)
	if value == "" {
		log.Log.Warnf("TxSetSessionKey: resolved value is EMPTY for session key %s from source %s", sessionKey, source)
	} else {
		log.Log.Debugf("TxSetSessionKey: resolved value (len=%d) for session key %s from source %s", len(value), sessionKey, source)
	}

	// Validate session key
	if err := models.ValidateSessionConfigKey(sessionKey); err != nil {
		return errors.Wrapf(err, "TX_SET_SESSION_KEY_INVALID_SESSION_KEY:%s", sessionKey)
	}

	// Set the session config on the transaction
	err = txSetSessionConfig(dtx, dbType, sessionKey, value)
	if err != nil {
		log.Log.Errorf(err, "TxSetSessionKey: failed to set session config %s", sessionKey)
		return errors.Wrapf(err, "TX_SET_SESSION_KEY_SET_CONFIG_ERROR:%s", sessionKey)
	}

	log.Log.Debugf("TxSetSessionKey: successfully set session key %s", sessionKey)
	return nil
}

// txSetSessionConfig executes the SET command on a transaction
func txSetSessionConfig(dtx *DXDatabaseTx, dbType base.DXDatabaseType, key string, value string) error {
	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		// Use set_config() function which accepts parameters
		_, err := dtx.Tx.Exec("SELECT set_config($1, $2, true)", key, value)
		return err
	case base.DXDatabaseTypeSQLServer:
		// sp_set_session_context accepts parameters
		_, err := dtx.Tx.Exec("EXEC sp_set_session_context @key = @p1, @value = @p2", key, value)
		return err
	case base.DXDatabaseTypeOracle:
		// Only the package a context is bound to may set it: an anonymous
		// block calling DBMS_SESSION.SET_CONTEXT fails with ORA-01031
		// (BUG-150). The context is bound to DXLIB_CRYPTO, which sets it
		// through SET_CONTEXT_VALUE, as models.BuildSetSessionConfigSQL
		// does; the package and its context come from
		// models.OracleCryptoSetupStatements.
		query, args, err := models.BuildSetSessionConfigSQL(dbType, key, value)
		if err != nil {
			return err
		}
		_, err = dtx.Tx.Exec(query, args...)
		return err
	case base.DXDatabaseTypeMariaDB:
		// MySQL/MariaDB: use prepared statement
		varName := db.MariaDBSessionVariable(key)
		if err := models.ValidateSessionConfigKey(varName); err != nil {
			return fmt.Errorf("invalid transformed variable name: %w", err)
		}
		query := fmt.Sprintf("SET @%s = ?", varName)
		_, err := dtx.Tx.Exec(query, value)
		return err
	default:
		return fmt.Errorf("unsupported databases type for TxSetSessionKey: %v", dbType)
	}
}

// TxSetSessionKeyFromSecureMemory is a convenience method to set session key from secure memory
// This simplifies the common case of loading encryption keys from secure memory into DB session
// DatabaseType is obtained from dtx.Database.DatabaseType
//
// Parameters:
//   - secureMemoryKey: the key name in secure memory (previously stored via secure_memory.Manager.StoreEnclave)
//   - sessionKey: the databases session config key name (e.g., "app.encryption_key")
func (dtx *DXDatabaseTx) TxSetSessionKeyFromSecureMemory(secureMemoryKey string, sessionKey string) error {
	return dtx.TxSetSessionKey(dtx.Database.DatabaseType, models.ModelDBKeySourceSecureMemory, secureMemoryKey, sessionKey)
}

// sourceForLog names a key source for a log line. For ModelDBKeySourceRaw
// the source value is the key itself, so it is never shown.
func sourceForLog(sourceType models.ModelDBKeySource, sourceValue string) string {
	if sourceType == models.ModelDBKeySourceRaw {
		return "<raw key, not shown>"
	}
	return sourceValue
}

// resolveKeyValue gets the actual value based on source type, by the same
// rule the model's encrypted insert and update use (BUG-133).
func resolveKeyValue(sourceType models.ModelDBKeySource, sourceValue string) (string, error) {
	return models.ResolveKeySourceValue(sourceType, sourceValue)
}
