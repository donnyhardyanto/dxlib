package models

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sort"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/types"
)

// ============================================================================
// Session Configuration Functions
// ============================================================================

// ValidateSessionConfigKey validates that a session config key contains only safe characters
// Allowed: alphanumeric, dots, underscores
// Returns error if the key contains unsafe characters
func ValidateSessionConfigKey(key string) error {
	if key == "" {
		return fmt.Errorf("session config key cannot be empty")
	}
	for i, c := range key {
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_') {
			return fmt.Errorf("session config key contains invalid character '%c' at position %d: only alphanumeric, dots, and underscores are allowed", c, i)
		}
	}
	// Key must not start with a number
	if key[0] >= '0' && key[0] <= '9' {
		return fmt.Errorf("session config key cannot start with a number")
	}
	return nil
}

// parseOracleKey splits a key like "app.encryption_key" into namespace and
// attribute for the Oracle context; db.OracleSessionContext is the one rule.
func parseOracleKey(key string) (namespace string, attribute string) {
	return db.OracleSessionContext(key)
}

// mariaDBSessionVariable is db.MariaDBSessionVariable, the one rule for the
// MariaDB user variable that holds a session config key (BUG-132); functions
// here whose parameter named db hides the package reach it through this name.
func mariaDBSessionVariable(key string) string {
	return db.MariaDBSessionVariable(key)
}

// BuildSetSessionConfigSQL generates a parameterized SQL query to set a session-level configuration variable.
// Returns the SQL string with placeholders and the corresponding args slice.
// PostgreSQL: SELECT set_config($1, $2, false)
// SQL Server: EXEC sp_set_session_context @key = @p1, @value = @p2
// Oracle: BEGIN DXLIB_CRYPTO.SET_CONTEXT_VALUE(:1, :2, :3); END; only the
// package a context is bound to may set it, so an anonymous block calling
// DBMS_SESSION.SET_CONTEXT fails with ORA-01031 (BUG-144); the package and
// its context come from OracleCryptoSetupStatements.
// MariaDB/MySQL: SET @varName = ?
// The key is checked with ValidateSessionConfigKey on every engine, since
// MariaDB writes it into the statement as the variable name (BUG-134); an
// invalid key or an unknown database type returns an error and no statement.
func BuildSetSessionConfigSQL(dbType base.DXDatabaseType, key string, value string) (string, []any, error) {
	if err := ValidateSessionConfigKey(key); err != nil {
		return "", nil, fmt.Errorf("BuildSetSessionConfigSQL: %w", err)
	}
	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return "SELECT set_config($1, $2, false)", []any{key, value}, nil
	case base.DXDatabaseTypeSQLServer:
		return "EXEC sp_set_session_context @key = @p1, @value = @p2", []any{key, value}, nil
	case base.DXDatabaseTypeOracle:
		namespace, attribute := parseOracleKey(key)
		return "BEGIN " + OracleCryptoPackage + ".SET_CONTEXT_VALUE(:1, :2, :3); END;", []any{namespace, attribute, value}, nil
	case base.DXDatabaseTypeMariaDB:
		// A user variable name cannot be bound; the key was validated above.
		varName := mariaDBSessionVariable(key)
		return fmt.Sprintf("SET @%s = ?", varName), []any{value}, nil
	default:
		return "", nil, fmt.Errorf("BuildSetSessionConfigSQL: unsupported database type %v for key %s", dbType, key)
	}
}

// BuildGetSessionConfigExpr returns the SQL expression to retrieve a session configuration value.
// The key is validated first to prevent SQL injection (key must be literal in view DDL).
// PostgreSQL: current_setting('app.key')
// SQL Server: CAST(SESSION_CONTEXT(N'key') AS NVARCHAR(MAX))
// Oracle: SYS_CONTEXT('APP_CTX', 'key', 4000); without the length SYS_CONTEXT
// returns at most 256 bytes, and a longer key would be cut.
// MariaDB/MySQL: @key
func BuildGetSessionConfigExpr(dbType base.DXDatabaseType, key string) (string, error) {
	if err := ValidateSessionConfigKey(key); err != nil {
		return "", fmt.Errorf("BuildGetSessionConfigExpr: %w", err)
	}
	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return fmt.Sprintf("current_setting('%s')", key), nil
	case base.DXDatabaseTypeSQLServer:
		return fmt.Sprintf("CAST(SESSION_CONTEXT(N'%s') AS NVARCHAR(MAX))", key), nil
	case base.DXDatabaseTypeOracle:
		namespace, attribute := parseOracleKey(key)
		return fmt.Sprintf("SYS_CONTEXT('%s', '%s', 4000)", namespace, attribute), nil
	case base.DXDatabaseTypeMariaDB:
		varName := mariaDBSessionVariable(key)
		return fmt.Sprintf("@%s", varName), nil
	default:
		return fmt.Sprintf("'%s'", key), nil
	}
}

// BuildGetSessionConfigSQL generates a parameterized SQL query to retrieve a session configuration value.
// Returns the SQL string with placeholders and the corresponding args slice.
// PostgreSQL: SELECT current_setting($1)
// SQL Server: SELECT CAST(SESSION_CONTEXT(@p1) AS NVARCHAR(MAX))
// Oracle: SELECT SYS_CONTEXT(:1, :2, 4000) FROM DUAL
// MariaDB/MySQL: SELECT @varName
// The key is checked with ValidateSessionConfigKey on every engine, since
// MariaDB writes it into the statement as the variable name (BUG-134); an
// invalid key or an unknown database type returns an error and no statement.
func BuildGetSessionConfigSQL(dbType base.DXDatabaseType, key string) (string, []any, error) {
	if err := ValidateSessionConfigKey(key); err != nil {
		return "", nil, fmt.Errorf("BuildGetSessionConfigSQL: %w", err)
	}
	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return "SELECT current_setting($1)", []any{key}, nil
	case base.DXDatabaseTypeSQLServer:
		return "SELECT CAST(SESSION_CONTEXT(@p1) AS NVARCHAR(MAX))", []any{key}, nil
	case base.DXDatabaseTypeOracle:
		namespace, attribute := parseOracleKey(key)
		return "SELECT SYS_CONTEXT(:1, :2, 4000) FROM DUAL", []any{namespace, attribute}, nil
	case base.DXDatabaseTypeMariaDB:
		// A user variable name cannot be bound; the key was validated above.
		varName := mariaDBSessionVariable(key)
		return fmt.Sprintf("SELECT @%s", varName), nil, nil
	default:
		return "", nil, fmt.Errorf("BuildGetSessionConfigSQL: unsupported database type %v for key %s", dbType, key)
	}
}

// SQLExecutor is what the model's statements run on: *sql.DB, *sql.Conn and
// *sql.Tx all satisfy it. A statement that reads a session setting (a model
// view, or a key source DbSessionCurrentSetting) must run on the *sql.Conn or
// *sql.Tx the setting was made on: see WithSessionConfig (BUG-146).
type SQLExecutor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// WithSessionConfig takes one connection from db, sets each of settings (key
// to value) on it, and runs fn with that connection; every statement that
// reads the settings must run on conn, not on db. When fn returns, the
// settings are set to NULL again before the connection goes back to the pool,
// so no later user of the pool reads them by chance; if that fails (a
// cancelled ctx, say) the connection is closed instead of being reused.
//
// A setting made through a *sql.DB is not reliable (BUG-146): it lands on
// whichever pooled connection database/sql hands out, which the next
// statement may not use, and go-mssqldb resets the session
// (sp_reset_connection) each time the pool hands a connection out again, so
// SESSION_CONTEXT reads NULL and a model view decrypts every row to NULL.
//
// On PostgreSQL a setting set back to NULL reads as an empty string, not as
// "unrecognized configuration parameter"; on MariaDB, SQL Server and Oracle
// it reads as NULL, as on a new session.
func WithSessionConfig(ctx context.Context, db *sql.DB, dbType base.DXDatabaseType, settings map[string]string, fn func(conn *sql.Conn) error) (err error) {
	keys := make([]string, 0, len(settings))
	for k := range settings {
		// Refuses an invalid key or an unknown engine before a connection
		// is taken.
		if _, _, err := BuildSetSessionConfigSQL(dbType, k, ""); err != nil {
			return fmt.Errorf("WithSessionConfig: %w", err)
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)

	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("WithSessionConfig: take a connection from the pool: %w", err)
	}
	defer func() {
		if clearErr := clearSessionConfig(ctx, conn, dbType, keys); clearErr != nil {
			// Never give a connection that may still hold a setting back to
			// the pool: driver.ErrBadConn from Raw discards it.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			if err == nil {
				err = fmt.Errorf("WithSessionConfig: the connection was closed, since its settings could not be cleared: %w", clearErr)
			}
		}
		if closeErr := conn.Close(); closeErr != nil && err == nil && !errors.Is(closeErr, sql.ErrConnDone) {
			err = fmt.Errorf("WithSessionConfig: give the connection back to the pool: %w", closeErr)
		}
	}()

	for _, k := range keys {
		if err := SetSessionConfig(ctx, conn, dbType, k, settings[k]); err != nil {
			return fmt.Errorf("WithSessionConfig: set %s: %w", k, err)
		}
	}
	return fn(conn)
}

// clearSessionConfig sets each key back to NULL on conn.
func clearSessionConfig(ctx context.Context, conn *sql.Conn, dbType base.DXDatabaseType, keys []string) error {
	for _, k := range keys {
		s, args, err := BuildSetSessionConfigSQL(dbType, k, "")
		if err != nil {
			return err
		}
		// The value is the last argument on every engine.
		args[len(args)-1] = nil
		if _, err := conn.ExecContext(ctx, s, args...); err != nil {
			return fmt.Errorf("clear %s: %w", k, err)
		}
	}
	return nil
}

// SetSessionConfig sets a session configuration value on conn, a connection
// held from the pool: the setting holds only for statements run on conn
// (BUG-146). WithSessionConfig holds the connection, sets the values and
// clears them again; use this one only when the caller holds conn itself.
// The key is validated and the value bound, as BuildSetSessionConfigSQL does.
func SetSessionConfig(ctx context.Context, conn *sql.Conn, dbType base.DXDatabaseType, key string, value string) error {
	s, args, err := BuildSetSessionConfigSQL(dbType, key, value)
	if err != nil {
		return fmt.Errorf("SetSessionConfig: %w", err)
	}
	_, err = conn.ExecContext(ctx, s, args...)
	return err
}

// GetSessionConfig reads a session configuration value on conn, the
// connection it was set on (BUG-146); a value not set reads as "".
func GetSessionConfig(ctx context.Context, conn *sql.Conn, dbType base.DXDatabaseType, key string) (string, error) {
	s, args, err := BuildGetSessionConfigSQL(dbType, key)
	if err != nil {
		return "", fmt.Errorf("GetSessionConfig: %w", err)
	}
	var value sql.NullString
	if err := conn.QueryRowContext(ctx, s, args...).Scan(&value); err != nil {
		return "", err
	}
	if !value.Valid {
		return "", nil
	}
	return value.String, nil
}

// BuildCreateContextDDL generates DDL to create the application context (required for Oracle)
// For other databases, this returns an empty string or comment. On Oracle the
// context is bound to the package DXLIB_CRYPTO, which sets it
// (SET_CONTEXT_VALUE), and is local to each session: a context ACCESSED
// GLOBALLY would share the key between sessions (BUG-144).
// OracleCryptoSetupStatements includes it.
func BuildCreateContextDDL(dbType base.DXDatabaseType, namespace string) string {
	switch dbType {
	case base.DXDatabaseTypeOracle:
		// Oracle requires creating a context before using it
		return fmt.Sprintf("CREATE OR REPLACE CONTEXT %s USING %s;\n", oracleContextName(namespace), OracleCryptoPackage)
	case base.DXDatabaseTypePostgreSQL:
		// PostgreSQL doesn't require pre-creation for custom GUC variables,
		// But you may need to add to postgresql.conf: custom_variable_classes = 'app'
		return fmt.Sprintf("-- PostgreSQL: Ensure '%s' namespace is allowed in postgresql.conf\n-- Add: custom_variable_classes = '%s'\n", namespace, namespace)
	default:
		return ""
	}
}

// ============================================================================
// UID/Unique ID Default Expression Functions
// ============================================================================

// BuildUIDDefaultExpr generates a databases-specific default expression for unique ID generation
// Format: hex(timestamp_microseconds) + uuid
func BuildUIDDefaultExpr(dbType base.DXDatabaseType) string {
	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return types.UIDDefaultExprPostgreSQL
	case base.DXDatabaseTypeSQLServer:
		return types.UIDDefaultExprSQLServer
	case base.DXDatabaseTypeOracle:
		return types.UIDDefaultExprOracle
	case base.DXDatabaseTypeMariaDB:
		return types.UIDDefaultExprMariaDB
	default:
		return types.UIDDefaultExprPostgreSQL
	}
}
