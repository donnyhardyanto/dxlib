package db

import (
	"fmt"
	"strings"

	"github.com/donnyhardyanto/dxlib/base"
)

// OracleSessionContext maps a session config key such as "app.encryption_key"
// to the Oracle application context that holds it: the part before the first
// dot, upper-cased, plus "_CTX" is the namespace ("APP_CTX"), the rest is the
// attribute ("encryption_key"); a key without a dot lives in APP_CTX under its
// own name. TxSetSessionKey writes the key there through
// DXLIB_CRYPTO.SET_CONTEXT_VALUE, the package the context is bound to
// (BUG-150), and every reader (SessionKeyExpression, the databases package's encrypted
// statements, models.BuildGetSessionConfigExpr and the model DDL) reads it back
// with SYS_CONTEXT on the same pair (BUG-032).
func OracleSessionContext(key string) (namespace string, attribute string) {
	parts := strings.SplitN(key, ".", 2)
	if len(parts) == 2 {
		return strings.ToUpper(parts[0]) + "_CTX", parts[1]
	}
	return "APP_CTX", key
}

// MariaDBSessionVariable maps a session config key such as
// "app.encryption_key" to the MariaDB user variable that holds it,
// "app_encryption_key" (written @app_encryption_key). An unquoted @name may
// hold a dot, so @app.encryption_key and @app_encryption_key are two
// different variables, and reading one while the other is set gives NULL;
// this rule picks the one every writer sets. Every writer (TxSetSessionKey,
// models.SetSessionConfig, models.BuildSetSessionConfigSQL) and every reader
// (SessionKeyExpression, the databases package's encrypted statements, the
// model's views and its encrypted insert and update) use this one rule
// (BUG-132).
func MariaDBSessionVariable(key string) string {
	return strings.ReplaceAll(key, ".", "_")
}

// OracleSessionKeyExpression is the SYS_CONTEXT read of key, in the context
// OracleSessionContext names, with the length 4000: without it SYS_CONTEXT
// returns at most 256 bytes, and a longer key or salt would be cut.
func OracleSessionKeyExpression(key string) string {
	namespace, attribute := OracleSessionContext(key)
	return fmt.Sprintf("SYS_CONTEXT('%s', '%s', 4000)", namespace, attribute)
}

// OracleCryptoPackage is the PL/SQL package that encrypts and decrypts on
// Oracle; models.OracleCryptoPackage names the same package.
const OracleCryptoPackage = "DXLIB_CRYPTO"

// SessionKeyExpression returns database-specific session key retrieval expression
func SessionKeyExpression(dbType base.DXDatabaseType, sessionKey string) string {
	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return fmt.Sprintf("current_setting('%s')", sessionKey)
	case base.DXDatabaseTypeSQLServer:
		return fmt.Sprintf("CAST(SESSION_CONTEXT(N'%s') AS NVARCHAR(MAX))", sessionKey)
	case base.DXDatabaseTypeOracle:
		return OracleSessionKeyExpression(sessionKey)
	case base.DXDatabaseTypeMariaDB:
		return "@" + MariaDBSessionVariable(sessionKey)
	default:
		return fmt.Sprintf("'%s'", sessionKey)
	}
}

// DecryptExpression returns database-specific decryption SQL expression
func DecryptExpression(dbType base.DXDatabaseType, fieldName string, sessionKey string) string {
	keyExpr := SessionKeyExpression(dbType, sessionKey)

	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return fmt.Sprintf("pgp_sym_decrypt(%s, %s)", fieldName, keyExpr)
	case base.DXDatabaseTypeSQLServer:
		return fmt.Sprintf("CONVERT(NVARCHAR(MAX), DECRYPTBYPASSPHRASE(%s, %s))", keyExpr, fieldName)
	case base.DXDatabaseTypeOracle:
		// DXLIB_CRYPTO, the PL/SQL package databases/models creates
		// (models.OracleCryptoSetupStatements), decrypts the format its
		// ENCRYPT writes and refuses a wrong key (ORA-20144), a plain value
		// (ORA-20145) and no key (ORA-20146) (BUG-151). The name is written
		// here since this package cannot import databases/models.
		return fmt.Sprintf("%s.DECRYPT(%s, %s)", OracleCryptoPackage, fieldName, keyExpr)
	case base.DXDatabaseTypeMariaDB:
		return fmt.Sprintf("AES_DECRYPT(%s, %s)", fieldName, keyExpr)
	default:
		return fieldName
	}
}
