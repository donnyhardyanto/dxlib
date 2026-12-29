package tables

import (
	"fmt"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
)

// Encryption Column Definition

// EncryptionColumn defines encryption config for a single column with its value.
// Used for INSERT/UPDATE (encryption) and SELECT (decryption).
type EncryptionColumn struct {
	FieldName          string                      // actual DB column name (e.g., "fullname_encrypted")
	DataFieldName      string                      // field name in data JSON for INSERT/UPDATE (e.g., "fullname")
	AliasName          string                      // output alias for SELECT (e.g., "fullname")
	Value              any                         // plaintext value to encrypt (for INSERT/UPDATE only)
	EncryptionKeyDef   *databases.EncryptionKeyDef // encryption key definition (must not be nil when used)
	HashFieldName      string                      // optional: hash field for searchable hash (e.g., "fullname_hash")
	HashSaltMemoryKey  string                      // optional: secure memory key for hash salt
	HashSaltSessionKey string                      // optional: DB session key for hash salt (e.g., "app.hash_salt")
	ViewHasDecrypt     bool                        // true = view already has pgp_sym_decrypt, just set session key and select AliasName
}

// Internal Shared Helper Functions

// setSessionKeysForEncryption sets all unique session keys from secure memory
func setSessionKeysForEncryption(dtx *databases.DXDatabaseTx, encryptionColumns []EncryptionColumn) error {
	// Collect unique session keys to set
	sessionKeys := make(map[string]string) // sessionKey -> secureMemoryKey

	for _, col := range encryptionColumns {
		if col.EncryptionKeyDef != nil && col.EncryptionKeyDef.SecureMemoryKey != "" && col.EncryptionKeyDef.SessionKey != "" {
			sessionKeys[col.EncryptionKeyDef.SessionKey] = col.EncryptionKeyDef.SecureMemoryKey
		}
		if col.HashSaltMemoryKey != "" && col.HashSaltSessionKey != "" {
			sessionKeys[col.HashSaltSessionKey] = col.HashSaltMemoryKey
		}
	}

	// Set each session key
	for sessionKey, memoryKey := range sessionKeys {
		if err := dtx.TxSetSessionKeyFromSecureMemory(memoryKey, sessionKey); err != nil {
			return errors.Wrapf(err, "ENCRYPTED_INSERT_SET_SESSION_KEY_ERROR:%s", sessionKey)
		}
	}

	return nil
}

// placeholder returns databases-specific placeholder
func placeholder(dbType base.DXDatabaseType, index int) string {
	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return fmt.Sprintf("$%d", index)
	case base.DXDatabaseTypeSQLServer:
		return fmt.Sprintf("@p%d", index)
	case base.DXDatabaseTypeOracle:
		return fmt.Sprintf(":%d", index)
	default:
		return "?"
	}
}

// encryptExpression returns databases-specific encryption SQL expression
func encryptExpression(dbType base.DXDatabaseType, argIndex int, sessionKey string) string {
	ph := placeholder(dbType, argIndex)
	keyExpr := db.SessionKeyExpression(dbType, sessionKey)

	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return fmt.Sprintf("pgp_sym_encrypt(%s, %s)", ph, keyExpr)
	case base.DXDatabaseTypeSQLServer:
		return fmt.Sprintf("ENCRYPTBYPASSPHRASE(%s, %s)", keyExpr, ph)
	case base.DXDatabaseTypeOracle:
		// The package of databases/models, as databases and db.DecryptExpression,
		// which reads these columns, use it (BUG-153, BUG-151).
		return fmt.Sprintf("%s.ENCRYPT(%s, %s)", db.OracleCryptoPackage, ph, keyExpr)
	case base.DXDatabaseTypeMariaDB:
		return fmt.Sprintf("AES_ENCRYPT(%s, %s)", ph, keyExpr)
	default:
		return ph
	}
}

// hashExpression returns databases-specific hash SQL expression with optional salt
func hashExpression(dbType base.DXDatabaseType, argIndex int, saltSessionKey string) string {
	return hashExpressionOf(dbType, placeholder(dbType, argIndex), saltSessionKey)
}

// hashExpressionOf is hashExpression for the placeholder ph, so a search that
// binds a name compares with the same hash that the write stores.
func hashExpressionOf(dbType base.DXDatabaseType, ph string, saltSessionKey string) string {
	valueExpr := ph
	if saltSessionKey != "" {
		saltExpr := db.SessionKeyExpression(dbType, saltSessionKey)
		valueExpr = concatExpression(dbType, saltExpr, ph)
	}

	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return fmt.Sprintf("digest(%s, 'sha256')", valueExpr)
	case base.DXDatabaseTypeSQLServer:
		return fmt.Sprintf("HASHBYTES('SHA2_256', %s)", valueExpr)
	case base.DXDatabaseTypeOracle:
		return fmt.Sprintf("DBMS_CRYPTO.HASH(UTL_RAW.CAST_TO_RAW(%s), 4)", valueExpr)
	case base.DXDatabaseTypeMariaDB:
		return fmt.Sprintf("SHA2(%s, 256)", valueExpr)
	default:
		return ph
	}
}

// concatExpression returns databases-specific string concatenation. CONCAT of
// PostgreSQL takes any type, so the server cannot type a bound value in it.
func concatExpression(dbType base.DXDatabaseType, expr1, expr2 string) string {
	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return fmt.Sprintf("CONCAT(%s, CAST(%s AS text))", expr1, expr2)
	case base.DXDatabaseTypeOracle:
		return fmt.Sprintf("(%s || %s)", expr1, expr2)
	default:
		return fmt.Sprintf("CONCAT(%s, %s)", expr1, expr2)
	}
}

// checkEncryptedWriteNames refuses, before anything is sent, a table, data,
// encrypted column, WHERE or RETURNING name that is not an identifier of the
// engine, and an encrypted column without its key. The encrypted insert and
// update write these names into the SQL as they are, and data can come from a
// request body. A WHERE entry whose value is a db.SQLExpression is written as
// the expression alone, so its key is not checked.
func checkEncryptedWriteNames(dbType base.DXDatabaseType, tableName string, data utils.JSON, encryptionColumns []EncryptionColumn, where utils.JSON, returningFieldNames []string) error {
	check := func(what, name string) error {
		if err := db.CheckIdentifier(dbType, name); err != nil {
			return errors.Wrapf(err, "INVALID_ENCRYPTED_STATEMENT_%s_NAME:%q", what, name)
		}
		return nil
	}
	if err := check("TABLE", tableName); err != nil {
		return err
	}
	for fieldName := range data {
		if err := check("FIELD", fieldName); err != nil {
			return err
		}
	}
	for _, col := range encryptionColumns {
		if err := check("FIELD", col.FieldName); err != nil {
			return err
		}
		if col.HashFieldName != "" {
			if err := check("FIELD", col.HashFieldName); err != nil {
				return err
			}
		}
		if col.EncryptionKeyDef == nil {
			return errors.Errorf("ENCRYPTION_COLUMN_WITHOUT_KEY_DEF:%s", col.FieldName)
		}
	}
	for fieldName, value := range where {
		if _, ok := value.(db.SQLExpression); ok {
			continue
		}
		if err := check("WHERE_FIELD", fieldName); err != nil {
			return err
		}
	}
	for _, fieldName := range returningFieldNames {
		if err := check("RETURNING_FIELD", fieldName); err != nil {
			return err
		}
	}
	return nil
}
