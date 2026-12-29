package databases

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/databases/models"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
)

// ============================================================================
// Encryption Key / Column Definitions
// ============================================================================

// EncryptionKeyDef defines a session key needed for encryption/decryption operations.
// Use this when you only need the session key set (e.g., views that already handle decryption).
type EncryptionKeyDef struct {
	SecureMemoryKey string // key name in secure memory
	SessionKey      string // DB session key name
}

// EncryptionColumnDef defines encryption config for a single column.
// Used for INSERT/UPDATE (encryption) and SELECT (decryption).
// Each usage context reads only the fields it needs; unused fields are ignored.
type EncryptionColumnDef struct {
	FieldName          string            // DB column name (e.g., "fullname_encrypted")
	DataFieldName      string            // field name in data JSON for INSERT/UPDATE (e.g., "fullname")
	AliasName          string            // output alias for SELECT decryption (e.g., "fullname")
	EncryptionKeyDef   *EncryptionKeyDef // encryption key definition (must not be nil when used)
	HashFieldName      string            // optional: hash field for searchable hash
	HashSaltMemoryKey  string            // optional: secure memory key for hash salt
	HashSaltSessionKey string            // optional: DB session key for hash salt
	ViewHasDecrypt     bool              // true = view already has pgp_sym_decrypt, just set session key
}

// ============================================================================
// DXDatabaseTx Encrypted Insert
// ============================================================================

// InsertWithEncryption inserts with encrypted columns
// Automatically sets session keys and builds encryption expressions.
// On Oracle, returningFieldNames must be empty (refuseOracleReturning).
func (dtx *DXDatabaseTx) InsertWithEncryption(
	tableName string,
	data utils.JSON,
	encryptionColumnDefs []EncryptionColumnDef,
	returningFieldNames []string,
) (sql.Result, utils.JSON, error) {
	dbType := dtx.Database.DatabaseType
	if err := refuseOracleReturning(dbType, "INSERT", tableName, returningFieldNames); err != nil {
		return nil, nil, err
	}

	// Set session keys
	if err := dtx.setEncryptionSessionKeys(encryptionColumnDefs); err != nil {
		return nil, nil, err
	}

	// Build INSERT
	return dtx.executeEncryptedInsert(tableName, dbType, data, encryptionColumnDefs, returningFieldNames)
}

// ============================================================================
// DXDatabaseTx Encrypted Update
// ============================================================================

// UpdateWithEncryption updates with encrypted columns.
// On Oracle, returningFieldNames must be empty (refuseOracleReturning).
func (dtx *DXDatabaseTx) UpdateWithEncryption(
	tableName string,
	data utils.JSON,
	encryptionColumnDefs []EncryptionColumnDef,
	where utils.JSON,
	returningFieldNames []string,
) (sql.Result, []utils.JSON, error) {
	dbType := dtx.Database.DatabaseType
	if err := refuseOracleReturning(dbType, "UPDATE", tableName, returningFieldNames); err != nil {
		return nil, nil, err
	}

	// Set session keys
	if err := dtx.setEncryptionSessionKeys(encryptionColumnDefs); err != nil {
		return nil, nil, err
	}

	// Build UPDATE
	return dtx.executeEncryptedUpdate(tableName, dbType, data, encryptionColumnDefs, where, returningFieldNames)
}

// ============================================================================
// DXDatabaseTx Encrypted Select
// ============================================================================

// SelectWithEncryption selects with decrypted columns
func (dtx *DXDatabaseTx) SelectWithEncryption(
	tableName string,
	columns []string,
	encryptionColumnDefs []EncryptionColumnDef,
	where utils.JSON,
	orderBy *string,
	limit *int,
) ([]utils.JSON, error) {
	dbType := dtx.Database.DatabaseType

	// Set session keys
	if err := dtx.setDecryptionSessionKeys(encryptionColumnDefs); err != nil {
		return nil, err
	}

	// Build SELECT
	return dtx.executeEncryptedSelect(tableName, dbType, columns, encryptionColumnDefs, where, orderBy, limit)
}

// SelectOneWithEncryption selects one row with decrypted columns
func (dtx *DXDatabaseTx) SelectOneWithEncryption(
	tableName string,
	columns []string,
	encryptionColumnDefs []EncryptionColumnDef,
	where utils.JSON,
) (utils.JSON, error) {
	limit := 1
	rows, err := dtx.SelectWithEncryption(tableName, columns, encryptionColumnDefs, where, nil, &limit)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	return rows[0], nil
}

// ============================================================================
// DXDatabaseTx One-time Oracle Step
// ============================================================================

// TxEncryptOraclePlainRows is the one-time step for an Oracle table that
// InsertWithEncryption, UpdateWithEncryption or the tables package wrote
// before BUG-151 was fixed, when its encrypted columns held the plain value's
// bytes. It sets each column's key in the transaction's session from secure
// memory, as SelectWithEncryption does, then encrypts every plain value of
// each encrypted column of encryptionColumnDefs (models.EncryptOraclePlainColumns)
// and returns how many column values it encrypted. A definition with
// ViewHasDecrypt names a view's column and is skipped.
//
// It is safe to run twice: a value already encrypted with the key is left
// alone. A value in the encrypted format that the key does not verify stops
// it before anything changes (MODEL_ORACLE_ENCRYPTED_ROWS_DO_NOT_VERIFY);
// roll the transaction back then. Stop the writers, run it, commit, then
// start the upgraded writers. The salted hash columns are not touched: their
// bytes do not change with this fix.
func (dtx *DXDatabaseTx) TxEncryptOraclePlainRows(tableName string, encryptionColumnDefs []EncryptionColumnDef) (int64, error) {
	dbType := dtx.Database.DatabaseType
	if dbType != base.DXDatabaseTypeOracle {
		return 0, errors.Errorf("ENCRYPT_ORACLE_PLAIN_ROWS_NOT_ORACLE: table=%s engine=%s: the step is for Oracle only", tableName, dbType.String())
	}
	if err := checkEncryptedNames(dbType, "table", tableName); err != nil {
		return 0, err
	}
	var columns []models.OracleSessionKeyColumn
	var keyDefs []EncryptionColumnDef
	for _, def := range encryptionColumnDefs {
		if def.ViewHasDecrypt {
			continue
		}
		if err := checkEncryptedNames(dbType, "encrypted field", def.FieldName); err != nil {
			return 0, err
		}
		if def.EncryptionKeyDef == nil || def.EncryptionKeyDef.SessionKey == "" {
			return 0, errors.Errorf("ENCRYPTION_COLUMN_DEF_WITHOUT_KEY:%q", def.FieldName)
		}
		columns = append(columns, models.OracleSessionKeyColumn{Column: def.FieldName, SessionKey: def.EncryptionKeyDef.SessionKey})
		keyDefs = append(keyDefs, def)
	}
	if len(columns) == 0 {
		return 0, nil
	}
	if err := dtx.setDecryptionSessionKeys(keyDefs); err != nil {
		return 0, err
	}
	ctx := dtx.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	n, err := models.EncryptOraclePlainColumns(ctx, dtx.Tx, tableName, columns)
	if err != nil {
		return 0, errors.Wrapf(err, "TX_ENCRYPT_ORACLE_PLAIN_ROWS_ERROR:%s", tableName)
	}
	return n, nil
}

// ============================================================================
// Internal: Session Key Setup
// ============================================================================

func (dtx *DXDatabaseTx) setEncryptionSessionKeys(encryptionColumnDefs []EncryptionColumnDef) error {
	sessionKeys := make(map[string]string)

	for _, def := range encryptionColumnDefs {
		if def.EncryptionKeyDef != nil && def.EncryptionKeyDef.SecureMemoryKey != "" && def.EncryptionKeyDef.SessionKey != "" {
			sessionKeys[def.EncryptionKeyDef.SessionKey] = def.EncryptionKeyDef.SecureMemoryKey
		}
		if def.HashSaltMemoryKey != "" && def.HashSaltSessionKey != "" {
			sessionKeys[def.HashSaltSessionKey] = def.HashSaltMemoryKey
		}
	}

	for sessionKey, memoryKey := range sessionKeys {
		if err := dtx.TxSetSessionKeyFromSecureMemory(memoryKey, sessionKey); err != nil {
			return errors.Wrapf(err, "SET_ENCRYPTION_SESSION_KEY_ERROR:%s", sessionKey)
		}
	}

	return nil
}

func (dtx *DXDatabaseTx) setDecryptionSessionKeys(encryptionColumnDefs []EncryptionColumnDef) error {
	sessionKeys := make(map[string]string)

	for _, def := range encryptionColumnDefs {
		if def.EncryptionKeyDef != nil && def.EncryptionKeyDef.SecureMemoryKey != "" && def.EncryptionKeyDef.SessionKey != "" {
			sessionKeys[def.EncryptionKeyDef.SessionKey] = def.EncryptionKeyDef.SecureMemoryKey
		}
	}

	for sessionKey, memoryKey := range sessionKeys {
		if err := dtx.TxSetSessionKeyFromSecureMemory(memoryKey, sessionKey); err != nil {
			return errors.Wrapf(err, "SET_DECRYPTION_SESSION_KEY_ERROR:%s", sessionKey)
		}
	}

	return nil
}

// ============================================================================
// Internal: Execute Encrypted Insert
// ============================================================================

func (dtx *DXDatabaseTx) executeEncryptedInsert(
	tableName string,
	dbType base.DXDatabaseType,
	data utils.JSON,
	encryptionColumnDefs []EncryptionColumnDef,
	returningFieldNames []string,
) (sql.Result, utils.JSON, error) {

	if err := checkEncryptedNames(dbType, "table", tableName); err != nil {
		return nil, nil, err
	}
	if err := checkEncryptedNames(dbType, "RETURNING field", returningFieldNames...); err != nil {
		return nil, nil, err
	}
	if err := checkEncryptionDefs(dbType, encryptionColumnDefs, data, false); err != nil {
		return nil, nil, err
	}

	var columns []string
	var placeholders []string
	var args []any
	argIndex := 1

	// Build map of encrypted data field names for exclusion
	encryptedDataFields := make(map[string]bool)
	for _, def := range encryptionColumnDefs {
		encryptedDataFields[def.DataFieldName] = true
	}

	// Add regular columns (excluding encrypted data fields)
	for fieldName, value := range data {
		if encryptedDataFields[fieldName] {
			continue // Skip - will be handled by encrypted defs
		}
		if err := checkEncryptedNames(dbType, "field", fieldName); err != nil {
			return nil, nil, err
		}
		columns = append(columns, fieldName)
		placeholders = append(placeholders, placeholder(dbType, argIndex))
		args = append(args, value)
		argIndex++
	}

	// Add encrypted columns
	for _, def := range encryptionColumnDefs {
		value, ok := data[def.DataFieldName]
		if !ok {
			continue // No value provided
		}

		// Encrypted field
		columns = append(columns, def.FieldName)
		placeholders = append(placeholders, encryptExpr(dbType, argIndex, def.EncryptionKeyDef.SessionKey))
		args = append(args, value)
		argIndex++

		// Hash field (if specified)
		if def.HashFieldName != "" {
			columns = append(columns, def.HashFieldName)
			placeholders = append(placeholders, hashExpr(dbType, argIndex, def.HashSaltSessionKey))
			args = append(args, value)
			argIndex++
		}
	}

	// Build INSERT SQL
	sqlStr := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)",
		tableName,
		strings.Join(columns, ", "),
		strings.Join(placeholders, ", "),
	)

	// Add RETURNING clause
	if len(returningFieldNames) > 0 {
		sqlStr += " RETURNING " + strings.Join(returningFieldNames, ", ")
	}

	// Execute
	if len(returningFieldNames) > 0 {
		row := dtx.Tx.QueryRowx(sqlStr, args...)
		// Row.MapScan closes the underlying rows, so the column metadata has to
		// be read before it, not after.
		normalizeRow := db.NewRowNormalizer(dtx.Tx.DriverName(), row)
		returningValues := make(map[string]any)
		if err := row.MapScan(returningValues); err != nil {
			return nil, nil, errors.Wrapf(err, "ENCRYPTED_INSERT_RETURNING_ERROR")
		}
		if normalizeRow != nil {
			normalizeRow(returningValues)
		}
		return nil, returningValues, nil
	}

	result, err := dtx.Tx.Exec(sqlStr, args...)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "ENCRYPTED_INSERT_EXEC_ERROR")
	}
	return result, nil, nil
}

// ============================================================================
// Internal: Execute Encrypted Update
// ============================================================================

func (dtx *DXDatabaseTx) executeEncryptedUpdate(
	tableName string,
	dbType base.DXDatabaseType,
	data utils.JSON,
	encryptionColumnDefs []EncryptionColumnDef,
	where utils.JSON,
	returningFieldNames []string,
) (sql.Result, []utils.JSON, error) {

	if err := checkEncryptedNames(dbType, "table", tableName); err != nil {
		return nil, nil, err
	}
	if err := checkEncryptedNames(dbType, "RETURNING field", returningFieldNames...); err != nil {
		return nil, nil, err
	}
	if err := checkEncryptionDefs(dbType, encryptionColumnDefs, data, false); err != nil {
		return nil, nil, err
	}
	// Like Delete, an update without a WHERE would reach every row.
	if len(where) == 0 {
		return nil, nil, errors.New("ENCRYPTED_UPDATE_WITHOUT_WHERE_IS_NOT_ALLOWED")
	}

	var setClauses []string
	var args []any
	argIndex := 1

	// Build map of encrypted data field names for exclusion
	encryptedDataFields := make(map[string]bool)
	for _, def := range encryptionColumnDefs {
		encryptedDataFields[def.DataFieldName] = true
	}

	// Add regular columns to SET (excluding encrypted data fields)
	for fieldName, value := range data {
		if encryptedDataFields[fieldName] {
			continue
		}
		if err := checkEncryptedNames(dbType, "SET field", fieldName); err != nil {
			return nil, nil, err
		}
		setClauses = append(setClauses, fmt.Sprintf("%s = %s", fieldName, placeholder(dbType, argIndex)))
		args = append(args, value)
		argIndex++
	}

	// Add encrypted columns to SET
	for _, def := range encryptionColumnDefs {
		value, ok := data[def.DataFieldName]
		if !ok {
			continue
		}

		// Encrypted field
		setClauses = append(setClauses, fmt.Sprintf("%s = %s", def.FieldName, encryptExpr(dbType, argIndex, def.EncryptionKeyDef.SessionKey)))
		args = append(args, value)
		argIndex++

		// Hash field
		if def.HashFieldName != "" {
			setClauses = append(setClauses, fmt.Sprintf("%s = %s", def.HashFieldName, hashExpr(dbType, argIndex, def.HashSaltSessionKey)))
			args = append(args, value)
			argIndex++
		}
	}

	// Build WHERE clause
	var whereClauses []string
	for fieldName, value := range where {
		if err := checkEncryptedNames(dbType, "WHERE field", fieldName); err != nil {
			return nil, nil, err
		}
		whereClauses = append(whereClauses, fmt.Sprintf("%s = %s", fieldName, placeholder(dbType, argIndex)))
		args = append(args, value)
		argIndex++
	}

	// Build UPDATE SQL
	sqlStr := fmt.Sprintf("UPDATE %s SET %s WHERE %s",
		tableName,
		strings.Join(setClauses, ", "),
		strings.Join(whereClauses, " AND "),
	)

	// Add RETURNING clause
	if len(returningFieldNames) > 0 {
		sqlStr += " RETURNING " + strings.Join(returningFieldNames, ", ")
	}

	// Execute
	if len(returningFieldNames) > 0 {
		rows, err := dtx.Tx.Queryx(sqlStr, args...)
		if err != nil {
			return nil, nil, errors.Wrapf(err, "ENCRYPTED_UPDATE_RETURNING_ERROR")
		}
		defer rows.Close()

		normalizeRow := db.NewRowNormalizer(dtx.Tx.DriverName(), rows)

		var results []utils.JSON
		for rows.Next() {
			row := make(map[string]any)
			if err := rows.MapScan(row); err != nil {
				return nil, nil, errors.Wrapf(err, "ENCRYPTED_UPDATE_SCAN_ERROR")
			}
			if normalizeRow != nil {
				normalizeRow(row)
			}
			results = append(results, row)
		}
		if err := rows.Err(); err != nil {
			return nil, nil, errors.Wrapf(err, "ENCRYPTED_UPDATE_ROWS_ITERATION_ERROR")
		}
		return nil, results, nil
	}

	result, err := dtx.Tx.Exec(sqlStr, args...)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "ENCRYPTED_UPDATE_EXEC_ERROR")
	}
	return result, nil, nil
}

// ============================================================================
// Internal: Execute Encrypted Select
// ============================================================================

func (dtx *DXDatabaseTx) executeEncryptedSelect(
	tableName string,
	dbType base.DXDatabaseType,
	columns []string,
	encryptionColumnDefs []EncryptionColumnDef,
	where utils.JSON,
	orderBy *string,
	limit *int,
) ([]utils.JSON, error) {

	if err := checkEncryptedNames(dbType, "table", tableName); err != nil {
		return nil, err
	}
	if err := checkEncryptedNames(dbType, "column", columns...); err != nil {
		return nil, err
	}
	if err := checkEncryptionDefs(dbType, encryptionColumnDefs, nil, true); err != nil {
		return nil, err
	}
	if orderBy != nil {
		if err := checkEncryptedOrderBy(dbType, *orderBy); err != nil {
			return nil, err
		}
	}

	selectCols := buildSelectCols(dbType, columns, encryptionColumnDefs)

	// Build WHERE clause
	var whereClauses []string
	var args []any
	argIndex := 1

	for fieldName, value := range where {
		if err := checkEncryptedNames(dbType, "WHERE field", fieldName); err != nil {
			return nil, err
		}
		whereClauses = append(whereClauses, fmt.Sprintf("%s = %s", fieldName, placeholder(dbType, argIndex)))
		args = append(args, value)
		argIndex++
	}

	// Build SQL
	sqlStr := fmt.Sprintf("SELECT %s FROM %s", selectCols, tableName)

	if len(whereClauses) > 0 {
		sqlStr += " WHERE " + strings.Join(whereClauses, " AND ")
	}

	hasOrderBy := orderBy != nil && *orderBy != ""
	if hasOrderBy {
		sqlStr += " ORDER BY " + *orderBy
	}

	driverName := base.NormalizeDriverName(strings.ToLower(dtx.Tx.DriverName()))

	// The row limit in the engine's own form, as databases/db writes it:
	// LIMIT on PostgreSQL and MariaDB, OFFSET/FETCH on Oracle and SQL Server
	// (BUG-155). SQL Server takes OFFSET/FETCH only after an ORDER BY, so
	// without the caller's the helper's "order by (select null)" goes in.
	if limit != nil && *limit > 0 {
		limitClause, helperOrderBy, err := db.DBDriverGenerateLimitOffsetClause(driverName, int64(*limit), 0, true, "", nil)
		if err != nil {
			return nil, errors.Wrapf(err, "ENCRYPTED_SELECT_LIMIT_CLAUSE:%s", dbType)
		}
		if !hasOrderBy {
			sqlStr += helperOrderBy
		}
		sqlStr += limitClause
	}

	// Execute
	rows, err := dtx.Tx.Queryx(sqlStr, args...)
	if err != nil {
		return nil, errors.Wrapf(err, "ENCRYPTED_SELECT_ERROR")
	}
	defer rows.Close()

	// Oracle reports unquoted column names and aliases in upper case; the
	// rows are given lower-case keys there, as databases/db gives them
	// (db.DeformatKeys), so row[def.AliasName] finds the decrypted value
	// (BUG-154). The other engines keep the keys as the driver gives them.
	lowerKeys := driverName == "oracle"

	normalizeRow := db.NewRowNormalizer(dtx.Tx.DriverName(), rows)

	var results []utils.JSON
	for rows.Next() {
		row := make(map[string]any)
		if err := rows.MapScan(row); err != nil {
			return nil, errors.Wrapf(err, "ENCRYPTED_SELECT_SCAN_ERROR")
		}
		// The normaliser's plan is keyed by the driver's own column names, so
		// it runs before the keys are lower-cased.
		if normalizeRow != nil {
			normalizeRow(row)
		}
		if lowerKeys {
			lowered, err := db.DeformatKeys(row, driverName, nil)
			if err != nil {
				return nil, errors.Wrapf(err, "ENCRYPTED_SELECT_ROW_KEYS_ERROR")
			}
			row = lowered
		}
		// The decrypted output columns still need []byte -> string on their own:
		// MariaDB's AES_DECRYPT() yields a binary string that the driver reports
		// exactly like a BLOB, so the normaliser leaves it alone. Convert only
		// the decrypted aliases — the blanket loop this replaces ran over every
		// column and silently corrupted genuine binary data.
		for _, def := range encryptionColumnDefs {
			alias := def.AliasName
			if lowerKeys {
				alias = strings.ToLower(alias)
			}
			db.TextColumnToString(row, alias)
		}
		results = append(results, row)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.Wrapf(err, "ENCRYPTED_SELECT_ROWS_ITERATION_ERROR")
	}

	return results, nil
}

// ============================================================================
// Internal: Name Checks
// ============================================================================

// refuseOracleReturning refuses RETURNING field names for an encrypted INSERT
// or UPDATE on Oracle before anything is sent (BUG-156). Oracle has no
// RETURNING that gives a result set: it returns DML values only into typed out
// binds (RETURNING ... INTO), and the driver takes one row per statement (an
// update of two rows fails with "more than one row affected with return
// clause", an array out bind with ORA-01484). These statements know only the
// field names, not their types, and an update may change many rows.
func refuseOracleReturning(dbType base.DXDatabaseType, statement, tableName string, returningFieldNames []string) error {
	if dbType != base.DXDatabaseTypeOracle || len(returningFieldNames) == 0 {
		return nil
	}
	return errors.Errorf("ENCRYPTED_%s_RETURNING_NOT_SUPPORTED_ON_ORACLE: table %q, engine %s, RETURNING fields %s: "+
		"Oracle returns DML values only through typed out binds (RETURNING ... INTO), one row per statement; "+
		"nothing was sent: call it without RETURNING fields and read the row with SelectWithEncryption in the same transaction",
		statement, tableName, dbType, strings.Join(returningFieldNames, ", "))
}

// checkEncryptedNames refuses any name that is not an identifier of the engine.
// The encrypted statements write table, column, WHERE and RETURNING names into
// the SQL as they are, so a key taken from a request body must not carry SQL.
func checkEncryptedNames(dbType base.DXDatabaseType, what string, names ...string) error {
	for _, name := range names {
		if err := db.CheckIdentifier(dbType, name); err != nil {
			return errors.Wrapf(err, "INVALID_ENCRYPTED_STATEMENT_%s_NAME:%q", strings.ToUpper(strings.ReplaceAll(what, " ", "_")), name)
		}
	}
	return nil
}

// checkEncryptionDefs checks the names of each column definition the statement
// will use and that it carries its key. forSelect: every definition is used;
// otherwise only those whose DataFieldName is in data.
func checkEncryptionDefs(dbType base.DXDatabaseType, defs []EncryptionColumnDef, data utils.JSON, forSelect bool) error {
	for _, def := range defs {
		if !forSelect {
			if _, ok := data[def.DataFieldName]; !ok {
				continue
			}
		}
		if forSelect {
			if err := checkEncryptedNames(dbType, "alias", def.AliasName); err != nil {
				return err
			}
			if def.ViewHasDecrypt {
				continue
			}
		}
		if err := checkEncryptedNames(dbType, "encrypted field", def.FieldName); err != nil {
			return err
		}
		if def.EncryptionKeyDef == nil {
			return errors.Errorf("ENCRYPTION_COLUMN_DEF_WITHOUT_KEY:%q", def.FieldName)
		}
		if !forSelect && def.HashFieldName != "" {
			if err := checkEncryptedNames(dbType, "hash field", def.HashFieldName); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkEncryptedOrderBy accepts a comma-separated list of "<identifier> [ASC|DESC]".
func checkEncryptedOrderBy(dbType base.DXDatabaseType, orderBy string) error {
	if strings.TrimSpace(orderBy) == "" {
		return nil
	}
	for _, part := range strings.Split(orderBy, ",") {
		words := strings.Fields(part)
		if len(words) == 0 || len(words) > 2 {
			return errors.Errorf("INVALID_ENCRYPTED_STATEMENT_ORDER_BY:%q", orderBy)
		}
		if err := checkEncryptedNames(dbType, "ORDER BY field", words[0]); err != nil {
			return err
		}
		if len(words) == 2 {
			if d := strings.ToUpper(words[1]); d != "ASC" && d != "DESC" {
				return errors.Errorf("INVALID_ENCRYPTED_STATEMENT_ORDER_BY_DIRECTION:%q", words[1])
			}
		}
	}
	return nil
}

// ============================================================================
// Internal: SQL Expression Helpers
// ============================================================================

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

func sessionKeyExpr(dbType base.DXDatabaseType, sessionKey string) string {
	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return fmt.Sprintf("current_setting('%s')", sessionKey)
	case base.DXDatabaseTypeSQLServer:
		return fmt.Sprintf("CAST(SESSION_CONTEXT(N'%s') AS NVARCHAR(MAX))", sessionKey)
	case base.DXDatabaseTypeOracle:
		return db.OracleSessionKeyExpression(sessionKey)
	case base.DXDatabaseTypeMariaDB:
		return "@" + db.MariaDBSessionVariable(sessionKey)
	default:
		return fmt.Sprintf("'%s'", sessionKey)
	}
}

func encryptExpr(dbType base.DXDatabaseType, argIndex int, sessionKey string) string {
	ph := placeholder(dbType, argIndex)
	keyExpr := sessionKeyExpr(dbType, sessionKey)

	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return fmt.Sprintf("pgp_sym_encrypt(%s, %s)", ph, keyExpr)
	case base.DXDatabaseTypeSQLServer:
		return fmt.Sprintf("ENCRYPTBYPASSPHRASE(%s, %s)", keyExpr, ph)
	case base.DXDatabaseTypeOracle:
		// The package of databases/models (BUG-151): the same format as the
		// model's columns, with the key read from the session.
		return fmt.Sprintf("%s.ENCRYPT(%s, %s)", models.OracleCryptoPackage, ph, keyExpr)
	case base.DXDatabaseTypeMariaDB:
		return fmt.Sprintf("AES_ENCRYPT(%s, %s)", ph, keyExpr)
	default:
		return ph
	}
}

func decryptExpr(dbType base.DXDatabaseType, fieldName string, sessionKey string) string {
	keyExpr := sessionKeyExpr(dbType, sessionKey)

	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return fmt.Sprintf("pgp_sym_decrypt(%s, %s)", fieldName, keyExpr)
	case base.DXDatabaseTypeSQLServer:
		return fmt.Sprintf("CONVERT(NVARCHAR(MAX), DECRYPTBYPASSPHRASE(%s, %s))", keyExpr, fieldName)
	case base.DXDatabaseTypeOracle:
		return db.DecryptExpression(dbType, fieldName, sessionKey)
	case base.DXDatabaseTypeMariaDB:
		return fmt.Sprintf("AES_DECRYPT(%s, %s)", fieldName, keyExpr)
	default:
		return fieldName
	}
}

func hashExpr(dbType base.DXDatabaseType, argIndex int, saltSessionKey string) string {
	ph := placeholder(dbType, argIndex)

	valueExpr := ph
	if saltSessionKey != "" {
		saltExpr := sessionKeyExpr(dbType, saltSessionKey)
		switch dbType {
		case base.DXDatabaseTypeOracle:
			valueExpr = fmt.Sprintf("(%s || %s)", saltExpr, ph)
		case base.DXDatabaseTypePostgreSQL:
			// CONCAT takes any type, so the server cannot type a bound value in it.
			valueExpr = fmt.Sprintf("CONCAT(%s, CAST(%s AS text))", saltExpr, ph)
		default:
			valueExpr = fmt.Sprintf("CONCAT(%s, %s)", saltExpr, ph)
		}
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

func buildSelectCols(dbType base.DXDatabaseType, columns []string, encryptionColumnDefs []EncryptionColumnDef) string {
	var selectCols []string

	// Add regular columns - use * if no specific columns requested
	if len(columns) == 0 {
		// Check if all decrypted columns come from view (ViewHasDecrypt=true)
		// If so, * already includes them, so just return *
		allFromView := true
		for _, def := range encryptionColumnDefs {
			if !def.ViewHasDecrypt {
				allFromView = false
				break
			}
		}
		if allFromView {
			return "*"
		}
		// Some decrypted columns need explicit decryption expression
		selectCols = append(selectCols, "*")
	} else {
		selectCols = append(selectCols, columns...)
	}

	// Add decrypted columns (only those not already in view)
	for _, def := range encryptionColumnDefs {
		if def.ViewHasDecrypt {
			// Skip if we're using *, as view already has this column
			if len(columns) == 0 {
				continue
			}
			selectCols = append(selectCols, def.AliasName)
		} else {
			expr := decryptExpr(dbType, def.FieldName, def.EncryptionKeyDef.SessionKey)
			selectCols = append(selectCols, fmt.Sprintf("%s AS %s", expr, def.AliasName))
		}
	}

	return strings.Join(selectCols, ", ")
}
