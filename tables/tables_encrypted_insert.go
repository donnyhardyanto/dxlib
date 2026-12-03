package tables

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
	utilsJson "github.com/donnyhardyanto/dxlib/utils/json"
)

// DXRawTable Encrypted Insert Methods

// TxInsertWithEncryption inserts with encrypted columns within a transaction
// Automatically sets session keys from secure memory before insert
func (t *DXRawTable) TxInsertWithEncryption(
	dtx *databases.DXDatabaseTx,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
	returningFieldNames []string,
) (sql.Result, utils.JSON, error) {
	if err := t.EnsureDatabase(); err != nil {
		return nil, nil, err
	}

	dbType := t.Database.DatabaseType

	// Set session keys from secure memory
	if err := setSessionKeysForEncryption(dtx, encryptionColumns); err != nil {
		return nil, nil, err
	}

	// Build and execute INSERT
	return executeEncryptedInsert(dtx, t.GetFullTableName(), dbType, data, encryptionColumns, returningFieldNames)
}

// InsertWithEncryption inserts with encrypted columns (creates transaction internally)
// Automatically sets session keys from secure memory before insert
func (t *DXRawTable) InsertWithEncryption(
	ctx context.Context,
	l *log.DXLog,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
	returningFieldNames []string,
) (result sql.Result, returning utils.JSON, err error) {
	if err = t.EnsureDatabase(); err != nil {
		return nil, nil, err
	}

	txErr := t.Database.Tx(ctx, l, databases.LevelReadCommitted, func(dtx *databases.DXDatabaseTx) error {
		result, returning, err = t.TxInsertWithEncryption(dtx, data, encryptionColumns, returningFieldNames)
		return err
	})
	if txErr != nil {
		return nil, nil, txErr
	}
	return result, returning, nil
}

// TxInsertWithEncryptionReturningId is a simplified version returning just the new ID
func (t *DXRawTable) TxInsertWithEncryptionReturningId(
	dtx *databases.DXDatabaseTx,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
) (int64, error) {
	_, returningValues, err := t.TxInsertWithEncryption(dtx, data, encryptionColumns, []string{t.FieldNameForRowId})
	if err != nil {
		return 0, err
	}
	newId, err := utilsJson.GetInt64(returningValues, t.FieldNameForRowId)
	if err != nil {
		return 0, err
	}
	return newId, nil
}

// InsertWithEncryptionReturningId is a simplified version returning just the new ID
func (t *DXRawTable) InsertWithEncryptionReturningId(
	ctx context.Context,
	l *log.DXLog,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
) (int64, error) {
	_, returningValues, err := t.InsertWithEncryption(ctx, l, data, encryptionColumns, []string{t.FieldNameForRowId})
	if err != nil {
		return 0, err
	}
	newId, err := utilsJson.GetInt64(returningValues, t.FieldNameForRowId)
	if err != nil {
		return 0, err
	}
	return newId, nil
}

// DXTable Encrypted Insert Methods (with audit fields)

// TxInsertWithEncryption inserts with encrypted columns and audit fields
func (t *DXTable) TxInsertWithEncryption(
	dtx *databases.DXDatabaseTx,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
	returningFieldNames []string,
) (sql.Result, utils.JSON, error) {
	t.SetInsertAuditFields(nil, data)
	return t.DXRawTable.TxInsertWithEncryption(dtx, data, encryptionColumns, returningFieldNames)
}

// InsertWithEncryption inserts with encrypted columns and audit fields
func (t *DXTable) InsertWithEncryption(
	ctx context.Context,
	l *log.DXLog,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
	returningFieldNames []string,
) (sql.Result, utils.JSON, error) {
	t.SetInsertAuditFields(nil, data)
	return t.DXRawTable.InsertWithEncryption(ctx, l, data, encryptionColumns, returningFieldNames)
}

// TxInsertWithEncryptionReturningId is a simplified version with audit fields
func (t *DXTable) TxInsertWithEncryptionReturningId(
	dtx *databases.DXDatabaseTx,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
) (int64, error) {
	t.SetInsertAuditFields(nil, data)
	return t.DXRawTable.TxInsertWithEncryptionReturningId(dtx, data, encryptionColumns)
}

// InsertWithEncryptionReturningId is a simplified version with audit fields
func (t *DXTable) InsertWithEncryptionReturningId(
	ctx context.Context,
	l *log.DXLog,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
) (int64, error) {
	t.SetInsertAuditFields(nil, data)
	return t.DXRawTable.InsertWithEncryptionReturningId(ctx, l, data, encryptionColumns)
}

// Internal Insert Helper Function

// executeEncryptedInsert builds and executes INSERT with encrypted columns
func executeEncryptedInsert(
	dtx *databases.DXDatabaseTx,
	tableName string,
	dbType base.DXDatabaseType,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
	returningFieldNames []string,
) (sql.Result, utils.JSON, error) {
	if err := checkEncryptedWriteNames(dbType, tableName, data, encryptionColumns, nil, returningFieldNames); err != nil {
		return nil, nil, err
	}

	var columns []string
	var placeholders []string
	var args []any
	argIndex := 1

	// Add regular columns
	for fieldName, value := range data {
		columns = append(columns, fieldName)
		placeholders = append(placeholders, placeholder(dbType, argIndex))
		args = append(args, value)
		argIndex++
	}

	// Add encrypted columns
	for _, col := range encryptionColumns {
		// Encrypted field
		columns = append(columns, col.FieldName)
		placeholders = append(placeholders, encryptExpression(dbType, argIndex, col.EncryptionKeyDef.SessionKey))
		args = append(args, col.Value)
		argIndex++

		// Hash field (if specified)
		if col.HashFieldName != "" {
			columns = append(columns, col.HashFieldName)
			placeholders = append(placeholders, hashExpression(dbType, argIndex, col.HashSaltSessionKey))
			args = append(args, col.Value)
			argIndex++
		}
	}

	// Build INSERT SQL
	sqlStr := fmt.Sprintf("INSERT INTO"+" %s (%s) VALUES (%s)",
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
