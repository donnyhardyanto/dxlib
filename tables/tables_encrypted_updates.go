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
	"github.com/jmoiron/sqlx"
)

// DXRawTable Encrypted Update Methods

// TxUpdateWithEncryption updates with encrypted columns within a transaction
// Automatically sets session keys from secure memory before update
func (t *DXRawTable) TxUpdateWithEncryption(
	dtx *databases.DXDatabaseTx,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
	where utils.JSON,
	returningFieldNames []string,
) (sql.Result, []utils.JSON, error) {
	if err := t.EnsureDatabase(); err != nil {
		return nil, nil, err
	}

	dbType := t.Database.DatabaseType

	// Set session keys from secure memory
	if err := setSessionKeysForEncryption(dtx, encryptionColumns); err != nil {
		return nil, nil, err
	}

	// Build and execute UPDATE
	return executeEncryptedUpdate(dtx, t.GetFullTableName(), dbType, data, encryptionColumns, where, returningFieldNames)
}

// UpdateWithEncryption updates with encrypted columns (creates transaction internally)
// Automatically sets session keys from secure memory before update
func (t *DXRawTable) UpdateWithEncryption(
	ctx context.Context,
	l *log.DXLog,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
	where utils.JSON,
	returningFieldNames []string,
) (result sql.Result, rows []utils.JSON, err error) {
	if err = t.EnsureDatabase(); err != nil {
		return nil, nil, err
	}

	txErr := t.Database.Tx(ctx, l, databases.LevelReadCommitted, func(dtx *databases.DXDatabaseTx) error {
		result, rows, err = t.TxUpdateWithEncryption(dtx, data, encryptionColumns, where, returningFieldNames)
		return err
	})
	if txErr != nil {
		return nil, nil, txErr
	}
	return result, rows, nil
}

// TxUpdateByIdWithEncryption updates by ID with encrypted columns
func (t *DXRawTable) TxUpdateByIdWithEncryption(
	dtx *databases.DXDatabaseTx,
	id int64,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
) (sql.Result, error) {
	result, _, err := t.TxUpdateWithEncryption(dtx, data, encryptionColumns, utils.JSON{t.FieldNameForRowId: id}, nil)
	return result, err
}

// UpdateByIdWithEncryption updates by ID with encrypted columns
func (t *DXRawTable) UpdateByIdWithEncryption(
	ctx context.Context,
	l *log.DXLog,
	id int64,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
) (sql.Result, error) {
	result, _, err := t.UpdateWithEncryption(ctx, l, data, encryptionColumns, utils.JSON{t.FieldNameForRowId: id}, nil)
	return result, err
}

// DXTable Encrypted Update Methods (with audit fields)

// TxUpdateWithEncryption updates with encrypted columns and audit fields
func (t *DXTable) TxUpdateWithEncryption(
	dtx *databases.DXDatabaseTx,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
	where utils.JSON,
	returningFieldNames []string,
) (sql.Result, []utils.JSON, error) {
	t.SetUpdateAuditFields(nil, data)
	return t.DXRawTable.TxUpdateWithEncryption(dtx, data, encryptionColumns, where, returningFieldNames)
}

// UpdateWithEncryption updates with encrypted columns and audit fields
func (t *DXTable) UpdateWithEncryption(
	ctx context.Context,
	l *log.DXLog,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
	where utils.JSON,
	returningFieldNames []string,
) (sql.Result, []utils.JSON, error) {
	t.SetUpdateAuditFields(nil, data)
	return t.DXRawTable.UpdateWithEncryption(ctx, l, data, encryptionColumns, where, returningFieldNames)
}

// TxUpdateByIdWithEncryption updates by ID with encrypted columns and audit fields
func (t *DXTable) TxUpdateByIdWithEncryption(
	dtx *databases.DXDatabaseTx,
	id int64,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
) (sql.Result, error) {
	t.SetUpdateAuditFields(nil, data)
	return t.DXRawTable.TxUpdateByIdWithEncryption(dtx, id, data, encryptionColumns)
}

// UpdateByIdWithEncryption updates by ID with encrypted columns and audit fields
func (t *DXTable) UpdateByIdWithEncryption(
	ctx context.Context,
	l *log.DXLog,
	id int64,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
) (sql.Result, error) {
	t.SetUpdateAuditFields(nil, data)
	return t.DXRawTable.UpdateByIdWithEncryption(ctx, l, id, data, encryptionColumns)
}

// Internal Update Helper Function

// executeEncryptedUpdate builds and executes UPDATE with encrypted columns
func executeEncryptedUpdate(
	dtx *databases.DXDatabaseTx,
	tableName string,
	dbType base.DXDatabaseType,
	data utils.JSON,
	encryptionColumns []EncryptionColumn,
	where utils.JSON,
	returningFieldNames []string,
) (sql.Result, []utils.JSON, error) {
	if len(where) == 0 {
		return nil, nil, errors.Errorf("ENCRYPTED_UPDATE_WITHOUT_WHERE:%s", tableName)
	}
	if err := checkEncryptedWriteNames(dbType, tableName, data, encryptionColumns, where, returningFieldNames); err != nil {
		return nil, nil, err
	}

	var setClauses []string
	var args []any
	argIndex := 1

	// Add regular columns to SET
	for fieldName, value := range data {
		setClauses = append(setClauses, fmt.Sprintf("%s = %s", fieldName, placeholder(dbType, argIndex)))
		args = append(args, value)
		argIndex++
	}

	// Add encrypted columns to SET
	for _, col := range encryptionColumns {
		// Encrypted field
		setClauses = append(setClauses, fmt.Sprintf("%s = %s", col.FieldName, encryptExpression(dbType, argIndex, col.EncryptionKeyDef.SessionKey)))
		args = append(args, col.Value)
		argIndex++

		// Hash field (if specified)
		if col.HashFieldName != "" {
			setClauses = append(setClauses, fmt.Sprintf("%s = %s", col.HashFieldName, hashExpression(dbType, argIndex, col.HashSaltSessionKey)))
			args = append(args, col.Value)
			argIndex++
		}
	}

	// Build WHERE clause
	var whereClauses []string
	for fieldName, value := range where {
		if value == nil {
			whereClauses = append(whereClauses, fieldName+" IS NULL")
		} else if sqlExpr, ok := value.(db.SQLExpression); ok {
			// Raw on every engine, deliberately: this builder emits POSITIONAL
			// placeholders and executes through Queryx, so sqlx.Named never runs
			// and there is no "::" for anything to un-double. For the same reason
			// it has no named arguments to add an expression's Arguments to.
			if len(sqlExpr.Arguments) > 0 {
				return nil, nil, errors.Errorf("ENCRYPTED_UPDATE_SQL_EXPRESSION_ARGUMENTS_NOT_SUPPORTED:%s (the encrypted update binds by position; pass the value in the where map instead)", fieldName)
			}
			whereClauses = append(whereClauses, sqlExpr.String())
		} else {
			whereClauses = append(whereClauses, fmt.Sprintf("%s = %s", fieldName, placeholder(dbType, argIndex)))
			args = append(args, value)
			argIndex++
		}
	}

	// Build UPDATE SQL
	sqlStr := fmt.Sprintf("UPDATE"+" %s SET %s WHERE %s",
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
		defer func(rows *sqlx.Rows) {
			err := rows.Close()
			if err != nil {
				log.Log.Error("ERROR_IN_ROWS_CLOSE", err)
			}
		}(rows)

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
			return nil, nil, errors.Wrapf(err, "ENCRYPTED_UPDATE_ROWS_ERROR")
		}
		return nil, results, nil
	}

	result, err := dtx.Tx.Exec(sqlStr, args...)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "ENCRYPTED_UPDATE_EXEC_ERROR")
	}
	return result, nil, nil
}
