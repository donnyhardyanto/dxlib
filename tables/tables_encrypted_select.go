package tables

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/databases/db/query"
	"github.com/donnyhardyanto/dxlib/databases/db/query/builder"
	utils2 "github.com/donnyhardyanto/dxlib/databases/db/query/utils"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/log"
	tableQueryBuilder "github.com/donnyhardyanto/dxlib/tables/query_builder"
	"github.com/donnyhardyanto/dxlib/utils"
)

// DXRawTable Encrypted Select Methods

// SelectWithEncryption selects with decrypted columns (creates transaction internally)
func (t *DXRawTable) SelectWithEncryption(ctx context.Context, l *log.DXLog, fieldNames []string, encryptionColumns []EncryptionColumn,
	where utils.JSON, joinSQLPart any, orderBy db.DXDatabaseTableFieldsOrderBy, limit any, forUpdatePart any) (rowsInfo *db.DXDatabaseTableRowsInfo, rows []utils.JSON, err error) {
	if err = t.EnsureDatabase(); err != nil {
		return nil, nil, err
	}

	txErr := t.Database.Tx(ctx, l, databases.LevelReadCommitted, func(dtx *databases.DXDatabaseTx) error {
		rowsInfo, rows, err = t.TxSelectWithEncryption(dtx, fieldNames, encryptionColumns, where, joinSQLPart, orderBy, limit, forUpdatePart)
		return err
	})
	if txErr != nil {
		return nil, nil, txErr
	}
	return rowsInfo, rows, nil
}

// SelectOneWithEncryption selects one row with decrypted columns
func (t *DXRawTable) SelectOneWithEncryption(ctx context.Context, l *log.DXLog, fieldNames []string, encryptionColumns []EncryptionColumn,
	where utils.JSON, joinSQLPart any, orderBy db.DXDatabaseTableFieldsOrderBy) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	rowsInfo, rows, err := t.SelectWithEncryption(ctx, l, fieldNames, encryptionColumns, where, joinSQLPart, orderBy, 1, nil)
	if err != nil {
		return rowsInfo, nil, err
	}
	if len(rows) == 0 {
		return rowsInfo, nil, nil
	}
	return rowsInfo, rows[0], nil
}

// ShouldSelectOneWithEncryption selects one row or returns error if not found
func (t *DXRawTable) ShouldSelectOneWithEncryption(ctx context.Context, l *log.DXLog, fieldNames []string, encryptionColumns []EncryptionColumn,
	where utils.JSON, joinSQLPart any, orderBy db.DXDatabaseTableFieldsOrderBy) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	rowsInfo, row, err := t.SelectOneWithEncryption(ctx, l, fieldNames, encryptionColumns, where, joinSQLPart, orderBy)
	if err != nil {
		return rowsInfo, nil, err
	}
	if row == nil {
		return rowsInfo, nil, errors.Errorf("ROW_SHOULD_EXIST_BUT_NOT_FOUND:%s", t.ListViewNameId)
	}
	return rowsInfo, row, nil
}

// SelectByIdWithEncryption selects by ID with decrypted columns
func (t *DXRawTable) SelectByIdWithEncryption(ctx context.Context, l *log.DXLog, id int64, fieldNames []string,
	encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	return t.SelectOneWithEncryption(ctx, l, fieldNames, encryptionColumns, utils.JSON{t.FieldNameForRowId: id}, nil, nil)
}

// GetByIdWithEncryption returns a row by ID with decrypted columns
func (t *DXRawTable) GetByIdWithEncryption(ctx context.Context, l *log.DXLog, id int64, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	return t.SelectOneWithEncryption(ctx, l, nil, encryptionColumns, utils.JSON{t.FieldNameForRowId: id}, nil, nil)
}

// ShouldGetByIdWithEncryption returns a row by ID or error if not found
func (t *DXRawTable) ShouldGetByIdWithEncryption(ctx context.Context, l *log.DXLog, id int64, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	return t.ShouldSelectOneWithEncryption(ctx, l, nil, encryptionColumns, utils.JSON{t.FieldNameForRowId: id}, nil, nil)
}

// GetByUidWithEncryption returns a row by UID with decrypted columns
func (t *DXRawTable) GetByUidWithEncryption(ctx context.Context, l *log.DXLog, uid string, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	if t.FieldNameForRowUid == "" {
		return nil, nil, errors.New("FieldNameForRowUid not configured")
	}
	return t.SelectOneWithEncryption(ctx, l, nil, encryptionColumns, utils.JSON{t.FieldNameForRowUid: uid}, nil, nil)
}

// ShouldGetByUidWithEncryption returns a row by UID or error if not found
func (t *DXRawTable) ShouldGetByUidWithEncryption(ctx context.Context, l *log.DXLog, uid string, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	if t.FieldNameForRowUid == "" {
		return nil, nil, errors.New("FieldNameForRowUid not configured")
	}
	return t.ShouldSelectOneWithEncryption(ctx, l, nil, encryptionColumns, utils.JSON{t.FieldNameForRowUid: uid}, nil, nil)
}

// GetByNameIdWithEncryption returns a row by NameId with decrypted columns
func (t *DXRawTable) GetByNameIdWithEncryption(ctx context.Context, l *log.DXLog, nameId string, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	if t.FieldNameForRowNameId == "" {
		return nil, nil, errors.New("FieldNameForRowNameId not configured")
	}
	return t.SelectOneWithEncryption(ctx, l, nil, encryptionColumns, utils.JSON{t.FieldNameForRowNameId: nameId}, nil, nil)
}

// ShouldGetByNameIdWithEncryption returns a row by NameId or error if not found
func (t *DXRawTable) ShouldGetByNameIdWithEncryption(ctx context.Context, l *log.DXLog, nameId string, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	if t.FieldNameForRowNameId == "" {
		return nil, nil, errors.New("FieldNameForRowNameId not configured")
	}
	return t.ShouldSelectOneWithEncryption(ctx, l, nil, encryptionColumns, utils.JSON{t.FieldNameForRowNameId: nameId}, nil, nil)
}

// GetByUtagWithEncryption returns a row by Utag with decrypted columns
func (t *DXRawTable) GetByUtagWithEncryption(ctx context.Context, l *log.DXLog, utag string, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	if t.FieldNameForRowUtag == "" {
		return nil, nil, errors.New("FieldNameForRowUtag not configured")
	}
	return t.SelectOneWithEncryption(ctx, l, nil, encryptionColumns, utils.JSON{t.FieldNameForRowUtag: utag}, nil, nil)
}

// ShouldGetByUtagWithEncryption returns a row by Utag or error if not found
func (t *DXRawTable) ShouldGetByUtagWithEncryption(ctx context.Context, l *log.DXLog, utag string, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	if t.FieldNameForRowUtag == "" {
		return nil, nil, errors.New("FieldNameForRowUtag not configured")
	}
	return t.ShouldSelectOneWithEncryption(ctx, l, nil, encryptionColumns, utils.JSON{t.FieldNameForRowUtag: utag}, nil, nil)
}

// DXRawTable Encrypted Paging Methods

// PagingWithEncryption executes paging query with decrypted columns
func (t *DXRawTable) PagingWithEncryption(
	ctx context.Context,
	l *log.DXLog,
	columns []string,
	encryptionColumns []EncryptionColumn,
	whereClause string,
	whereArgs utils.JSON,
	orderBy string,
	rowPerPage int64,
	pageIndex int64,
) (pagingResult *PagingResult, err error) {
	if err = t.EnsureDatabase(); err != nil {
		return nil, err
	}

	txErr := t.Database.Tx(ctx, l, databases.LevelReadCommitted, func(dtx *databases.DXDatabaseTx) error {
		pagingResult, err = t.TxPagingWithEncryption(dtx, columns, encryptionColumns, whereClause, whereArgs, orderBy, rowPerPage, pageIndex)
		return err
	})
	if txErr != nil {
		return nil, txErr
	}
	return pagingResult, nil
}

// PagingWithEncryptionAndBuilder executes paging with TableSelectQueryBuilder and decrypted columns
func (t *DXRawTable) PagingWithEncryptionAndBuilder(
	ctx context.Context,
	l *log.DXLog,
	columns []string,
	encryptionColumns []EncryptionColumn,
	tqb *tableQueryBuilder.TableSelectQueryBuilder,
	orderBy string,
	rowPerPage int64,
	pageIndex int64,
) (*PagingResult, error) {
	whereClause, whereArgs, err := tqb.Build()
	if err != nil {
		return nil, err
	}
	return t.PagingWithEncryption(ctx, l, columns, encryptionColumns, whereClause, whereArgs, orderBy, rowPerPage, pageIndex)
}

// DXTable Encrypted Select Methods (delegates to DXRawTable)

// SelectWithEncryption selects with decrypted columns
func (t *DXTable) SelectWithEncryption(ctx context.Context, l *log.DXLog, fieldNames []string, encryptionColumns []EncryptionColumn,
	where utils.JSON, joinSQLPart any, orderBy db.DXDatabaseTableFieldsOrderBy, limit any, forUpdatePart any) (*db.DXDatabaseTableRowsInfo, []utils.JSON, error) {
	return t.DXRawTable.SelectWithEncryption(ctx, l, fieldNames, encryptionColumns, where, joinSQLPart, orderBy, limit, forUpdatePart)
}

// SelectOneWithEncryption selects one row with decrypted columns
func (t *DXTable) SelectOneWithEncryption(ctx context.Context, l *log.DXLog, fieldNames []string, encryptionColumns []EncryptionColumn,
	where utils.JSON, joinSQLPart any, orderBy db.DXDatabaseTableFieldsOrderBy) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	return t.DXRawTable.SelectOneWithEncryption(ctx, l, fieldNames, encryptionColumns, where, joinSQLPart, orderBy)
}

// ShouldSelectOneWithEncryption selects one row or returns error if not found
func (t *DXTable) ShouldSelectOneWithEncryption(ctx context.Context, l *log.DXLog, fieldNames []string, encryptionColumns []EncryptionColumn,
	where utils.JSON, joinSQLPart any, orderBy db.DXDatabaseTableFieldsOrderBy) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	return t.DXRawTable.ShouldSelectOneWithEncryption(ctx, l, fieldNames, encryptionColumns, where, joinSQLPart, orderBy)
}

// SelectByIdWithEncryption selects by ID with decrypted columns
func (t *DXTable) SelectByIdWithEncryption(ctx context.Context, l *log.DXLog, id int64, fieldNames []string,
	encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	return t.DXRawTable.SelectByIdWithEncryption(ctx, l, id, fieldNames, encryptionColumns)
}

// GetByIdWithEncryption returns a row by ID with decrypted columns
func (t *DXTable) GetByIdWithEncryption(ctx context.Context, l *log.DXLog, id int64, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	return t.DXRawTable.GetByIdWithEncryption(ctx, l, id, encryptionColumns)
}

// ShouldGetByIdWithEncryption returns a row by ID or error if not found
func (t *DXTable) ShouldGetByIdWithEncryption(ctx context.Context, l *log.DXLog, id int64, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	return t.DXRawTable.ShouldGetByIdWithEncryption(ctx, l, id, encryptionColumns)
}

// GetByUidWithEncryption returns a row by UID with decrypted columns
func (t *DXTable) GetByUidWithEncryption(ctx context.Context, l *log.DXLog, uid string, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	return t.DXRawTable.GetByUidWithEncryption(ctx, l, uid, encryptionColumns)
}

// ShouldGetByUidWithEncryption returns a row by UID or error if not found
func (t *DXTable) ShouldGetByUidWithEncryption(ctx context.Context, l *log.DXLog, uid string, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	return t.DXRawTable.ShouldGetByUidWithEncryption(ctx, l, uid, encryptionColumns)
}

// GetByNameIdWithEncryption returns a row by NameId with decrypted columns
func (t *DXTable) GetByNameIdWithEncryption(ctx context.Context, l *log.DXLog, nameId string, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	return t.DXRawTable.GetByNameIdWithEncryption(ctx, l, nameId, encryptionColumns)
}

// ShouldGetByNameIdWithEncryption returns a row by NameId or error if not found
func (t *DXTable) ShouldGetByNameIdWithEncryption(ctx context.Context, l *log.DXLog, nameId string, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	return t.DXRawTable.ShouldGetByNameIdWithEncryption(ctx, l, nameId, encryptionColumns)
}

// GetByUtagWithEncryption returns a row by Utag with decrypted columns
func (t *DXTable) GetByUtagWithEncryption(ctx context.Context, l *log.DXLog, utag string, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	return t.DXRawTable.GetByUtagWithEncryption(ctx, l, utag, encryptionColumns)
}

// ShouldGetByUtagWithEncryption returns a row by Utag or error if not found
func (t *DXTable) ShouldGetByUtagWithEncryption(ctx context.Context, l *log.DXLog, utag string, encryptionColumns []EncryptionColumn) (*db.DXDatabaseTableRowsInfo, utils.JSON, error) {
	return t.DXRawTable.ShouldGetByUtagWithEncryption(ctx, l, utag, encryptionColumns)
}

// DXTable Encrypted Paging Methods (delegates to DXRawTable)

// PagingWithEncryption executes paging query with decrypted columns
func (t *DXTable) PagingWithEncryption(
	ctx context.Context,
	l *log.DXLog,
	columns []string,
	encryptionColumns []EncryptionColumn,
	whereClause string,
	whereArgs utils.JSON,
	orderBy string,
	rowPerPage int64,
	pageIndex int64,
) (*PagingResult, error) {
	return t.DXRawTable.PagingWithEncryption(ctx, l, columns, encryptionColumns, whereClause, whereArgs, orderBy, rowPerPage, pageIndex)
}

// PagingWithEncryptionAndBuilder executes paging with TableSelectQueryBuilder and decrypted columns
func (t *DXTable) PagingWithEncryptionAndBuilder(
	ctx context.Context,
	l *log.DXLog,
	columns []string,
	encryptionColumns []EncryptionColumn,
	tqb *tableQueryBuilder.TableSelectQueryBuilder,
	orderBy string,
	rowPerPage int64,
	pageIndex int64,
) (*PagingResult, error) {
	return t.DXRawTable.PagingWithEncryptionAndBuilder(ctx, l, columns, encryptionColumns, tqb, orderBy, rowPerPage, pageIndex)
}

// Internal Select Helper Functions

// setSessionKeysForDecryption sets all unique session keys from secure memory for SELECT
func setSessionKeysForDecryption(dtx *databases.DXDatabaseTx, encryptionColumns []EncryptionColumn) error {
	sessionKeys := make(map[string]string) // sessionKey -> secureMemoryKey

	for _, col := range encryptionColumns {
		if col.EncryptionKeyDef != nil && col.EncryptionKeyDef.SecureMemoryKey != "" && col.EncryptionKeyDef.SessionKey != "" {
			sessionKeys[col.EncryptionKeyDef.SessionKey] = col.EncryptionKeyDef.SecureMemoryKey
		}
	}

	for sessionKey, memoryKey := range sessionKeys {
		if err := dtx.TxSetSessionKeyFromSecureMemory(memoryKey, sessionKey); err != nil {
			return errors.Wrapf(err, "ENCRYPTED_SELECT_SET_SESSION_KEY_ERROR:%s", sessionKey)
		}
	}

	return nil
}

// validateFieldName checks if a field name is safe for SQL
func validateFieldName(fieldName string) error {
	if !utils2.IsValidIdentifier(fieldName) {
		return errors.Errorf("INVALID_FIELD_NAME:%s", fieldName)
	}
	return nil
}

// validateOrderByDirection validates ORDER BY direction
func validateOrderByDirection(direction string) error {
	dir := strings.ToLower(direction)
	if dir != "asc" && dir != "desc" {
		return errors.Errorf("INVALID_ORDER_BY_DIRECTION:%s", direction)
	}
	return nil
}

// convertJoinToQueryBuilder safely converts joinSQLPart to QueryBuilder joins
func convertJoinToQueryBuilder(qb *builder.SelectQueryBuilder, joinSQLPart any) error {
	if joinSQLPart == nil {
		return nil
	}

	// Support structured JoinDef (preferred, safe by design)
	if joins, ok := joinSQLPart.([]builder.JoinDef); ok {
		for _, j := range joins {
			if err := validateFieldName(j.OnLeft); err != nil {
				return errors.Wrapf(err, "INVALID_JOIN_ON_LEFT")
			}
			if err := validateFieldName(j.OnRight); err != nil {
				return errors.Wrapf(err, "INVALID_JOIN_ON_RIGHT")
			}
			qb.Joins = append(qb.Joins, j)
		}
		return nil
	}

	// Support string (parse and validate)
	if joinStr, ok := joinSQLPart.(string); ok {
		// Parse JOIN string: "INNER JOIN table ON t1.id = t2.id"
		return parseAndValidateJoinString(qb, joinStr)
	}

	return errors.Errorf("JOIN_TYPE_NOT_SUPPORTED:%T; allowed: nil, a string or []builder.JoinDef", joinSQLPart)
}

// parseAndValidateJoinString parses JOIN string and validates all components.
// A text that it cannot read in full is refused: a part that is left out can
// hold a condition, and the result would then have more rows.
func parseAndValidateJoinString(qb *builder.SelectQueryBuilder, joinStr string) error {
	// Normalize whitespace
	joinStr = strings.TrimSpace(joinStr)
	if joinStr == "" {
		return nil
	}

	// Find all JOIN clauses using regex
	joinPattern := regexp.MustCompile(`(?i)(INNER|LEFT|RIGHT|FULL)\s+JOIN\s+([^\s]+)(?:\s+(?:AS\s+)?([^\s]+))?\s+ON\s+([^\s=]+)\s*=\s*([^\s]+)`)
	matches := joinPattern.FindAllStringSubmatch(joinStr, -1)

	// The error quotes the first word of the unread part, and only when it is a
	// name: the rest can hold a value.
	if unread := strings.Fields(joinPattern.ReplaceAllString(joinStr, " ")); len(unread) > 0 {
		first := "a text that is not a name"
		if utils2.IsValidIdentifier(unread[0]) {
			first = strconv.Quote(unread[0])
		}
		return errors.Errorf("INVALID_JOIN_SYNTAX:Could not parse JOIN clause: %d words are not understood, from %s on; allowed: one or more <INNER|LEFT|RIGHT|FULL> JOIN <table> [AS] [<alias>] ON <field> = <field>; for more conditions, use a view", len(unread), first)
	}

	for _, match := range matches {
		joinTypeStr := strings.ToUpper(strings.TrimSpace(match[1]))
		tableName := strings.TrimSpace(match[2])
		alias := strings.TrimSpace(match[3])
		leftField := strings.TrimSpace(match[4])
		rightField := strings.TrimSpace(match[5])

		// Validate table name
		if err := validateFieldName(tableName); err != nil {
			return errors.Wrapf(err, "INVALID_JOIN_TABLE_NAME")
		}

		// Validate alias if provided
		if alias != "" {
			// Skip "ON" keyword if it was captured as alias
			if strings.ToUpper(alias) == "ON" {
				alias = ""
			} else if err := validateFieldName(alias); err != nil {
				return errors.Wrapf(err, "INVALID_JOIN_ALIAS")
			}
		}

		// Validate ON fields
		if err := validateFieldName(leftField); err != nil {
			return errors.Wrapf(err, "INVALID_JOIN_ON_LEFT_FIELD")
		}
		if err := validateFieldName(rightField); err != nil {
			return errors.Wrapf(err, "INVALID_JOIN_ON_RIGHT_FIELD")
		}

		// Map join type
		var jt builder.JoinType
		switch joinTypeStr {
		case "INNER":
			jt = builder.JoinTypeInner
		case "LEFT":
			jt = builder.JoinTypeLeft
		case "RIGHT":
			jt = builder.JoinTypeRight
		case "FULL":
			jt = builder.JoinTypeFull
		default:
			return errors.Errorf("INVALID_JOIN_TYPE:%s", joinTypeStr)
		}

		qb.Joins = append(qb.Joins, builder.JoinDef{
			Type:    jt,
			Table:   tableName,
			Alias:   alias,
			OnLeft:  leftField,
			OnRight: rightField,
		})
	}

	return nil
}

// freeParamName returns name when no argument holds it yet, otherwise the
// first name_<n> (n from 2) that none does.
func freeParamName(args utils.JSON, name string) string {
	if _, taken := args[name]; !taken {
		return name
	}
	for i := 2; ; i++ {
		candidate := fmt.Sprintf("%s_%d", name, i)
		if _, taken := args[candidate]; !taken {
			return candidate
		}
	}
}

// executeEncryptedSelect executes SELECT with encrypted column decryption.
//
// SECURITY: This function uses SelectQueryBuilder to prevent SQL injection.
// - Field names validated with IsValidIdentifier()
// - ORDER BY directions validated (asc/desc only)
// - WHERE values always parameterized
// - JOIN clauses parsed and validated (table names, aliases, ON conditions)
//
// Parameters:
//   - joinSQLPart: Supports nil, []builder.JoinDef (preferred), or string (validated)
//     String format: "INNER|LEFT|RIGHT|FULL JOIN table [AS alias] ON field1 = field2"
//     All components are validated for SQL injection protection
//   - orderBy: Field names validated, only asc/desc allowed
//   - where: Field names validated, values parameterized
func executeEncryptedSelect(
	ctx context.Context,
	dtx *databases.DXDatabaseTx,
	tableName string,
	fieldTypeMapping db.DXDatabaseTableFieldTypeMapping,
	dbType base.DXDatabaseType,
	fieldNames []string,
	encryptionColumns []EncryptionColumn,
	where utils.JSON,
	joinSQLPart any,
	orderBy db.DXDatabaseTableFieldsOrderBy,
	limit any,
	forUpdatePart any,
) (*db.DXDatabaseTableRowsInfo, []utils.JSON, error) {

	// 1. Create query builder
	qb := builder.NewSelectQueryBuilderWithSource(dbType, tableName)

	// 2. Build SELECT fields with decryption
	if len(fieldNames) == 0 {
		qb.Select("*")
		// When SELECT *, only add encrypted columns that view doesn't have
		// to avoid duplicate columns (e.g., "SELECT *, fullname, email" would duplicate those fields)
		for _, col := range encryptionColumns {
			if !col.ViewHasDecrypt {
				// View doesn't have this decrypted - add manual decryption
				expr := db.DecryptExpression(dbType, col.FieldName, col.EncryptionKeyDef.SessionKey)
				qb.Select(fmt.Sprintf("%s AS %s", expr, col.AliasName))
			}
			// If ViewHasDecrypt=true, column already included in SELECT *
		}
	} else {
		// Specific fields requested - select them explicitly
		for _, field := range fieldNames {
			if err := validateFieldName(field); err != nil {
				return nil, nil, err
			}
			qb.Select(field)
		}
		// Add encrypted columns with decryption expressions
		for _, col := range encryptionColumns {
			if col.ViewHasDecrypt {
				qb.Select(col.AliasName)
			} else {
				expr := db.DecryptExpression(dbType, col.FieldName, col.EncryptionKeyDef.SessionKey)
				qb.Select(fmt.Sprintf("%s AS %s", expr, col.AliasName))
			}
		}
	}

	// 3. Convert and validate JOIN clause
	if err := convertJoinToQueryBuilder(qb, joinSQLPart); err != nil {
		return nil, nil, err
	}

	// 4. Build WHERE clause with validation.
	//
	// The keys are walked in sorted order, and every expression's Arguments are
	// bound before any plain entry is named: the names an expression brings are
	// fixed by its caller, while a plain entry's name is ours to choose, so it
	// takes one no other argument holds. Walking the map as it comes let a
	// plain entry take an expression's name first and overwrite its value, or
	// be refused as a clash, depending on Go's map order.
	whereKeys := make([]string, 0, len(where))
	for fieldName := range where {
		if err := validateFieldName(fieldName); err != nil {
			return nil, nil, err
		}
		whereKeys = append(whereKeys, fieldName)
	}
	sort.Strings(whereKeys)
	for _, fieldName := range whereKeys {
		if sqlExpr, ok := where[fieldName].(db.SQLExpression); ok {
			if err := sqlExpr.MergeArgumentsInto(qb.Args); err != nil {
				return nil, nil, errors.Wrapf(err, "WHERE %s", fieldName)
			}
		}
	}
	for _, fieldName := range whereKeys {
		value := where[fieldName]
		if value == nil {
			qb.And(qb.QuoteIdentifier(fieldName) + " IS NULL")
		} else if sqlExpr, ok := value.(db.SQLExpression); ok {
			qb.And(db.SQLExpressionForDatabaseType(sqlExpr, qb.DbType))
		} else {
			paramName := freeParamName(qb.Args, qb.GenerateParamName(fieldName))
			qb.AndWithParam(
				qb.QuoteIdentifier(fieldName)+" = :"+paramName,
				paramName,
				value,
			)
		}
	}

	// 5. Build ORDER BY with validation
	if orderBy != nil {
		for fieldName, direction := range orderBy {
			if err := validateFieldName(fieldName); err != nil {
				return nil, nil, err
			}
			if err := validateOrderByDirection(direction); err != nil {
				return nil, nil, err
			}
			qb.AddOrderBy(fieldName, strings.ToLower(direction), "")
		}
	}

	// 6. Add LIMIT
	if limit != nil {
		switch v := limit.(type) {
		case int:
			qb.Limit(int64(v))
		case int16:
			qb.Limit(int64(v))
		case int32:
			qb.Limit(int64(v))
		case int64:
			qb.Limit(v)
		default:
			return nil, nil, fmt.Errorf("SHOULD_NOT_HAPPEN:CANT_CONVERT_LIMIT_TO_INT64")
		}
	}

	// 7. Add FOR UPDATE
	if forUpdatePart != nil {
		if forUpdateStr, ok := forUpdatePart.(string); ok && forUpdateStr != "" {
			qb.ForUpdatePart = forUpdateStr
		} else if forUpdateBool, ok := forUpdatePart.(bool); ok && forUpdateBool {
			qb.ForUpdate()
		}
	}

	// 8. Execute query
	rowsInfo, rows, err := query.TxSelectWithSelectQueryBuilder2(ctx, dtx, qb, fieldTypeMapping)
	if err != nil {
		return nil, nil, errors.Wrap(err, "ENCRYPTED_SELECT_ERROR")
	}

	// 9. Convert the decrypted output columns from []byte to string.
	//
	// Row values are already type-normalised by the query layer, but a decrypted
	// column cannot be: MariaDB's AES_DECRYPT() yields a binary string that the
	// driver reports exactly like a BLOB, so the normaliser leaves it alone.
	// Convert only the decrypted aliases — the blanket loop this replaces ran
	// over every column and silently corrupted genuine binary data.
	for _, row := range rows {
		for _, col := range encryptionColumns {
			db.TextColumnToString(row, col.AliasName)
		}
	}

	return rowsInfo, rows, nil
}

// executeEncryptedPaging executes paging query with encrypted column decryption.
//
// SECURITY: This function uses SelectQueryBuilder to prevent SQL injection.
// - ORDER BY string parsed and validated (field names and directions)
// - WHERE clause provided by caller (assumed to be already parameterized)
// - All field names validated with IsValidIdentifier()
func executeEncryptedPaging(
	ctx context.Context,
	dtx *databases.DXDatabaseTx,
	tableName string,
	dbType base.DXDatabaseType,
	columns []string,
	encryptionColumns []EncryptionColumn,
	whereClause string,
	whereArgs utils.JSON,
	orderBy string,
	rowPerPage int64,
	pageIndex int64,
) (*PagingResult, error) {

	// 1. COUNT query
	qbCount := builder.NewSelectQueryBuilderWithSource(dbType, tableName)
	if whereClause != "" {
		qbCount.And(whereClause)
		qbCount.Args = whereArgs
	}

	totalRows, err := query.TxCountWithSelectQueryBuilder2(ctx, dtx, qbCount)
	if err != nil {
		return nil, errors.Wrap(err, "ENCRYPTED_PAGING_COUNT_ERROR")
	}

	// 2. Calculate pagination. rowPerPage 0 (or less) answers every row with
	// total pages 0, as the plain paging path does.
	offset := int64(0)
	totalPages := int64(0)
	if rowPerPage > 0 {
		offset = (pageIndex - 1) * rowPerPage
		if offset < 0 {
			offset = 0
		}
		totalPages = (totalRows + rowPerPage - 1) / rowPerPage
	}

	// 3. SELECT query builder
	qbSelect := builder.NewSelectQueryBuilderWithSource(dbType, tableName)

	// 4. Build SELECT fields with decryption
	if len(columns) == 0 {
		qbSelect.Select("*")
	} else {
		for _, field := range columns {
			if err := validateFieldName(field); err != nil {
				return nil, err
			}
			qbSelect.Select(field)
		}
	}

	// Add encrypted columns
	for _, col := range encryptionColumns {
		if col.ViewHasDecrypt {
			qbSelect.Select(col.AliasName)
		} else {
			expr := db.DecryptExpression(dbType, col.FieldName, col.EncryptionKeyDef.SessionKey)
			qbSelect.Select(fmt.Sprintf("%s AS %s", expr, col.AliasName))
		}
	}

	// 5. Add WHERE
	if whereClause != "" {
		qbSelect.And(whereClause)
		qbSelect.Args = whereArgs
	}

	// 6. Parse and validate ORDER BY string
	if orderBy != "" {
		parts := strings.Split(orderBy, ",")
		for _, part := range parts {
			part = strings.TrimSpace(part)
			tokens := strings.Fields(part)
			if len(tokens) == 0 {
				continue
			}

			fieldName := tokens[0]
			direction := "asc"
			nullPlacement := ""

			if len(tokens) >= 2 {
				direction = tokens[1]
			}
			if len(tokens) >= 4 && strings.ToLower(tokens[2]) == "nulls" {
				nullPlacement = tokens[3]
			}

			if err := validateFieldName(fieldName); err != nil {
				return nil, err
			}
			if err := validateOrderByDirection(direction); err != nil {
				return nil, err
			}

			qbSelect.AddOrderBy(fieldName, strings.ToLower(direction), strings.ToLower(nullPlacement))
		}
	}

	// 7. Add LIMIT/OFFSET
	if rowPerPage > 0 {
		qbSelect.Limit(rowPerPage)
		qbSelect.Offset(offset)
	}

	// 8. Execute query (no fieldTypeMapping since we handle it manually)
	rowsInfo, rows, err := query.TxSelectWithSelectQueryBuilder2(ctx, dtx, qbSelect, nil)
	if err != nil {
		return nil, errors.Wrap(err, "ENCRYPTED_PAGING_QUERY_ERROR")
	}

	// 9. Convert the decrypted output columns from []byte to string; see
	// executeEncryptedSelect for why only the aliases and not the whole row.
	for _, row := range rows {
		for _, col := range encryptionColumns {
			db.TextColumnToString(row, col.AliasName)
		}
	}

	return &PagingResult{
		RowsInfo:   rowsInfo,
		Rows:       rows,
		TotalRows:  totalRows,
		TotalPages: totalPages,
	}, nil
}
