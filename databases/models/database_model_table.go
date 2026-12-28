package models

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/types"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/shopspring/decimal"
)

// ============================================================================
// ModelDBTable - Table entity (embeds ModelDBEntity)
// ============================================================================

type ModelDBKeySource int

const (
	ModelDBKeySourceRaw ModelDBKeySource = iota
	ModelDBKeySourceEnv
	ModelDBKeySourceConfig
	ModelDBKeySourceDbSessionCurrentSetting
	ModelDBKeySourceSecureMemory
)

type ModelDBField struct {
	Owner                  *ModelDBTable
	Order                  int
	Type                   types.DataType
	IsPrimaryKey           bool
	IsAutoIncrement        bool
	IsNotNull              bool
	IsUnique               bool
	DefaultValue           any                         // SQL expression for DEFAULT clause (used when DefaultValueByDBType not specified)
	DefaultValueByDBType   map[base.DXDatabaseType]any // Database-specific default values. Keys: "postgresql", "sqlserver", "oracle", "mariadb"
	References             string                      // Foreign key reference in format "schema.table.field"
	ResolvedReferenceField *ModelDBField               // Resolved reference field pointer (set by NewModelDBTable)

	// for encrypted field only
	DecryptedFieldName  string
	EncryptionKeySource ModelDBKeySource // "config" (PostgreSQL current_setting), "literal", "env"
	EncryptionKeyValue  string           // e.g., "app.encryption_key" for config, or literal key value
	HashFieldName       string           // e.g., "fullname_hashed" - companion hash field name
	HashSaltKeySource   ModelDBKeySource // "config", "literal", "env"
	HashSaltKeyValue    string           // salt value or config name

	// for generated/computed columns
	IsGenerated                 bool                           // true = this column is generated/computed
	GeneratedExpression         string                         // default SQL expression (used when GeneratedExpressionByDBType not specified)
	GeneratedExpressionByDBType map[base.DXDatabaseType]string // database-specific expressions (syntax varies across engines)
	IsStored                    bool                           // true = STORED/PERSISTED, false = VIRTUAL
}

func (f *ModelDBField) GetName() string {
	if f.Owner == nil {
		return ""
	}
	for k, v := range f.Owner.Fields {
		if v == f {
			return k
		}
	}
	return ""
}

type ModelDBTable struct {
	ModelDBEntity
	Fields            map[string]*ModelDBField
	TDE               ModelDBTDEConfig // Database-specific TDE configuration
	UseTableSuffix    bool
	PhysicalTableName string
	Indexes           []*ModelDBIndex   // Indexes on this table
	Triggers          []*ModelDBTrigger // Triggers on this table
}

// NewModelDBTable creates a new databases table and registers it with the schema.
// Note: ModelDBField References are resolved lazily by ModelDB.Init() using the Order field.
func NewModelDBTable(schema *ModelDBSchema, name string, order int, fields map[string]*ModelDBField, tde ModelDBTDEConfig) *ModelDBTable {
	dbTable := &ModelDBTable{
		ModelDBEntity: ModelDBEntity{
			Name:   name,
			Type:   ModelDBEntityTypeTable,
			Order:  order,
			Schema: schema,
		},
		Fields: fields,
		TDE:    tde,
	}
	if schema != nil {
		schema.Tables = append(schema.Tables, dbTable)
	}
	for _, field := range dbTable.Fields {
		field.Owner = dbTable
	}
	return dbTable
}

// ============================================================================
// ModelDBTable Methods
// ============================================================================

// TableName returns the physical table name (without a schema prefix)
func (t *ModelDBTable) TableName() string {
	if t.PhysicalTableName != "" {
		return t.PhysicalTableName
	}
	if t.UseTableSuffix {
		return t.Name + "_t"
	}
	return t.Name
}

// FullTableName returns the table name with schema prefix if schema is set
func (t *ModelDBTable) FullTableName() string {
	if t.Schema != nil && t.Schema.Name != "" {
		return t.Schema.Name + "." + t.TableName()
	}
	return t.TableName()
}

// referenceName is the name views, materialized views and triggers give this
// table. On MariaDB it is the single identifier CREATE TABLE makes
// (qualifiedTableName: `schema.table`); written unquoted, schema.table is
// table "table" of database "schema" (BUG-126). Elsewhere the unquoted name
// folds to the table CREATE TABLE makes for the lowercase names models use.
func (t *ModelDBTable) referenceName(dbType base.DXDatabaseType) string {
	if dbType == base.DXDatabaseTypeMariaDB {
		schema := ""
		if t.Schema != nil {
			schema = t.Schema.Name
		}
		return qualifiedTableName(dbType, schema, t.TableName())
	}
	return t.FullTableName()
}

// getOrderedFields returns the field names sorted by Order, and by name where
// Order is the same: a read builds its column list and its result from two
// calls, which must agree.
func (t *ModelDBTable) getOrderedFields() []string {
	type fieldOrder struct {
		name  string
		order int
	}
	var fields []fieldOrder
	for name, field := range t.Fields {
		fields = append(fields, fieldOrder{name: name, order: field.Order})
	}
	sort.Slice(fields, func(i, j int) bool {
		if fields[i].order != fields[j].order {
			return fields[i].order < fields[j].order
		}
		return fields[i].name < fields[j].name
	})
	var names []string
	for _, f := range fields {
		names = append(names, f.name)
	}
	return names
}

// CreateDDL generates a DDL script for the table based on databases type
func (t *ModelDBTable) CreateDDL(dbType base.DXDatabaseType) (string, error) {
	var sb strings.Builder
	schemaName := ""
	if t.Schema != nil {
		schemaName = t.Schema.Name
	}
	tableName := qualifiedTableName(dbType, schemaName, t.TableName())

	sb.WriteString(fmt.Sprintf("CREATE TABLE"+" %s (\n", tableName))

	var columns []string
	for _, fieldName := range t.getOrderedFields() {
		field := t.Fields[fieldName]
		colDef := t.fieldToDDL(fieldName, *field, dbType)
		columns = append(columns, colDef)
	}

	sb.WriteString("    " + strings.Join(columns, ",\n    "))
	sb.WriteString("\n)")

	// Add databases-specific TDE options
	sb.WriteString(t.buildTDEClause(dbType))

	sb.WriteString(";\n")

	// SQL Server only: for each nullable UNIQUE column the inline UNIQUE was
	// skipped (see fieldToDDL) — emit a FILTERED unique index so multiple NULLs
	// are allowed while non-NULL values stay unique, matching PG/MariaDB/Oracle.
	if dbType == base.DXDatabaseTypeSQLServer {
		for _, fieldName := range t.getOrderedFields() {
			field := t.Fields[fieldName]
			if field.IsUnique && !field.IsPrimaryKey && !field.IsNotNull {
				col := quoteIdent(dbType, fieldName)
				idxName := quoteIdent(dbType, t.TableName()+"_"+fieldName+"_uidx")
				sb.WriteString(fmt.Sprintf("CREATE UNIQUE NONCLUSTERED INDEX %s ON %s (%s) WHERE %s IS NOT NULL;\n",
					idxName, tableName, col, col))
			}
		}
	}

	return sb.String(), nil
}

// buildTDEClause generates the databases-specific TDE clause for CREATE TABLE
func (t *ModelDBTable) buildTDEClause(dbType base.DXDatabaseType) string {
	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		// PostgreSQL: Use table access method for TDE (t.g., "tde_heap" with pg_tde extension)
		if t.TDE.ModelDBPostgreSQLAccessMethod != "" {
			return fmt.Sprintf(" USING %s", t.TDE.ModelDBPostgreSQLAccessMethod)
		}
	case base.DXDatabaseTypeOracle:
		// Oracle: Specify tablespace for encrypted storage
		if t.TDE.OracleTablespace != "" {
			return fmt.Sprintf(" TABLESPACE %s", t.TDE.OracleTablespace)
		}
	case base.DXDatabaseTypeSQLServer:
		// SQL Server: TDE is databases-level, no per-table syntax
		// Add a comment to indicate TDE expectation if enabled
		if t.TDE.SQLServerTDEEnabled {
			return " /* TDE enabled at databases level */"
		}
	case base.DXDatabaseTypeMariaDB:
		// MariaDB/MySQL: Use an ENCRYPTION table option for InnoDB
		if t.TDE.MariaDBEncryption == "Y" {
			return " ENCRYPTION='Y'"
		}
	default:
		// No TDE support for unknown databases types
	}
	return ""
}

func (t *ModelDBTable) fieldToDDL(fieldName string, field ModelDBField, dbType base.DXDatabaseType) string {

	// Generated/computed column — completely different DDL syntax
	if field.IsGenerated {
		return t.generatedColumnDDL(fieldName, field, dbType)
	}

	var sb strings.Builder

	// Get the SQL data type for this databases type
	sqlType := ""
	if field.Type.TypeByDatabaseType != nil {
		sqlType = field.Type.TypeByDatabaseType[dbType]
	}
	if sqlType == "" {
		sqlType = "TEXT" // Fallback if no type mapping exists
	}

	sb.WriteString(fmt.Sprintf("%s %s", quoteIdent(dbType, fieldName), sqlType))

	// DEFAULT must come BEFORE the NOT NULL / constraint clauses: Oracle requires
	// `col type DEFAULT x NOT NULL` (a `NOT NULL DEFAULT x` order is ORA-03076),
	// and PG/MariaDB/SQL Server accept DEFAULT-first too — so emit it here for all.
	defaultValue := t.getDefaultValueForDBType(field, dbType)
	if defaultValue != "" {
		sb.WriteString(fmt.Sprintf(" DEFAULT %s", defaultValue))
	}

	// Add PRIMARY KEY constraint
	if field.IsPrimaryKey {
		sb.WriteString(" PRIMARY KEY")
	}

	// Add NOT NULL constraint
	if field.IsNotNull && !field.IsPrimaryKey { // PRIMARY KEY implies NOT NULL
		sb.WriteString(" NOT NULL")
	}

	// Add UNIQUE constraint. SQL Server treats NULLs as equal in a UNIQUE
	// constraint, so a nullable UNIQUE column rejects a second NULL row (unlike
	// PostgreSQL/MariaDB/Oracle, which allow multiple NULLs). For that one case we
	// SKIP the inline UNIQUE here and emit a FILTERED unique index
	// (WHERE col IS NOT NULL) in CreateDDL instead — restoring multi-NULL
	// semantics. Every other engine, and every NOT-NULL unique column, keeps the
	// inline UNIQUE unchanged.
	if field.IsUnique && !field.IsPrimaryKey { // PRIMARY KEY implies UNIQUE
		if !(dbType == base.DXDatabaseTypeSQLServer && !field.IsNotNull) {
			sb.WriteString(" UNIQUE")
		}
	}

	// Add REFERENCES constraint for foreign keys
	if field.References != "" {
		// References format: "schema.table.field"
		parts := strings.Split(field.References, ".")
		if len(parts) == 3 {
			sb.WriteString(fmt.Sprintf(" REFERENCES %s (%s)",
				qualifiedTableName(dbType, parts[0], t.referencedTableName(parts[0], parts[1])),
				quoteIdent(dbType, parts[2])))
		}
	}

	return sb.String()
}

// referencedTableName is the physical name of the model table a References
// string names. ModelDB.Init resolves References by the model's table name,
// so a table with a suffix or a physical name has to be written as CREATE
// TABLE made it (BUG-139). A name no model table has is kept as written.
func (t *ModelDBTable) referencedTableName(schemaName, tableName string) string {
	if t.Schema == nil || t.Schema.DB == nil {
		return tableName
	}
	for _, schema := range t.Schema.DB.Schemas {
		if schema.Name != schemaName {
			continue
		}
		for _, table := range schema.Tables {
			if table.Name == tableName {
				return table.TableName()
			}
		}
	}
	return tableName
}

// generatedColumnDDL generates DDL for a generated/computed column per database engine
func (t *ModelDBTable) generatedColumnDDL(fieldName string, field ModelDBField, dbType base.DXDatabaseType) string {
	// Resolve expression: per-DB first, then generic fallback
	expr := field.GeneratedExpression
	if field.GeneratedExpressionByDBType != nil {
		if dbExpr, ok := field.GeneratedExpressionByDBType[dbType]; ok && dbExpr != "" {
			expr = dbExpr
		}
	}

	sqlType := ""
	if field.Type.TypeByDatabaseType != nil {
		sqlType = field.Type.TypeByDatabaseType[dbType]
	}
	if sqlType == "" {
		sqlType = "TEXT"
	}

	// Quoted like every other column (BUG-127), except a PostgreSQL name
	// with capitals: unquoted it has always been folded to lower case, and
	// quoting it now would create a different column than existing tables
	// have.
	if dbType != base.DXDatabaseTypePostgreSQL && dbType != base.DXDatabaseTypePostgresSQLV2 || fieldName == strings.ToLower(fieldName) {
		fieldName = quoteIdent(dbType, fieldName)
	}

	switch dbType {
	case base.DXDatabaseTypePostgreSQL, base.DXDatabaseTypePostgresSQLV2:
		// PostgreSQL: only STORED supported
		return fmt.Sprintf("%s %s GENERATED ALWAYS AS (%s) STORED", fieldName, sqlType, expr)

	case base.DXDatabaseTypeMariaDB:
		// MySQL/MariaDB: STORED or VIRTUAL
		storage := "VIRTUAL"
		if field.IsStored {
			storage = "STORED"
		}
		return fmt.Sprintf("%s %s GENERATED ALWAYS AS (%s) %s", fieldName, sqlType, expr, storage)

	case base.DXDatabaseTypeSQLServer:
		// SQL Server: computed column — no data type declaration
		persisted := ""
		if field.IsStored {
			persisted = " PERSISTED"
		}
		return fmt.Sprintf("%s AS (%s)%s", fieldName, expr, persisted)

	case base.DXDatabaseTypeOracle:
		// Oracle 12c+: only VIRTUAL supported
		return fmt.Sprintf("%s %s GENERATED ALWAYS AS (%s) VIRTUAL", fieldName, sqlType, expr)

	default:
		// Fallback: PostgreSQL syntax
		return fmt.Sprintf("%s %s GENERATED ALWAYS AS (%s) STORED", fieldName, sqlType, expr)
	}
}

// isStringFieldType checks if the field type is a string type that should be quoted in SQL
func isStringFieldType(field ModelDBField) bool {
	switch field.Type.GoType {
	case types.GoTypeString, types.GoTypeStringPointer:
		return true
	default:
		return false
	}
}

// getDefaultValueForDBType returns the appropriate default value for the given databases type
// Priority: 1. ModelDBField.DefaultValueByDBType, 2. ModelDBField.DefaultValue, 3. ModelDBField.Type.DefaultValueByDatabaseType
// For string fields, the value will be automatically quoted with SQL single quotes
func (t *ModelDBTable) getDefaultValueForDBType(field ModelDBField, dbType base.DXDatabaseType) string {

	// 1. Check if the field has a databases-specific default
	if field.DefaultValueByDBType != nil {
		if dbDefault, ok := field.DefaultValueByDBType[dbType]; ok && dbDefault != nil {
			return valueToSQLLiteral(field, dbDefault)
		}
	}

	// 2. Check field's generic default value (engine-aware for the common sentinels)
	if field.DefaultValue != nil {
		return renderDefaultForDBType(dbType, field, field.DefaultValue)
	}

	// 3. Check DataType's databases-specific default (t.g., DataTypeUID) - only if IsAutoIncrement is true
	if field.IsAutoIncrement && field.Type.DefaultValueByDatabaseType != nil {
		if dbDefault, ok := field.Type.DefaultValueByDatabaseType[dbType]; ok && dbDefault != "" {
			return dbDefault
		}
	}

	return ""
}

// valueToSQLLiteral converts a value to SQL literal format based on field type
// For string fields, the value is wrapped with SQL single quotes
// For other types, the value is converted to string as-is
func valueToSQLLiteral(field ModelDBField, v any) string {
	if v == nil {
		return ""
	}

	// For string field types, wrap with SQL single quotes
	if isStringFieldType(field) {
		if strVal, ok := v.(string); ok {
			// Escape single quotes by doubling them
			escaped := strings.ReplaceAll(strVal, "'", "''")
			return fmt.Sprintf("'%s'", escaped)
		}
	}

	// For non-string types, use anyToString
	return anyToString(v)
}

// anyToString converts any value to string for DDL generation
func anyToString(v any) string {
	if v == nil {
		return ""
	}
	switch val := v.(type) {
	case string:
		return val
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return fmt.Sprintf("%d", val)
	case float32, float64:
		return fmt.Sprintf("%v", val)
	case bool:
		if val {
			return "true"
		}
		return "false"
	default:
		return fmt.Sprintf("%v", val)
	}
}

// SelectOne selects a single row from the table
func (t *ModelDBTable) SelectOne(db SQLExecutor, dbType base.DXDatabaseType, where string, args ...any) (utils.JSON, error) {
	columns := t.buildSelectColumns()
	tableName := t.referenceName(dbType)

	var query string
	if dbType == base.DXDatabaseTypeSQLServer {
		// language=text
		query = fmt.Sprintf("SELECT TOP 1 %s FROM %s WHERE %s", columns, tableName, where)
	} else if dbType == base.DXDatabaseTypeOracle {
		// Oracle has no LIMIT (BUG-130).
		// language=text
		query = fmt.Sprintf("SELECT %s FROM %s WHERE %s FETCH FIRST 1 ROWS ONLY", columns, tableName, where)
	} else {
		// language=text
		query = fmt.Sprintf("SELECT %s FROM %s WHERE %s LIMIT 1", columns, tableName, where)
	}
	row := db.QueryRowContext(context.Background(), query, args...)
	return t.scanRow(row)
}

// SelectMany selects multiple rows from the table
func (t *ModelDBTable) SelectMany(db SQLExecutor, dbType base.DXDatabaseType, where string, args ...any) ([]utils.JSON, error) {
	columns := t.buildSelectColumns()
	tableName := t.referenceName(dbType)

	// language=text
	query := fmt.Sprintf("SELECT %s FROM %s", columns, tableName)
	if where != "" {
		query += " WHERE " + where
	}

	rows, err := db.QueryContext(context.Background(), query, args...)
	if err != nil {
		return nil, err
	}
	defer func(rows *sql.Rows) {
		err := rows.Close()
		if err != nil {
			// suppress it
			return
		}
	}(rows)

	var results []utils.JSON
	for rows.Next() {
		result, err := t.scanRows(rows)
		if err != nil {
			return nil, err
		}
		results = append(results, result)
	}
	return results, rows.Err()
}

// Insert inserts a new row into the table. db is a *sql.DB, *sql.Conn or
// *sql.Tx; when a key source reads a session setting, it is the connection
// the setting was made on (WithSessionConfig, BUG-146).
func (t *ModelDBTable) Insert(db SQLExecutor, dbType base.DXDatabaseType, data utils.JSON) error {
	columns, values, bound, err := t.buildInsert(dbType, data)
	if err != nil {
		return err
	}
	args := bound.send()
	values = bound.number(values, 0)

	if err := bound.checkSessions(context.Background(), db); err != nil {
		return err
	}

	tableName := t.referenceName(dbType)
	// language=text
	query := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", tableName, columns, values)
	_, err = db.ExecContext(context.Background(), query, args...)
	return err
}

// Update updates existing rows in the table, on db as Insert. An empty where is refused before
// anything is sent: it would write "WHERE " with nothing after it (BUG-141).
func (t *ModelDBTable) Update(db SQLExecutor, dbType base.DXDatabaseType, data utils.JSON, where string, whereArgs ...any) error {
	query, args, bound, err := t.updateStatementBound(dbType, data, where, whereArgs...)
	if err != nil {
		return err
	}
	if err := bound.checkSessions(context.Background(), db); err != nil {
		return err
	}
	_, err = db.ExecContext(context.Background(), query, args...)
	return err
}

// updateStatement is the UPDATE that Update sends and its arguments.
func (t *ModelDBTable) updateStatement(dbType base.DXDatabaseType, data utils.JSON, where string, whereArgs ...any) (string, []any, error) {
	query, args, _, err := t.updateStatementBound(dbType, data, where, whereArgs...)
	return query, args, err
}

// updateStatementBound is updateStatement with the statement's bound
// arguments, which name the session settings it reads.
func (t *ModelDBTable) updateStatementBound(dbType base.DXDatabaseType, data utils.JSON, where string, whereArgs ...any) (string, []any, *modelArgs, error) {
	if strings.TrimSpace(where) == "" {
		return "", nil, nil, fmt.Errorf("UPDATE without WHERE clause is not allowed: table=%s", t.referenceName(dbType))
	}
	setClause, bound, err := t.buildUpdate(dbType, data)
	if err != nil {
		return "", nil, nil, err
	}

	// The caller numbers its WHERE placeholders after the SET values; a key
	// or salt bound on SQL Server or PostgreSQL goes after both (BUG-133).
	args := bound.send(whereArgs...)
	setClause = bound.number(setClause, len(whereArgs))
	tableName := t.referenceName(dbType)
	// language=text
	return fmt.Sprintf("UPDATE %s SET %s WHERE %s", tableName, setClause, where), args, bound, nil
}

// Delete deletes the rows matching where. dbType names the table as CREATE
// TABLE made it: on MariaDB a schema table is the one identifier
// `schema.table` (BUG-135). An empty where is refused before anything is sent,
// as Update refuses it (BUG-186).
func (t *ModelDBTable) Delete(db SQLExecutor, dbType base.DXDatabaseType, where string, args ...any) error {
	tableName := t.referenceName(dbType)
	if strings.TrimSpace(where) == "" {
		return fmt.Errorf("DELETE without WHERE clause is not allowed: table=%s", tableName)
	}
	// language=text
	query := fmt.Sprintf("DELETE FROM %s WHERE %s", tableName, where)
	_, err := db.ExecContext(context.Background(), query, args...)
	return err
}

// buildSelectColumns returns column names for SELECT
func (t *ModelDBTable) buildSelectColumns() string {
	return strings.Join(t.getOrderedFields(), ", ")
}

func (t *ModelDBTable) buildInsertData(dbType base.DXDatabaseType, data utils.JSON) (columns string, values string, args []any, err error) {
	columns, values, bound, err := t.buildInsert(dbType, data)
	if err != nil {
		return "", "", nil, err
	}
	return columns, bound.number(values, 0), bound.send(), nil
}

// buildInsert builds the column list and the VALUES of an INSERT, binding
// every value, key and salt in the order the statement reads them.
func (t *ModelDBTable) buildInsert(dbType base.DXDatabaseType, data utils.JSON) (columns string, values string, bound *modelArgs, err error) {
	var cols []string
	var vals []string
	bound = newModelArgs(dbType)

	// Track which decrypted field names we've processed (to avoid duplicates)
	processedDecryptedFields := make(map[string]bool)

	for _, fieldName := range t.getOrderedFields() {
		field := t.Fields[fieldName]

		// Skip generated/computed columns — DB calculates these
		if field.IsGenerated {
			continue
		}

		// Check if this is an encrypted field with DecryptedFieldName
		if field.DecryptedFieldName != "" && field.EncryptionKeyValue != "" {
			// Look for value using DecryptedFieldName (e.g., "fullname")
			val, ok := data[field.DecryptedFieldName]
			if !ok {
				continue
			}

			// Skip if already processed
			if processedDecryptedFields[field.DecryptedFieldName] {
				continue
			}
			processedDecryptedFields[field.DecryptedFieldName] = true

			// Add an encrypted column
			expr, err := t.encryptExpression(dbType, bound, fieldName, field.EncryptionKeySource, field.EncryptionKeyValue, val)
			if err != nil {
				return "", "", nil, err
			}
			cols = append(cols, fieldName)
			vals = append(vals, expr)

			// Add hash column if specified
			if field.HashFieldName != "" {
				expr, err := t.hashExpression(dbType, bound, fieldName, field.HashSaltKeySource, field.HashSaltKeyValue, val)
				if err != nil {
					return "", "", nil, err
				}
				cols = append(cols, field.HashFieldName)
				vals = append(vals, expr)
			}
			continue
		}

		// Regular field - check if value exists in data
		val, ok := data[fieldName]
		if !ok {
			continue
		}

		// Skip hash fields that are auto-generated (they will be added by encrypted field processing)
		if t.isAutoGeneratedHashField(fieldName) {
			continue
		}

		// Validate incoming value matches expected type
		if err := t.validateFieldValue(fieldName, field, val); err != nil {
			return "", "", nil, err
		}

		cols = append(cols, fieldName)
		vals = append(vals, bound.bind(NormalizeFieldValueForDBType(field, dbType, val)))
	}

	return strings.Join(cols, ", "), strings.Join(vals, ", "), bound, nil
}

// isAutoGeneratedHashField checks if a field is a hash field makauto-generated by an encrypted field
func (t *ModelDBTable) isAutoGeneratedHashField(fieldName string) bool {
	for _, field := range t.Fields {
		if field.HashFieldName == fieldName {
			return true
		}
	}
	return false
}

// encryptExpression binds val and returns the databases-specific encryption
// expression for the column fieldName.
func (t *ModelDBTable) encryptExpression(dbType base.DXDatabaseType, bound *modelArgs, fieldName string, keySource ModelDBKeySource, keyValue string, val any) (string, error) {
	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		placeholder := bound.bind(val)
		keyExpr, err := t.keyExpression(dbType, bound, fieldName, keySource, keyValue)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("pgp_sym_encrypt(%s, %s)", placeholder, keyExpr), nil
	case base.DXDatabaseTypeSQLServer:
		keyExpr, err := t.keyExpression(dbType, bound, fieldName, keySource, keyValue)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("ENCRYPTBYPASSPHRASE(%s, %s)", keyExpr, bound.bind(val)), nil
	case base.DXDatabaseTypeOracle:
		// The package DXLIB_CRYPTO (OracleCryptoSetupStatements) encrypts;
		// the old UTL_RAW.CAST_TO_RAW(value) stored the plain value (BUG-144).
		// Oracle binds by position, so the value is bound before the key.
		placeholder := bound.bind(val)
		keyExpr, err := t.keyExpression(dbType, bound, fieldName, keySource, keyValue)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s.ENCRYPT(%s, %s)", OracleCryptoPackage, placeholder, keyExpr), nil
	case base.DXDatabaseTypeMariaDB:
		placeholder := bound.bind(val)
		keyExpr, err := t.keyExpression(dbType, bound, fieldName, keySource, keyValue)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("AES_ENCRYPT(%s, %s)", placeholder, keyExpr), nil
	default:
		return bound.bind(val), nil
	}
}

// hashExpression binds val and returns the databases-specific hash expression
// for the hash column of fieldName, with the salt first when one is set.
func (t *ModelDBTable) hashExpression(dbType base.DXDatabaseType, bound *modelArgs, fieldName string, saltSource ModelDBKeySource, saltValue string, val any) (string, error) {
	var valueExpr string
	if saltValue != "" {
		// The salt comes first in the statement, so it is bound first.
		saltExpr, err := t.keyExpression(dbType, bound, fieldName, saltSource, saltValue)
		if err != nil {
			return "", err
		}
		valueExpr = t.concatExpression(dbType, saltExpr, bound.bind(val))
	} else {
		valueExpr = bound.bind(val)
	}

	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return fmt.Sprintf("digest(%s, 'sha256')", valueExpr), nil
	case base.DXDatabaseTypeSQLServer:
		return fmt.Sprintf("HASHBYTES('SHA2_256', %s)", valueExpr), nil
	case base.DXDatabaseTypeOracle:
		return fmt.Sprintf("DBMS_CRYPTO.HASH(UTL_RAW.CAST_TO_RAW(%s), 4)", valueExpr), nil // 4 = SHA256
	case base.DXDatabaseTypeMariaDB:
		return fmt.Sprintf("SHA2(%s, 256)", valueExpr), nil
	default:
		return valueExpr, nil
	}
}

// keyExpression returns the databases-specific expression that reads the key
// or salt of the column fieldName. A source the database reads itself
// (PostgreSQL's current_setting, a session variable) is written as that read;
// key source Raw (every engine, BUG-145), Env (every engine but PostgreSQL),
// Config (SQL Server, Oracle) and SecureMemory (every engine) are resolved here to
// their value, which is bound, never written into the statement (BUG-133). A
// source that resolves to nothing is refused.
func (t *ModelDBTable) keyExpression(dbType base.DXDatabaseType, bound *modelArgs, fieldName string, source ModelDBKeySource, value string) (string, error) {
	if value == "" {
		return "''", nil
	}

	resolved := func() (string, error) {
		v, err := ResolveKeySourceValue(source, value)
		if err == nil && v == "" {
			err = fmt.Errorf("the value is empty")
		}
		if err != nil {
			return "", fmt.Errorf("MODEL_ENCRYPTION_KEY_NOT_RESOLVED: table=%s field=%s source=%s setting=%s: %w", t.FullTableName(), fieldName, keySourceName(source), value, err)
		}
		return bound.bindSecret(v), nil
	}

	switch source {
	case ModelDBKeySourceRaw:
		// The setting is the key itself; it is bound like the other values,
		// never written between quotes into the statement (BUG-145).
		return resolved()
	case ModelDBKeySourceEnv:
		switch dbType {
		case base.DXDatabaseTypePostgreSQL:
			return fmt.Sprintf("current_setting('%s')", value), nil
		default:
			return resolved()
		}
	case ModelDBKeySourceConfig:
		switch dbType {
		case base.DXDatabaseTypePostgreSQL:
			return fmt.Sprintf("current_setting('%s')", value), nil
		case base.DXDatabaseTypeSQLServer, base.DXDatabaseTypeOracle:
			// Oracle read SYS_CONTEXT('USERENV', <name>), a namespace that
			// holds no application setting (ORA-02003, BUG-144).
			return resolved()
		case base.DXDatabaseTypeMariaDB:
			return "@" + mariaDBSessionVariable(value), nil
		default:
			return fmt.Sprintf("'%s'", value), nil
		}
	case ModelDBKeySourceSecureMemory:
		return resolved()
	case ModelDBKeySourceDbSessionCurrentSetting:
		switch dbType {
		case base.DXDatabaseTypePostgreSQL:
			return fmt.Sprintf("current_setting('%s')", value), nil
		case base.DXDatabaseTypeSQLServer:
			// SESSION_CONTEXT is a sql_variant, which ENCRYPTBYPASSPHRASE
			// (error 8116) and CONCAT (error 257) refuse; the cast is the
			// form databases and databases/db write, so one key gives the
			// same bytes in every package (BUG-149). Insert and Update
			// refuse the statement when the session does not hold it.
			bound.readsSession(t.FullTableName(), fieldName, value)
			return fmt.Sprintf("CAST(SESSION_CONTEXT(N'%s') AS NVARCHAR(MAX))", value), nil
		case base.DXDatabaseTypeOracle:
			return db.OracleSessionKeyExpression(value), nil
		case base.DXDatabaseTypeMariaDB:
			return "@" + mariaDBSessionVariable(value), nil
		default:
			return fmt.Sprintf("'%s'", value), nil
		}
	default:
		return fmt.Sprintf("'%s'", value), nil
	}
}

// concatExpression returns the databases-specific string concatenation
// expression. PostgreSQL's CONCAT takes "any", so it cannot give a bound
// $n a type and refuses the statement (SQLSTATE 42P18); both operands are
// cast to text there, since a salt from SecureMemory is a bound $n too
// (BUG-143).
func (t *ModelDBTable) concatExpression(dbType base.DXDatabaseType, expr1, expr2 string) string {
	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return fmt.Sprintf("CONCAT(%s::text, %s::text)", expr1, expr2)
	case base.DXDatabaseTypeMariaDB:
		return fmt.Sprintf("CONCAT(%s, %s)", expr1, expr2)
	case base.DXDatabaseTypeSQLServer:
		return fmt.Sprintf("CONCAT(%s, %s)", expr1, expr2)
	case base.DXDatabaseTypeOracle:
		return fmt.Sprintf("(%s || %s)", expr1, expr2)
	default:
		return fmt.Sprintf("CONCAT(%s, %s)", expr1, expr2)
	}
}

func (t *ModelDBTable) buildUpdateData(dbType base.DXDatabaseType, data utils.JSON) (setClause string, args []any, err error) {
	setClause, bound, err := t.buildUpdate(dbType, data)
	if err != nil {
		return "", nil, err
	}
	return bound.number(setClause, 0), bound.send(), nil
}

// buildUpdate builds the SET clause of an UPDATE, binding every value, key
// and salt in the order the statement reads them.
func (t *ModelDBTable) buildUpdate(dbType base.DXDatabaseType, data utils.JSON) (setClause string, bound *modelArgs, err error) {
	var sets []string
	bound = newModelArgs(dbType)

	// Track which decrypted field names we've processed (to avoid duplicates)
	processedDecryptedFields := make(map[string]bool)

	for _, fieldName := range t.getOrderedFields() {
		field := t.Fields[fieldName]

		// Skip generated/computed columns — DB calculates these
		if field.IsGenerated {
			continue
		}

		// Check if this is an encrypted field with DecryptedFieldName
		if field.DecryptedFieldName != "" && field.EncryptionKeyValue != "" {
			// Look for value using DecryptedFieldName (e.g., "fullname")
			val, ok := data[field.DecryptedFieldName]
			if !ok {
				continue
			}

			// Skip if already processed
			if processedDecryptedFields[field.DecryptedFieldName] {
				continue
			}
			processedDecryptedFields[field.DecryptedFieldName] = true

			// Add an encrypted column
			expr, err := t.encryptExpression(dbType, bound, fieldName, field.EncryptionKeySource, field.EncryptionKeyValue, val)
			if err != nil {
				return "", nil, err
			}
			sets = append(sets, fmt.Sprintf("%s = %s", fieldName, expr))

			// Add hash column if specified
			if field.HashFieldName != "" {
				expr, err := t.hashExpression(dbType, bound, fieldName, field.HashSaltKeySource, field.HashSaltKeyValue, val)
				if err != nil {
					return "", nil, err
				}
				sets = append(sets, fmt.Sprintf("%s = %s", field.HashFieldName, expr))
			}
			continue
		}

		// Regular field - check if value exists in data
		val, ok := data[fieldName]
		if !ok {
			continue
		}

		// Skip hash fields that are auto-generated
		if t.isAutoGeneratedHashField(fieldName) {
			continue
		}

		// Validate incoming value matches expected type
		if err := t.validateFieldValue(fieldName, field, val); err != nil {
			return "", nil, err
		}

		sets = append(sets, fmt.Sprintf("%s = %s", fieldName, bound.bind(NormalizeFieldValueForDBType(field, dbType, val))))
	}

	return strings.Join(sets, ", "), bound, nil
}

func (t *ModelDBTable) placeholder(dbType base.DXDatabaseType, index int) string {
	switch dbType {
	case base.DXDatabaseTypePostgreSQL:
		return fmt.Sprintf("$%d", index)
	case base.DXDatabaseTypeSQLServer:
		return fmt.Sprintf("@p%d", index)
	case base.DXDatabaseTypeOracle:
		return fmt.Sprintf(":p%d", index)
	default: // base.DXDatabaseTypeMariaDB/MySQL
		return "?"
	}
}

func (t *ModelDBTable) validateFieldValue(fieldName string, field *ModelDBField, val any) error {
	if val == nil {
		return nil
	}

	switch field.Type.GoType {
	case types.GoTypeString, types.GoTypeStringPointer:
		if _, ok := val.(string); !ok {
			if _, ok := val.(*string); !ok {
				return fmt.Errorf("field %s expects string, got %T", fieldName, val)
			}
		}
	case types.GoTypeMoney:
		// Money travels as a JSON string ("1250000.375") to preserve precision; a
		// JSON number would already have lost it, so reject anything but a string
		// or the decimal.Decimal a money request parameter resolves to.
		switch val.(type) {
		case string, decimal.Decimal:
		default:
			return fmt.Errorf("field %s (money) expects a decimal string or decimal.Decimal, got %T", fieldName, val)
		}
	case types.GoTypeInt64, types.GoTypeInt64Pointer:
		switch val.(type) {
		case int, int32, int64, float64:
			// OK - JSON numbers come as float64
		default:
			return fmt.Errorf("field %s expects int64, got %T", fieldName, val)
		}
	case types.GoTypeFloat32:
		switch val.(type) {
		case float32, float64:
			// OK
		default:
			return fmt.Errorf("field %s expects float32, got %T", fieldName, val)
		}
	case types.GoTypeFloat64:
		if _, ok := val.(float64); !ok {
			return fmt.Errorf("field %s expects float64, got %T", fieldName, val)
		}
	case types.GoTypeBool:
		if _, ok := val.(bool); !ok {
			return fmt.Errorf("field %s expects bool, got %T", fieldName, val)
		}
	default:
	}
	return nil
}

func (t *ModelDBTable) scanRow(row *sql.Row) (utils.JSON, error) {
	result := make(utils.JSON)
	orderedFields := t.getOrderedFields()
	scanDest := make([]any, len(orderedFields))
	scanPtrs := make([]any, len(orderedFields))

	for i := range scanDest {
		scanPtrs[i] = &scanDest[i]
	}

	if err := row.Scan(scanPtrs...); err != nil {
		return nil, err
	}

	for i, fieldName := range orderedFields {
		result[fieldName] = scanDest[i]
	}
	return result, nil
}

func (t *ModelDBTable) scanRows(rows *sql.Rows) (utils.JSON, error) {
	result := make(utils.JSON)
	orderedFields := t.getOrderedFields()
	scanDest := make([]any, len(orderedFields))
	scanPtrs := make([]any, len(orderedFields))

	for i := range scanDest {
		scanPtrs[i] = &scanDest[i]
	}

	if err := rows.Scan(scanPtrs...); err != nil {
		return nil, err
	}

	for i, fieldName := range orderedFields {
		result[fieldName] = scanDest[i]
	}
	return result, nil
}
