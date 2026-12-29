package tables

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/databases/db/query"
	queryUtils "github.com/donnyhardyanto/dxlib/databases/db/query/utils"
	"github.com/donnyhardyanto/dxlib/databases/export"
	"github.com/donnyhardyanto/dxlib/databases/models"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/internal/jsonnumber"
	"github.com/donnyhardyanto/dxlib/language"
	"github.com/donnyhardyanto/dxlib/log"
	tableQueryBuilder "github.com/donnyhardyanto/dxlib/tables/query_builder"
	"github.com/donnyhardyanto/dxlib/types"
	"github.com/donnyhardyanto/dxlib/utils"
	utilsJson "github.com/donnyhardyanto/dxlib/utils/json"
)

// DXRawTable - Basic table wrapper without soft-delete

/*type DXRawTableInterface interface {
	GetSearchTextFieldNames() []string
	GetOrderByFieldNames() []string
	GetFullTableName() string
	GetFilterableFieldNames() []string
}*/

// DXRawTable wraps database3 with connection management and basic CRUD
type DXRawTable struct {
	DatabaseNameId             string
	Database                   *databases.DXDatabase
	DBTable                    *models.ModelDBTable
	TableNameDirect            string // Used when DBTable is nil
	FieldNameForRowId          string
	FieldNameForRowUid         string
	FieldNameForRowUtag        string
	FieldNameForRowNameId      string
	ResultObjectName           string
	ListViewNameId             string // View name for list/search queries
	ResponseEnvelopeObjectName string
	FieldTypeMapping           db.DXDatabaseTableFieldTypeMapping
	FieldMaxLengths            map[string]int // Maximum lengths for fields (for truncation)

	// Encryption definitions for automatic encryption/decryption
	EncryptionKeyDefs    []*databases.EncryptionKeyDef   // session keys only (for views that already handle decryption)
	EncryptionColumnDefs []databases.EncryptionColumnDef // for INSERT/UPDATE/SELECT encryption/decryption

	ValidationUniqueFieldNameGroups [][]string
	SearchTextFieldNames            []string
	OrderByFieldNames               []string
	FilterableFieldNames            []string // Whitelist of fields that can be filtered via filter_key_values
	DownloadableOrderByFieldNames   []string // If set, used for SELECT in download. Falls back to OrderByFieldNames if nil.

	// AnswerDeclaredListColumns makes DoRequestSearchPagingList answer the
	// columns the operation declares for its rows (api
	// DXAPIEndPoint.DeclaredListColumns) instead of OrderByFieldNames. An
	// operation that declares none still answers OrderByFieldNames.
	AnswerDeclaredListColumns bool
}

// EnsureDatabase ensures databases connection is initialized
func (t *DXRawTable) EnsureDatabase() error {
	if t.Database == nil {
		t.Database = databases.Manager.GetOrCreate(t.DatabaseNameId)
		if t.Database == nil {
			return errors.Errorf("databases not found: %s", t.DatabaseNameId)
		}
	}
	return t.Database.EnsureConnection()
}

// GetDbType returns the databases type. Resolves the ALREADY-REGISTERED
// database by nameid first (lookup only — GetOrCreate would register an
// unconfigured stub): callers build query builders BEFORE the first
// Select/EnsureDatabase touches this handle, and defaulting to PostgreSQL then
// mis-quotes identifiers on other engines (e.g. Oracle ORDER BY "created_at").
// PostgreSQL stays the fallback for a nameid that is not registered (yet).
func (t *DXRawTable) GetDbType() base.DXDatabaseType {
	if t.Database == nil {
		if d := databases.Manager.Get(t.DatabaseNameId); d != nil {
			t.Database = d
		}
	}
	if t.Database == nil {
		return base.DXDatabaseTypePostgreSQL
	}
	return t.Database.DatabaseType
}

// GetFullTableName returns the full table name from DBTable or TableNameDirect
func (t *DXRawTable) GetFullTableName() string {
	if t.DBTable != nil {
		return t.DBTable.FullTableName()
	}
	return t.TableNameDirect
}

func (t *DXRawTable) GetSearchTextFieldNames() []string {
	return t.SearchTextFieldNames
}

func (t *DXRawTable) GetOrderByFieldNames() []string {
	return t.OrderByFieldNames
}

func (t *DXRawTable) GetFilterableFieldNames() []string {
	return t.FilterableFieldNames
}

func (t *DXRawTable) GetEncryptedFieldAliasNames() []string {
	if len(t.EncryptionColumnDefs) == 0 {
		return nil
	}
	aliases := make([]string, 0, len(t.EncryptionColumnDefs))
	for _, colDef := range t.EncryptionColumnDefs {
		if colDef.AliasName != "" {
			aliases = append(aliases, colDef.AliasName)
		}
	}
	return aliases
}

// Delete Operations (Hard Delete)

// Delete performs hard delete of rows matching where condition
func (t *DXRawTable) Delete(ctx context.Context, l *log.DXLog, where utils.JSON, returningFieldNames []string) (sql.Result, []utils.JSON, error) {
	if err := t.EnsureDatabase(); err != nil {
		return nil, nil, err
	}
	return t.Database.Delete(ctx, t.GetFullTableName(), where, returningFieldNames)
}

// TxDelete deletes within a transaction
func (t *DXRawTable) TxDelete(dtx *databases.DXDatabaseTx, where utils.JSON, returningFieldNames []string) (sql.Result, []utils.JSON, error) {
	return dtx.TxDelete(dtx.Ctx, t.GetFullTableName(), where, returningFieldNames)
}

// DeleteById deletes a single row by ID
func (t *DXRawTable) DeleteById(ctx context.Context, l *log.DXLog, id int64) (sql.Result, error) {
	result, _, err := t.Delete(ctx, l, utils.JSON{t.FieldNameForRowId: id}, nil)
	return result, err
}

// TxDeleteById deletes a single row by ID within a transaction
func (t *DXRawTable) TxDeleteById(dtx *databases.DXDatabaseTx, id int64) (sql.Result, error) {
	result, _, err := t.TxDelete(dtx, utils.JSON{t.FieldNameForRowId: id}, nil)
	return result, err
}

// DoDelete is an API helper that deletes and writes response
func (t *DXRawTable) DoDelete(aepr *api.DXAPIEndPointRequest, id int64) error {
	_, row, err := t.GetById(aepr.Context, &aepr.Log, id)
	if err != nil {
		return err
	}
	if row == nil {
		return aepr.WriteResponseAndNewErrorf(http.StatusNotFound, "", "RECORD_NOT_FOUND:%d", id)
	}

	_, err = t.DeleteById(aepr.Context, &aepr.Log, id)
	if err != nil {
		return insertError(t.GetFullTableName(), err)
	}

	aepr.WriteResponseAsJSON(http.StatusOK, nil, nil)
	return nil
}

// TxHardDelete deletes rows within a transaction (hard delete)
func (t *DXRawTable) TxHardDelete(dtx *databases.DXDatabaseTx, where utils.JSON) (sql.Result, error) {
	result, _, err := t.TxDelete(dtx, where, nil)
	return result, err
}

// RequestHardDelete handles hard delete by ID API requests
func (t *DXRawTable) RequestHardDelete(aepr *api.DXAPIEndPointRequest) error {
	_, id, err := aepr.GetParameterValueAsInt64(t.FieldNameForRowId)
	if err != nil {
		return err
	}

	return t.DoDelete(aepr, id)
}

func (t *DXRawTable) RequestHardDeleteByUid(aepr *api.DXAPIEndPointRequest) error {
	_, uid, err := aepr.GetParameterValueAsString(t.FieldNameForRowUid)
	if err != nil {
		return err
	}

	_, row, err := t.GetByUidAuto(aepr.Context, &aepr.Log, uid)
	if err != nil {
		return err
	}
	if row == nil {
		return aepr.WriteResponseAndNewErrorf(http.StatusNotFound, "", "RECORD_NOT_FOUND:%s", uid)
	}

	id, ok := row[t.FieldNameForRowId].(int64)
	if !ok {
		return aepr.WriteResponseAndNewErrorf(http.StatusInternalServerError, "", "CANNOT_GET_ID_FROM_ROW")
	}

	_, err = t.DeleteById(aepr.Context, &aepr.Log, id)
	if err != nil {
		return insertError(t.GetFullTableName(), err)
	}

	aepr.WriteResponseAsJSON(http.StatusOK, nil, nil)
	return nil
}

// Upsert Operations

// Upsert atomically inserts or updates a row identified by where.
// whereKeys columns MUST have a UNIQUE/PK constraint; see db.Upsert godoc for full contract.
// Returns: (result, id, isInsert, error) — id is the new row id on insert or existing row id on update.
func (t *DXRawTable) Upsert(ctx context.Context, l *log.DXLog, data utils.JSON, where utils.JSON) (sql.Result, int64, bool, error) {
	if err := t.EnsureDatabase(); err != nil {
		return nil, 0, false, err
	}
	insertData := utilsJson.DeepMerge2(data, where)
	return db.Upsert(ctx, t.Database.Connection, t.GetFullTableName(), insertData, data, where, t.FieldNameForRowId)
}

// TxUpsert is the transactional variant of Upsert. Same contract.
func (t *DXRawTable) TxUpsert(dtx *databases.DXDatabaseTx, data utils.JSON, where utils.JSON) (sql.Result, int64, bool, error) {
	insertData := utilsJson.DeepMerge2(data, where)
	return db.TxUpsert(dtx.Ctx, dtx.Tx, t.GetFullTableName(), insertData, data, where, t.FieldNameForRowId)
}

// Paging Operations

// GetListViewName returns the view name for list queries (falls back to table name)
func (t *DXRawTable) GetListViewName() string {
	if t.ListViewNameId != "" {
		return t.ListViewNameId
	}
	return t.GetFullTableName()
}

// NewTableSelectQueryBuilder creates a TableSelectQueryBuilder with the table's database type
func (t *DXRawTable) NewTableSelectQueryBuilder() *tableQueryBuilder.TableSelectQueryBuilder {
	return tableQueryBuilder.NewTableSelectQueryBuilder(t.GetDbType(), t)
}

// NewTableInsertQueryBuilder creates a TableInsertQueryBuilder with the table's database type
func (t *DXRawTable) NewTableInsertQueryBuilder() *tableQueryBuilder.TableInsertQueryBuilder {
	return tableQueryBuilder.NewTableInsertQueryBuilder(t.GetDbType(), t)
}

// NewTableUpdateQueryBuilder creates a TableUpdateQueryBuilder with the table's database type
func (t *DXRawTable) NewTableUpdateQueryBuilder() *tableQueryBuilder.TableUpdateQueryBuilder {
	return tableQueryBuilder.NewTableUpdateQueryBuilder(t.GetDbType(), t)
}

// NewTableDeleteQueryBuilder creates a TableDeleteQueryBuilder with the table's database type
func (t *DXRawTable) NewTableDeleteQueryBuilder() *tableQueryBuilder.TableDeleteQueryBuilder {
	return tableQueryBuilder.NewTableDeleteQueryBuilder(t.GetDbType(), t)
}

// DoPagingWithSelectQueryBuilder executes a paging query using SelectQueryBuilder (core implementation).
// Supports EncryptionColumnDefs and EncryptionKeyDefs for encrypted tables.
// Uses CountWithSelectQueryBuilder2 for total count and SelectWithSelectQueryBuilder2 for rows.
func (t *DXRawTable) DoPagingWithSelectQueryBuilder(ctx context.Context, l *log.DXLog, qb *tableQueryBuilder.TableSelectQueryBuilder) (pagingResult *PagingResult, err error) {
	if err = t.EnsureDatabase(); err != nil {
		return nil, err
	}
	// Set source to list view name
	qb.SourceName = t.GetListViewName()

	txErr := t.Database.Tx(ctx, l, databases.LevelReadCommitted, func(dtx *databases.DXDatabaseTx) error {
		// Set encryption session keys if needed
		if len(t.EncryptionColumnDefs) > 0 || len(t.EncryptionKeyDefs) > 0 {
			if err := t.TxSetAllEncryptionSessionKeys(dtx); err != nil {
				return err
			}
		}

		// Count
		totalRows, err := query.TxCountWithSelectQueryBuilder2(ctx, dtx, qb.SelectQueryBuilder)
		if err != nil {
			return err
		}

		rowPerPage := qb.LimitValue
		totalPages := int64(0)
		if rowPerPage > 0 {
			totalPages = (totalRows + rowPerPage - 1) / rowPerPage
		}

		// Only set OutFields if not already pre-set by caller (e.g. DoRequestSearchPagingDownload)
		if len(qb.OutFields) == 0 {
			columns := t.OrderByFieldNames
			if len(qb.ListColumns) > 0 {
				columns = qb.ListColumns
			}
			qb.OutFields = t.listOutFields(base.StringToDXDatabaseType(dtx.Tx.DriverName()), columns)
		}

		// Select
		rowsInfo, rows, err := query.TxSelectWithSelectQueryBuilder2(ctx, dtx, qb.SelectQueryBuilder, t.FieldTypeMapping)
		if err != nil {
			return err
		}

		pagingResult = &PagingResult{
			RowsInfo:   rowsInfo,
			Rows:       rows,
			TotalRows:  totalRows,
			TotalPages: totalPages,
		}
		return nil
	})
	if txErr != nil {
		return nil, txErr
	}
	return pagingResult, nil
}

// listOutFields is the SELECT list for the given columns: a column the table
// stores encrypted, and whose view does not decrypt it, becomes its
// decryption expression under its own name; every other column is selected
// as it is.
func (t *DXRawTable) listOutFields(dbType base.DXDatabaseType, columns []string) []string {
	if len(t.EncryptionColumnDefs) == 0 {
		return columns
	}
	encryptionColumns := t.convertEncryptionColumnDefsForSelect()
	outFields := make([]string, 0, len(columns))
	for _, fieldName := range columns {
		added := false
		for _, col := range encryptionColumns {
			if col.AliasName == fieldName && !col.ViewHasDecrypt {
				expr := db.DecryptExpression(dbType, col.FieldName, col.EncryptionKeyDef.SessionKey)
				outFields = append(outFields, fmt.Sprintf("%s AS %s", expr, fieldName))
				added = true
				break
			}
		}
		if !added {
			outFields = append(outFields, fieldName)
		}
	}
	return outFields
}

// declaredListColumns is the column list DoRequestSearchPagingList puts on
// qb: the operation's declared columns when the table answers them and the
// caller set neither OutFields nor ListColumns, else nil. A declared name that
// is not a plain identifier is refused, since it goes into the SELECT list.
func (t *DXRawTable) declaredListColumns(ep *api.DXAPIEndPoint, qb *tableQueryBuilder.TableSelectQueryBuilder) ([]string, error) {
	if !t.AnswerDeclaredListColumns || len(qb.OutFields) > 0 || len(qb.ListColumns) > 0 {
		return nil, nil
	}
	columns, ok, err := ep.DeclaredListColumns()
	if err != nil || !ok {
		return nil, err
	}
	for _, c := range columns {
		if err := validateFieldName(c); err != nil {
			return nil, errors.Wrapf(err, "LIST_COLUMN_DECLARED_BY_%s_%s_IS_NOT_A_COLUMN_NAME", ep.Method, ep.Uri)
		}
	}
	return columns, nil
}

// PagingWithSelectQueryBuilder executes a paging query using TableSelectQueryBuilder.
// Delegates to DoPagingWithSelectQueryBuilder.
func (t *DXRawTable) PagingWithSelectQueryBuilder(ctx context.Context, l *log.DXLog, qb *tableQueryBuilder.TableSelectQueryBuilder) (*PagingResult, error) {
	return t.DoPagingWithSelectQueryBuilder(ctx, l, qb)
}

func (t *DXRawTable) RequestSearchPagingList(aepr *api.DXAPIEndPointRequest) error {

	qb := t.NewTableSelectQueryBuilder()

	return t.DoRequestSearchPagingList(aepr, qb, nil)
}

// DoApplyRequestSearchFilter applies search_text, filter_key_values and the default
// is_deleted filter from the request onto qb. It does NOT apply order_by, limit/offset,
// or execute the query. Shared by DoRequestSearchPagingList and custom two-phase handlers
// (e.g. PERF-F01 token-sort) so the meaning of filters (operators, array-contains, the
// filterable-field whitelist, the default is_deleted=false) has a single source of truth.
func (t *DXRawTable) DoApplyRequestSearchFilter(aepr *api.DXAPIEndPointRequest, qb *tableQueryBuilder.TableSelectQueryBuilder) error {
	_, searchText, err := aepr.GetParameterValueAsString("search_text")
	if err != nil {
		return err
	}

	isFilterKeyValuesExist, filterKeyValues, err := aepr.GetParameterValueAsJSON("filter_key_values")
	if err != nil {
		return err
	}

	isIncludeDeletedExist, isIncludeDeleted, err := aepr.GetParameterValueAsBool("is_include_deleted")
	if err != nil {
		return err
	}

	// Check for optional search_columns parameter to override default SearchTextFieldNames
	isSearchColumnsExist, searchColumns, err := aepr.GetParameterValueAsStrings("search_columns")
	if err != nil {
		return err
	}

	if searchText != "" {
		// If search_columns provided, use those instead of defaults
		if isSearchColumnsExist && len(searchColumns) > 0 {
			err = applyListParameter(qb, "search_columns", func() error {
				qb.SearchLike(searchText, searchColumns...)
				return nil
			})
			if err != nil {
				return err
			}
		} else {
			qb.SearchLike(searchText, t.SearchTextFieldNames...)
		}
	}
	if isFilterKeyValuesExist && filterKeyValues != nil {
		err = applyListParameter(qb, "filter_key_values", func() error {
			return t.processFilterKeyValues(qb, filterKeyValues)
		})
		if err != nil {
			return err
		}
	}

	// Apply "not deleted" filter by default, unless explicitly told to include deleted
	if !isIncludeDeletedExist || !isIncludeDeleted {
		if qb.IsFieldExist("is_deleted") {
			qb.Eq("is_deleted", false)
		}
	}

	return nil
}

// DoRequestSearchPagingList executes paging with a pre-built TableSelectQueryBuilder and writes JSON response.
// Parses row_per_page and page_index from the request. The caller is responsible for building the query builder
// with all WHERE and ORDER BY conditions. Optional onResultList callback allows post-processing of rows.
func (t *DXRawTable) DoRequestSearchPagingList(aepr *api.DXAPIEndPointRequest, qb *tableQueryBuilder.TableSelectQueryBuilder, onResultList OnResultList) error {
	// Apply search_text, filter_key_values and the default is_deleted filter.
	if err := t.DoApplyRequestSearchFilter(aepr, qb); err != nil {
		return err
	}

	_, orderByArray, err := aepr.GetParameterValueAsArrayOfAny("order_by")
	if err != nil {
		return err
	}

	_, rowPerPage, err := aepr.GetParameterValueAsInt64("row_per_page")
	if err != nil {
		return err
	}

	_, pageIndex, err := aepr.GetParameterValueAsInt64("page_index")
	if err != nil {
		return err
	}

	// Parse order_by into OrderBy calls with validation
	err = applyListParameter(qb, "order_by", func() error {
		qb.ParseOrderByFromArray(orderByArray)
		return nil
	})
	if err != nil {
		return err
	}

	qb.Limit(rowPerPage)
	if pageIndex > 0 {
		qb.Offset(pageIndex * rowPerPage)
	}

	declared, err := t.declaredListColumns(aepr.EndPoint, qb)
	if err != nil {
		return aepr.WriteResponseAndNewErrorf(http.StatusInternalServerError, "", "LIST_COLUMNS_OF_THE_OPERATION:%s", err.Error())
	}
	if declared != nil {
		qb.ListColumns = declared
	}

	result, err := t.DoPagingWithSelectQueryBuilder(aepr.Context, &aepr.Log, qb)
	if err != nil {
		return err
	}

	if onResultList != nil {
		result.Rows, err = onResultList(aepr, result.Rows)
		if err != nil {
			return err
		}
	}

	aepr.WriteResponseAsJSON(http.StatusOK, nil, result.ToResponseJSON())
	return nil
}

// RequestSearchPagingDownload builds a query builder and hands it to
// DoRequestSearchPagingDownload, which reads search_text, filter_key_values and
// order_by from the request and applies them.
//
// It used to read and apply all three here as well, and then call a function that
// did the same again on the same builder, so every predicate and every sort key
// landed on the statement twice. The values were identical both times, which is
// why the rows came back correct and it went unnoticed. This mirrors
// RequestSearchPagingList, which has always only built and delegated.
func (t *DXRawTable) RequestSearchPagingDownload(aepr *api.DXAPIEndPointRequest) error {
	return t.DoRequestSearchPagingDownload(aepr, t.NewTableSelectQueryBuilder())
}

// DoRequestSearchPagingDownload executes paging with a pre-built TableSelectQueryBuilder and writes file download response.
// Parses row_per_page, page_index, format, language, header_translate_fallback from the request.
// Also processes search_text, filter_key_values, order_by, and is_include_deleted like DoRequestSearchPagingList.
func (t *DXRawTable) DoRequestSearchPagingDownload(aepr *api.DXAPIEndPointRequest, qb *tableQueryBuilder.TableSelectQueryBuilder) error {
	// Get search_text and apply search filter
	_, searchText, err := aepr.GetParameterValueAsString("search_text")
	if err != nil {
		return err
	}

	// Get filter_key_values and apply filters
	isFilterKeyValuesExist, filterKeyValues, err := aepr.GetParameterValueAsJSON("filter_key_values")
	if err != nil {
		return err
	}

	// Get order_by
	_, orderByArray, err := aepr.GetParameterValueAsArrayOfAny("order_by")
	if err != nil {
		return err
	}

	// Get is_include_deleted
	isIncludeDeletedExist, isIncludeDeleted, err := aepr.GetParameterValueAsBool("is_include_deleted")
	if err != nil {
		return err
	}

	_, rowPerPage, err := aepr.GetParameterValueAsInt64("row_per_page")
	if err != nil {
		return err
	}

	_, pageIndex, err := aepr.GetParameterValueAsInt64("page_index")
	if err != nil {
		return err
	}

	_, format, err := aepr.GetParameterValueAsString("format")
	if err != nil {
		return err
	}

	// Get optional language parameter (default: DXLanguageDefault)
	_, langStr, _ := aepr.GetParameterValueAsString("language")
	lang := language.DXLanguage(langStr)
	if langStr == "" {
		lang = language.DXLanguageDefault
	}

	// Get optional header_fallback parameter (default: "original")
	_, headerTranslateFallbackStr, _ := aepr.GetParameterValueAsString("header_translate_fallback")
	fallback := language.DXTranslateFallbackMode(headerTranslateFallbackStr)
	if headerTranslateFallbackStr == "" {
		fallback = language.DXTranslateFallbackModeOriginal
	}

	// Apply search text filter
	if searchText != "" {
		qb.SearchLike(searchText, t.SearchTextFieldNames...)
	}

	// Apply filter_key_values
	if isFilterKeyValuesExist && filterKeyValues != nil {
		err = applyListParameter(qb, "filter_key_values", func() error {
			return t.processFilterKeyValues(qb, filterKeyValues)
		})
		if err != nil {
			return err
		}
	}

	// Apply "not deleted" filter by default, unless explicitly told to include deleted
	if !isIncludeDeletedExist || !isIncludeDeleted {
		if qb.IsFieldExist("is_deleted") {
			qb.Eq("is_deleted", false)
		}
	}

	// Parse order_by into OrderBy calls with validation
	err = applyListParameter(qb, "order_by", func() error {
		qb.ParseOrderByFromArray(orderByArray)
		return nil
	})
	if err != nil {
		return err
	}

	qb.Limit(rowPerPage)
	if pageIndex > 0 {
		qb.Offset(pageIndex * rowPerPage)
	}

	// Pre-set OutFields to DownloadableOrderByFieldNames so DoPagingWithSelectQueryBuilder will not overwrite it
	if len(t.DownloadableOrderByFieldNames) > 0 {
		qb.OutFields = t.DownloadableOrderByFieldNames
	}

	pagingResult, err := t.DoPagingWithSelectQueryBuilder(aepr.Context, &aepr.Log, qb)
	if err != nil {
		return err
	}

	// Filter out "id" and "uid" fields from pagingResult for download
	excludeFields := map[string]bool{"id": true, "uid": true}

	// Filter RowsInfo.Columns (column metadata)
	if pagingResult.RowsInfo != nil && len(pagingResult.RowsInfo.Columns) > 0 {
		filteredColumns := make([]string, 0, len(pagingResult.RowsInfo.Columns))
		for _, columnName := range pagingResult.RowsInfo.Columns {
			if !excludeFields[columnName] {
				filteredColumns = append(filteredColumns, columnName)
			}
		}
		pagingResult.RowsInfo.Columns = filteredColumns

		// Filter each row to remove excluded fields
		for i := range pagingResult.Rows {
			for fieldName := range excludeFields {
				delete(pagingResult.Rows[i], fieldName)
			}
		}
	}

	// Resolve timezone from request, default to Asia/Jakarta (WIB)
	_, timezone, _ := aepr.GetParameterValueAsString("timezone")
	if timezone == "" {
		timezone = "Asia/Jakarta"
	}

	// Set export options with language and timezone
	opts := export.ExportOptions{
		Format:            export.ExportFormat(format),
		SheetName:         "Sheet1",
		DateFormat:        "2006-01-02 15:04:05",
		Timezone:          timezone,
		Language:          lang,
		TranslateFallback: fallback,
	}

	// Get file as stream
	data, contentType, err := export.ExportToStream(pagingResult.RowsInfo, pagingResult.Rows, opts)
	if err != nil {
		return err
	}

	// Override contentType based on format
	switch format {
	case DXTableExportFormatXLS:
		contentType = "application/vnd.ms-excel"
	case DXTableExportFormatXLSX:
		contentType = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
	case DXTableExportFormatCSV:
		contentType = "application/octet-stream"
	default:
	}

	// Set response headers
	filename := fmt.Sprintf("export_%s_%s.%s", t.GetFullTableName(), time.Now().Format("20060102_150405"), format)

	rw := *aepr.GetResponseWriter()
	rw.Header().Set("Content-Type", contentType)
	rw.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
	rw.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, filename))
	rw.Header().Set("X-Content-Type-Options", "nosniff")

	// The status and headers are on the wire from here, so the request is
	// committed: nothing can turn it into an error response any more. The flag has
	// to say so now rather than after the write below, because the write is the
	// thing that can fail -- and every error path from here checks this flag to
	// decide whether it may still send JSON. Marked late, a failed write left it
	// false and the framework appended an error object to the tail of a
	// half-written spreadsheet, under a 200.
	aepr.ResponseHeaderSent = true
	rw.WriteHeader(http.StatusOK)
	aepr.ResponseStatusCode = http.StatusOK

	if _, err = rw.Write(data); err != nil {
		return err
	}

	aepr.ResponseBodySent = true

	return nil
}

// OnResultList is a callback type for paging result processing
type OnResultList func(aepr *api.DXAPIEndPointRequest, list []utils.JSON) ([]utils.JSON, error)

// === Filter Operator Support (SQL-injection-proof filtering) ===

// isFieldFilterable checks if a field is in the filterable fields whitelist. With
// no whitelist it lets every field through, and CheckFieldExist of the query
// builder decides: the search, sort or filter list must name the field, or it
// is the name of an encrypted column.
func (t *DXRawTable) isFieldFilterable(fieldName string) bool {
	if len(t.FilterableFieldNames) == 0 {
		return true
	}
	for _, allowed := range t.FilterableFieldNames {
		if allowed == fieldName {
			return true
		}
	}
	return false
}

func (t *DXRawTable) isArrayInt64Field(fieldName string) bool {
	if t.FieldTypeMapping == nil {
		return false
	}
	return t.FieldTypeMapping[fieldName] == types.APIParameterTypeArrayInt64
}

// applyArrayContainsFilter adds a membership filter on an array-of-int64
// column. A value or list item of a type it cannot read as int64 is refused:
// dropping it would drop the filter and widen the result.
func (t *DXRawTable) applyArrayContainsFilter(qb *tableQueryBuilder.TableSelectQueryBuilder, fieldName string, filterValue any) error {
	const allowed = "allowed: a number or a list of numbers (float64, int64 or int)"
	var int64Vals []int64
	addNumber := func(f float64) error {
		n, ok := jsonnumber.Whole(f)
		if !ok {
			return errors.Errorf("ARRAY_FILTER_VALUE_NOT_WHOLE:applyArrayContainsFilter: field %s, value %d is not whole, or is past 2^53-1", fieldName, len(int64Vals))
		}
		int64Vals = append(int64Vals, n)
		return nil
	}
	switch v := filterValue.(type) {
	case []any:
		for i, item := range v {
			switch iv := item.(type) {
			case float64:
				if err := addNumber(iv); err != nil {
					return err
				}
			case int64:
				int64Vals = append(int64Vals, iv)
			case int:
				int64Vals = append(int64Vals, int64(iv))
			default:
				return errors.Errorf("ARRAY_FILTER_VALUE_TYPE_NOT_SUPPORTED:applyArrayContainsFilter: field %s, list item %d has type %T; %s", fieldName, i, item, allowed)
			}
		}
	case []int64:
		int64Vals = v
	case []float64:
		for _, f := range v {
			if err := addNumber(f); err != nil {
				return err
			}
		}
	case float64:
		if err := addNumber(v); err != nil {
			return err
		}
	case int64:
		int64Vals = []int64{v}
	case int:
		int64Vals = []int64{int64(v)}
	default:
		return errors.Errorf("ARRAY_FILTER_VALUE_TYPE_NOT_SUPPORTED:applyArrayContainsFilter: field %s has a value of type %T; %s", fieldName, filterValue, allowed)
	}
	if len(int64Vals) > 0 {
		qb.ArrayContainsAnyInt64(fieldName, int64Vals)
	}
	return nil
}

// isOperatorFormat checks if a value is in operator format {"op": "...", "value": ...}
func isOperatorFormat(value any) bool {
	if valueMap, ok := value.(map[string]any); ok {
		_, hasOp := valueMap["op"]
		return hasOp
	}
	return false
}

// applyOperatorFilter applies operator-based filtering (SQL injection proof)
func (t *DXRawTable) applyOperatorFilter(
	qb *tableQueryBuilder.TableSelectQueryBuilder,
	fieldName string,
	operatorObj map[string]any,
) error {
	// SECURITY: one check for every operator; the ones that write their own
	// condition below do not pass through a builder method that has it.
	qb.CheckFieldExist(fieldName)
	if qb.Error != nil {
		return qb.Error
	}

	op, ok := operatorObj["op"].(string)
	if !ok {
		return errors.New("OPERATOR_MUST_BE_STRING")
	}

	value := operatorObj["value"]
	paramName := qb.GenerateParamName(fieldName)
	quotedField := qb.QuoteIdentifier(fieldName)

	switch op {
	case "not_null_and_not_empty", "not_empty":
		// No parameters needed
		qb.And(fmt.Sprintf("(%s IS NOT NULL AND %s <> '')", quotedField, quotedField))

	case "not_null":
		qb.And(fmt.Sprintf("%s IS NOT NULL", quotedField))

	case "is_null":
		qb.And(fmt.Sprintf("%s IS NULL", quotedField))

	case "gt":
		qb.AndWithParam(
			fmt.Sprintf("%s > :%s", quotedField, paramName),
			paramName, value)

	case "gte":
		qb.AndWithParam(
			fmt.Sprintf("%s >= :%s", quotedField, paramName),
			paramName, value)

	case "lt":
		qb.AndWithParam(
			fmt.Sprintf("%s < :%s", quotedField, paramName),
			paramName, value)

	case "lte":
		qb.AndWithParam(
			fmt.Sprintf("%s <= :%s", quotedField, paramName),
			paramName, value)

	case "eq":
		qb.Eq(fieldName, value)

	case "ne":
		qb.Ne(fieldName, value)

	case "in":
		before := len(qb.Conditions)
		qb.EqOrIn(fieldName, value) // Already handles IN with params
		// EqOrIn adds no condition for an empty list, of whatever type: here no
		// value is allowed, so no row fits.
		if qb.Error == nil && len(qb.Conditions) == before {
			qb.And("1=0")
		}

	case "not_in":
		qb.NotIn(fieldName, value)

	case "like":
		valueStr, ok := value.(string)
		if !ok {
			return errors.New("LIKE_VALUE_MUST_BE_STRING")
		}
		qb.Like(fieldName, valueStr)

	case "ilike":
		valueStr, ok := value.(string)
		if !ok {
			return errors.New("ILIKE_VALUE_MUST_BE_STRING")
		}
		qb.ILike(fieldName, valueStr)

	case "like_any":
		values, ok := value.([]any)
		if !ok || len(values) == 0 {
			return errors.New("LIKE_ANY_REQUIRES_ARRAY_OF_STRINGS")
		}
		var conditions []string
		params := map[string]any{}
		for i, v := range values {
			valueStr, ok := v.(string)
			if !ok {
				return errors.New("LIKE_ANY_VALUES_MUST_BE_STRINGS")
			}
			p := qb.GenerateParamName(fmt.Sprintf("%s_any%d", fieldName, i))
			conditions = append(conditions, tableQueryBuilder.LikeCondition(quotedField, p))
			params[p] = tableQueryBuilder.LikeContainsPattern(valueStr)
		}
		qb.AndWithParams("("+strings.Join(conditions, " OR ")+")", params)

	case "between":
		values, ok := value.([]any)
		if !ok || len(values) != 2 {
			return errors.New("BETWEEN_REQUIRES_ARRAY_OF_2_VALUES")
		}
		param1 := qb.GenerateParamName(fieldName + "_from")
		param2 := qb.GenerateParamName(fieldName + "_to")
		qb.AndWithParams(
			fmt.Sprintf("%s BETWEEN :%s AND :%s", quotedField, param1, param2),
			map[string]any{param1: values[0], param2: values[1]})

	default:
		return errors.Errorf("UNSUPPORTED_OPERATOR:%s", op)
	}

	return nil
}

// ProcessFilterKeyValues validates field names and applies filter conditions to the query builder.
// Exported wrapper for processFilterKeyValues.
func (t *DXRawTable) ProcessFilterKeyValues(qb *tableQueryBuilder.TableSelectQueryBuilder, filterKeyValues map[string]any) error {
	return t.processFilterKeyValues(qb, filterKeyValues)
}

// processFilterKeyValues processes filter_key_values with operator support
func (t *DXRawTable) processFilterKeyValues(
	qb *tableQueryBuilder.TableSelectQueryBuilder,
	filterKeyValues map[string]any,
) error {
	for fieldName, filterValue := range filterKeyValues {
		// SECURITY: the key comes from the request and is written into the
		// statement as a column.
		if !queryUtils.IsValidIdentifier(fieldName) {
			return errors.Errorf("INVALID_FILTER_FIELD_NAME:%q", fieldName)
		}
		// SECURITY: Validate field name against whitelist
		if !t.isFieldFilterable(fieldName) {
			return errors.Errorf("FIELD_NOT_FILTERABLE:%s", fieldName)
		}

		// Detect operator format vs simple value
		if operatorMap, ok := filterValue.(map[string]any); ok && isOperatorFormat(filterValue) {
			err := t.applyOperatorFilter(qb, fieldName, operatorMap)
			if err != nil {
				return err
			}
		} else if t.isArrayInt64Field(fieldName) {
			// Array-typed column: use membership operator instead of equality/IN
			if err := t.applyArrayContainsFilter(qb, fieldName, filterValue); err != nil {
				return err
			}
		} else {
			// Backwards compatible: simple equality or IN
			qb.EqOrIn(fieldName, filterValue)
		}
	}
	return nil
}
