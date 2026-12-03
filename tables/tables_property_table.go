package tables

import (
	"bytes"
	"context"
	"encoding/json"
	"math"

	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
)

// DXPropertyTable - Property Table for key-value storage with typed values

// DXPropertyTable is a table specialized for storing typed property values
type DXPropertyTable struct {
	DXTable
}

// NewDXPropertyTableSimple creates a DXPropertyTable with direct table name
func NewDXPropertyTableSimple(databaseNameId, tableName, resultObjectName, listViewNameId, fieldNameForRowId, fieldNameForRowUid, fieldNameForRowNameId, responseEnvelopeObjectName string, encryptionKeyDefs []*databases.EncryptionKeyDef, validationUniqueFieldNameGroups [][]string, searchTextFieldNames []string, orderByFieldNames []string, filterableFields []string) *DXPropertyTable {
	return &DXPropertyTable{
		DXTable: DXTable{
			DXRawTable: DXRawTable{
				DatabaseNameId:                  databaseNameId,
				TableNameDirect:                 tableName,
				ResultObjectName:                resultObjectName,
				ListViewNameId:                  listViewNameId,
				FieldNameForRowId:               fieldNameForRowId,
				FieldNameForRowUid:              fieldNameForRowUid,
				FieldNameForRowNameId:           fieldNameForRowNameId,
				ResponseEnvelopeObjectName:      responseEnvelopeObjectName,
				EncryptionKeyDefs:               encryptionKeyDefs,
				ValidationUniqueFieldNameGroups: validationUniqueFieldNameGroups,
				SearchTextFieldNames:            searchTextFieldNames,
				OrderByFieldNames:               orderByFieldNames,
				FilterableFieldNames:            filterableFields,
			},
		},
	}
}

// propertyGetAs is a helper to extract typed values from property rows
func propertyGetAs[T any](l *log.DXLog, expectedType string, property map[string]any) (T, error) {
	var zero T

	actualType, ok := property["type"].(string)
	if !ok {
		return zero, l.ErrorAndCreateErrorf("INVALID_TYPE_FIELD_FORMAT: %T", property["type"])
	}
	if actualType != expectedType {
		return zero, l.ErrorAndCreateErrorf("TYPE_MISMATCH_ERROR: EXPECTED_%s_GOT_%s", expectedType, actualType)
	}

	rawValue, err := utils.GetJSONFromKV(property, "value")
	if err != nil {
		return zero, l.ErrorAndCreateErrorf("MISSING_VALUE_FIELD: %v", err)
	}

	value, ok := rawValue["value"].(T)
	if !ok {
		return zero, l.ErrorAndCreateErrorf("PropertyGetAs:CAN_NOT_GET_VALUE: EXPECTED_%T_GOT_%T", zero, rawValue["value"])
	}

	return value, nil
}

// propertyGetInt64 reads an INT or INT64 property without going through
// float64, which holds integers exactly only up to 2^53: a stored
// 9007199254740993 came back as 9007199254740992. The stored JSON is decoded
// with UseNumber, and a value with a fraction or out of int64 range is refused
// instead of being truncated.
func propertyGetInt64(l *log.DXLog, expectedType string, property map[string]any) (int64, error) {
	actualType, ok := property["type"].(string)
	if !ok {
		return 0, l.ErrorAndCreateErrorf("INVALID_TYPE_FIELD_FORMAT: %T", property["type"])
	}
	if actualType != expectedType {
		return 0, l.ErrorAndCreateErrorf("TYPE_MISMATCH_ERROR: EXPECTED_%s_GOT_%s", expectedType, actualType)
	}

	var stored map[string]any
	switch raw := property["value"].(type) {
	case map[string]any: // utils.JSON is an alias of it
		stored = raw
	case string, []byte:
		var b []byte
		if s, isString := raw.(string); isString {
			b = []byte(s)
		} else {
			b = raw.([]byte)
		}
		d := json.NewDecoder(bytes.NewReader(b))
		d.UseNumber()
		if err := d.Decode(&stored); err != nil {
			return 0, l.ErrorAndCreateErrorf("MISSING_VALUE_FIELD: %v", err)
		}
	default:
		return 0, l.ErrorAndCreateErrorf("MISSING_VALUE_FIELD: KEY_value_IS_NOT_JSON: %T", raw)
	}

	switch v := stored["value"].(type) {
	case json.Number:
		n, err := v.Int64()
		if err != nil {
			return 0, l.ErrorAndCreateErrorf("PropertyGetAs:CAN_NOT_GET_VALUE: %s_IS_NOT_AN_INT64: %v", expectedType, err)
		}
		return n, nil
	case float64:
		// A value decoded elsewhere (a driver handing back a JSON column already
		// decoded): exact only within +-2^53.
		if v != math.Trunc(v) || v > 1<<53 || v < -(1<<53) {
			return 0, l.ErrorAndCreateErrorf("PropertyGetAs:CAN_NOT_GET_VALUE: %s_IS_NOT_AN_EXACT_INT64: %v", expectedType, v)
		}
		return int64(v), nil
	case int64:
		return v, nil
	case int:
		return int64(v), nil
	default:
		return 0, l.ErrorAndCreateErrorf("PropertyGetAs:CAN_NOT_GET_VALUE: EXPECTED_NUMBER_GOT_%T", stored["value"])
	}
}

// propertyGetInt is propertyGetInt64 for an int, refusing a value an int
// cannot hold.
func propertyGetInt(l *log.DXLog, property map[string]any) (int, error) {
	n, err := propertyGetInt64(l, "INT", property)
	if err != nil {
		return 0, err
	}
	if int64(int(n)) != n {
		return 0, l.ErrorAndCreateErrorf("PropertyGetAs:CAN_NOT_GET_VALUE: INT_OUT_OF_RANGE: %d", n)
	}
	return int(n), nil
}

// GetAsString gets a string property value
func (pt *DXPropertyTable) GetAsString(ctx context.Context, l *log.DXLog, propertyId string) (string, error) {
	_, v, err := pt.ShouldSelectOne(ctx, l, nil, utils.JSON{"nameid": propertyId}, nil, nil)
	if err != nil {
		return "", err
	}
	return propertyGetAs[string](l, "STRING", v)
}

// SetAsString sets a string property value
func (pt *DXPropertyTable) SetAsString(ctx context.Context, l *log.DXLog, propertyId string, value string) error {
	v, err := json.Marshal(utils.JSON{"value": value})
	if err != nil {
		return err
	}
	_, _, _, err = pt.Upsert(ctx, l, utils.JSON{
		"type":  "STRING",
		"value": string(v),
	}, utils.JSON{
		"nameid": propertyId,
	})
	return err
}

// GetAsInt gets an int property value
func (pt *DXPropertyTable) GetAsInt(ctx context.Context, l *log.DXLog, propertyId string) (int, error) {
	_, v, err := pt.ShouldSelectOne(ctx, l, nil, utils.JSON{"nameid": propertyId}, nil, nil)
	if err != nil {
		return 0, err
	}
	return propertyGetInt(l, v)
}

// GetAsIntOrDefault gets an int property value, returns default if not found
func (pt *DXPropertyTable) GetAsIntOrDefault(ctx context.Context, l *log.DXLog, propertyId string, defaultValue int) (int, error) {
	_, v, err := pt.SelectOne(ctx, l, nil, utils.JSON{"nameid": propertyId}, nil, nil)
	if err != nil {
		return 0, err
	}
	if v == nil {
		// Return the default without writing it. A getter must not mutate the
		// database: it forced write permission on a read, raced two concurrent
		// first-reads against each other, and -- worst -- masked a decode failure,
		// because seeding the row let the writing process start up cleanly while a
		// later reader failed on the same value. Callers that want the row seeded
		// call SetAsInt explicitly.
		return defaultValue, nil
	}
	return propertyGetInt(l, v)
}

// SetAsInt sets an int property value
func (pt *DXPropertyTable) SetAsInt(ctx context.Context, l *log.DXLog, propertyId string, value int) error {
	v, err := json.Marshal(utils.JSON{"value": value})
	if err != nil {
		return err
	}
	_, _, _, err = pt.Upsert(ctx, l, utils.JSON{
		"type":  "INT",
		"value": string(v),
	}, utils.JSON{
		"nameid": propertyId,
	})
	return err
}

// TxSetAsInt sets an int property value within a transaction
func (pt *DXPropertyTable) TxSetAsInt(dtx *databases.DXDatabaseTx, propertyId string, value int) error {
	v, err := json.Marshal(utils.JSON{"value": value})
	if err != nil {
		return err
	}
	_, _, _, err = pt.TxUpsert(dtx, utils.JSON{
		"type":  "INT",
		"value": string(v),
	}, utils.JSON{
		"nameid": propertyId,
	})
	return err
}

// GetAsInt64 gets an int64 property value
func (pt *DXPropertyTable) GetAsInt64(ctx context.Context, l *log.DXLog, propertyId string) (int64, error) {
	_, v, err := pt.ShouldSelectOne(ctx, l, nil, utils.JSON{"nameid": propertyId}, nil, nil)
	if err != nil {
		return 0, err
	}
	return propertyGetInt64(l, "INT64", v)
}

// SetAsInt64 sets an int64 property value
func (pt *DXPropertyTable) SetAsInt64(ctx context.Context, l *log.DXLog, propertyId string, value int64) error {
	v, err := json.Marshal(utils.JSON{"value": value})
	if err != nil {
		return err
	}
	_, _, _, err = pt.Upsert(ctx, l, utils.JSON{
		"type":  "INT64",
		"value": string(v),
	}, utils.JSON{
		"nameid": propertyId,
	})
	return err
}

// GetAsJSON gets a JSON property value
func (pt *DXPropertyTable) GetAsJSON(ctx context.Context, l *log.DXLog, propertyId string) (map[string]any, error) {
	_, v, err := pt.ShouldSelectOne(ctx, l, nil, utils.JSON{"nameid": propertyId}, nil, nil)
	if err != nil {
		return nil, err
	}
	return propertyGetAs[map[string]any](l, "JSON", v)
}

// SetAsJSON sets a JSON property value
func (pt *DXPropertyTable) SetAsJSON(ctx context.Context, l *log.DXLog, propertyId string, value map[string]any) error {
	v, err := json.Marshal(utils.JSON{"value": value})
	if err != nil {
		return errors.Wrap(err, "SetAsJSON.Marshal")
	}
	_, _, _, err = pt.Upsert(ctx, l, utils.JSON{
		"type":  "JSON",
		"value": string(v),
	}, utils.JSON{
		"nameid": propertyId,
	})
	return err
}

// TxSetAsJSON sets a JSON property value within a transaction
func (pt *DXPropertyTable) TxSetAsJSON(dtx *databases.DXDatabaseTx, propertyId string, value map[string]any) error {
	v, err := json.Marshal(utils.JSON{"value": value})
	if err != nil {
		return errors.Wrap(err, "TxSetAsJSON.Marshal")
	}
	_, _, _, err = pt.TxUpsert(dtx, utils.JSON{
		"type":  "JSON",
		"value": string(v),
	}, utils.JSON{
		"nameid": propertyId,
	})
	return err
}
