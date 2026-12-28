package api

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/donnyhardyanto/dxlib/errors"
	dxlibTypes "github.com/donnyhardyanto/dxlib/types"
	security "github.com/donnyhardyanto/dxlib/utils/security"
	"github.com/shopspring/decimal"

	_ "time/tzdata"

	"github.com/donnyhardyanto/dxlib/utils"
)

const ErrorMessageIncompatibleTypeReceived = "INCOMPATIBLE_TYPE:%s(%v)_BUT_RECEIVED_(%s)=%v"

type DXAPIEndPointRequestParameterValue struct {
	Owner           *DXAPIEndPointRequest
	Parent          *DXAPIEndPointRequestParameterValue
	Value           any
	RawValue        any
	Metadata        DXAPIEndPointParameter
	IsArrayChildren bool
	Children        map[string]*DXAPIEndPointRequestParameterValue
	ArrayChildren   []DXAPIEndPointRequestParameterValue
	//	ErrValidate error

	// isLeftOutOfQuery marks an optional GET or DELETE parameter the query
	// string did not carry; its value is FormValue's "", which no bound is
	// checked on.
	isLeftOutOfQuery bool
}

func (aeprpv *DXAPIEndPointRequestParameterValue) GetNameIdPath() (s string) {
	if aeprpv.Parent == nil {
		return aeprpv.Metadata.NameId
	}
	return aeprpv.Parent.GetNameIdPath() + "." + aeprpv.Metadata.NameId
}

func (aeprpv *DXAPIEndPointRequestParameterValue) NewChild(aepp DXAPIEndPointParameter) *DXAPIEndPointRequestParameterValue {
	child := DXAPIEndPointRequestParameterValue{Owner: aeprpv.Owner, Metadata: aepp}
	child.Parent = aeprpv
	if aeprpv.Children == nil {
		aeprpv.Children = make(map[string]*DXAPIEndPointRequestParameterValue)
	}
	aeprpv.Children[aepp.NameId] = &child
	return &child
}

func (aeprpv *DXAPIEndPointRequestParameterValue) SetRawValue(rv any, variablePath string) (err error) {
	aeprpv.RawValue = rv
	if aeprpv.RawValue == nil {
		return nil
	}
	if aeprpv.Metadata.Type == dxlibTypes.APIParameterTypeJSON {
		jsonValue, ok := rv.(map[string]interface{})
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, variablePath, aeprpv.Metadata.Type, utils.TypeAsString(rv), aeprpv.maskedForMessage(rv))
		}
		for _, v := range aeprpv.Metadata.Children {
			aVariablePath := variablePath + "." + v.NameId
			jv, ok := jsonValue[v.NameId]
			if !ok {
				if v.IsMustExist {
					return aeprpv.Owner.Log.WarnAndCreateErrorf("MISSING_MANDATORY_FIELD:%s", aVariablePath)
				}
				continue
			}
			childValue := aeprpv.NewChild(v)
			err = childValue.SetRawValue(jv, aVariablePath)
			if err != nil {
				return errors.Wrap(err, "error at DXAPIEndPointRequestParameterValue.SetRawValue")
			}
		}
	}
	if aeprpv.Metadata.Type == dxlibTypes.APIParameterTypeArrayJSONTemplate {
		jsonArrayValue, ok := rv.([]any)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, variablePath, aeprpv.Metadata.Type, utils.TypeAsString(rv), aeprpv.maskedForMessage(rv))
		}
		for i, j := range jsonArrayValue {
			aVariablePath := fmt.Sprintf("%s[%d]", variablePath, i)

			jj, ok := j.(map[string]interface{})
			if !ok {
				return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, aVariablePath, aeprpv.Metadata.Type, utils.TypeAsString(j), aeprpv.maskedForMessage(j))
			}

			// Create a new object for each array element that will hold all children
			containerObj := DXAPIEndPointRequestParameterValue{
				Owner:    aeprpv.Owner,
				Parent:   aeprpv,
				Metadata: aeprpv.Metadata,
				RawValue: jj,
			}
			containerObj.Metadata.Type = dxlibTypes.APIParameterTypeJSON
			containerObj.Metadata.NameId = aVariablePath

			for _, v := range containerObj.Metadata.Children {
				aVariablePath := fmt.Sprintf("%s[%d].%s", variablePath, i, v.NameId)
				jv, ok := jj[v.NameId]
				if !ok {
					if v.IsMustExist {
						return aeprpv.Owner.Log.WarnAndCreateErrorf("MISSING_MANDATORY_FIELD:%s", aVariablePath)
					}
					continue
				}
				childValue := containerObj.NewChild(v)
				err = childValue.SetRawValue(jv, aVariablePath)
				if err != nil {
					return errors.Wrap(err, "error at DXAPIEndPointRequestParameterValue.SetRawValue")
				}
			}

			aeprpv.ArrayChildren = append(aeprpv.ArrayChildren, containerObj)

		}
	}
	return nil
}

func (aeprpv *DXAPIEndPointRequestParameterValue) validateWhenNotSameWithRawValue(rawValueType, nameIdPath string) (err error) {
	switch aeprpv.Metadata.Type {
	case dxlibTypes.APIParameterTypeNullableInt64, dxlibTypes.APIParameterTypeNullableInt32:
	case dxlibTypes.APIParameterTypeInt64, dxlibTypes.APIParameterTypeInt64ZP, dxlibTypes.APIParameterTypeInt64P, dxlibTypes.APIParameterTypeID,
		dxlibTypes.APIParameterTypeInt32, dxlibTypes.APIParameterTypeInt32ZP, dxlibTypes.APIParameterTypeInt32P:
		if rawValueType == "float64" {
			if !utils.IfFloatIsInt(aeprpv.RawValue.(float64)) {
				return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, rawValueType, aeprpv.maskedForMessage(aeprpv.RawValue))
			}
		}
	case dxlibTypes.APIParameterTypeFloat32, dxlibTypes.APIParameterTypeFloat32ZP, dxlibTypes.APIParameterTypeFloat32P:
		switch rawValueType {
		case "int64":
		case "int32":
		case "float64":
		case "float32":
		default:
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, rawValueType, aeprpv.maskedForMessage(aeprpv.RawValue))
		}
	case dxlibTypes.APIParameterTypeFloat64, dxlibTypes.APIParameterTypeFloat64ZP, dxlibTypes.APIParameterTypeFloat64P:
		switch rawValueType {
		case "int64":
		case "float64":
		default:
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, rawValueType, aeprpv.maskedForMessage(aeprpv.RawValue))
		}
	case dxlibTypes.APIParameterTypeProtectedString, dxlibTypes.APIParameterTypeProtectedSQLString, dxlibTypes.APIParameterTypeProtectedNonEmptyString, dxlibTypes.APIParameterTypeNullableString, dxlibTypes.APIParameterTypeNonEmptyString, dxlibTypes.APIParameterTypeISO8601, dxlibTypes.APIParameterTypeDate, dxlibTypes.APIParameterTypeTime, dxlibTypes.APIParameterTypeEmail, dxlibTypes.APIParameterTypePhoneNumber, dxlibTypes.APIParameterTypeNPWP,
		dxlibTypes.APIParameterTypeMoney:
		// Money travels as a JSON string; a JSON number has already been through
		// a binary float and may have lost digits, so it is refused here as the
		// data-model layer refuses it (validateFieldValue).
		if rawValueType != "string" {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, rawValueType, aeprpv.maskedForMessage(aeprpv.RawValue))
		}
	case dxlibTypes.APIParameterTypeJSON:
		if rawValueType != "map[string]interface {}" {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, rawValueType, aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		for _, v := range aeprpv.Children {
			err = v.Validate()
			if err != nil {
				return err
			}
		}
	case dxlibTypes.APIParameterTypeJSONPassthrough, dxlibTypes.APIParameterTypeMapStringString:
		if rawValueType != "map[string]interface {}" {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, rawValueType, aeprpv.maskedForMessage(aeprpv.RawValue))
		}
	case dxlibTypes.APIParameterTypeArray, dxlibTypes.APIParameterTypeArrayString, dxlibTypes.APIParameterTypeArrayInt64:
		if rawValueType != "[]interface {}" {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, rawValueType, aeprpv.maskedForMessage(aeprpv.RawValue))
		}
	case dxlibTypes.APIParameterTypeArrayJSONTemplate:
		if rawValueType != "[]interface {}" {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, rawValueType, aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		for _, j := range aeprpv.ArrayChildren {
			err = j.Validate()
			if err != nil {
				return err
			}
		}
	default:
		return aeprpv.Owner.Log.WarnAndCreateErrorf("INVALID_TYPE_MATCHING:SHOULD_[%s].(%v)_BUT_RECEIVE_(%s)=%v", nameIdPath, aeprpv.Metadata.Type, rawValueType, aeprpv.maskedForMessage(aeprpv.RawValue))
	}
	return nil
}

// rawValueToInt64 accepts the shapes an int64 parameter actually arrives in.
// encoding/json hands every number over as a float64, and the GET and DELETE
// branch of PreProcessRequest hands every parameter over as whatever FormValue
// returned, which is always a string -- so a decimal string is a wire form this
// package has to read rather than a concession to one client. Without it an
// int64 parameter could not be declared on a query string at all. The mobile
// clients send the same shape in a JSON body, having carried these ids as
// strings since the split.
//
// Nothing is trimmed and no other notation is taken: a JSON number cannot carry
// surrounding space either, and this should be no more permissive than the
// number path. An empty string is left to fail with the rest. IsMustExist is
// checked against a nil RawValue only, so an empty string that resolved to zero
// would let a mandatory id be satisfied by a value the caller never sent.
//
// A JSON number is refused unless it is a whole number whose magnitude is
// below 2^53, checked on the float before it is converted. encoding/json reads
// every number into a float64, which holds each integer exactly only up to
// 2^53: 9007199254740993 arrives as 9007199254740992, so an id past that point
// would reach the handler as a different id without a word. A client sends
// such a value as a decimal string, which keeps every digit up to the int64
// range. This is the check every int64-family type goes through,
// nullable-int64 included; the type switch in validateWhenNotSameWithRawValue
// only runs for some of them.
func (aeprpv *DXAPIEndPointRequestParameterValue) rawValueToInt64(nameIdPath string) (int64, error) {
	switch val := aeprpv.RawValue.(type) {
	case float64:
		if !utils.IfFloatIsInt(val) {
			return 0, aeprpv.Owner.Log.WarnAndCreateErrorf("INT64_OUT_OF_RANGE:%s=%v", nameIdPath, aeprpv.maskedForMessage(val))
		}
		if !jsonNumberHoldsInt64Exactly(val) {
			return 0, aeprpv.Owner.Log.WarnAndCreateErrorf("INT64_NOT_EXACT_AS_JSON_NUMBER:%s=%v:SEND_IT_AS_A_DECIMAL_STRING", nameIdPath, aeprpv.maskedForMessage(val))
		}
		return int64(val), nil
	case int:
		return int64(val), nil
	case int32:
		return int64(val), nil
	case int64:
		return val, nil
	case string:
		v, err := strconv.ParseInt(val, 10, 64)
		if err != nil {
			return 0, aeprpv.Owner.Log.WarnAndCreateErrorf("INVALID_INT64_FORMAT:%s=%q", nameIdPath, aeprpv.maskedForMessage(val))
		}
		return v, nil
	default:
		return 0, aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
	}
}

func (aeprpv *DXAPIEndPointRequestParameterValue) resolveToInt64XXX(nameIdPath string) (err error) {
	if aeprpv.Metadata.Type == dxlibTypes.APIParameterTypeNullableInt64 && aeprpv.RawValue == nil {
		aeprpv.Value = nil
		return nil
	}
	v, err := aeprpv.rawValueToInt64(nameIdPath)
	if err != nil {
		return err
	}
	switch aeprpv.Metadata.Type {
	case dxlibTypes.APIParameterTypeNullableInt64, dxlibTypes.APIParameterTypeInt64, dxlibTypes.APIParameterTypeID:
		aeprpv.Value = v
		return nil
	case dxlibTypes.APIParameterTypeInt64P:
		if v > 0 {
			aeprpv.Value = v
			return nil
		}
	case dxlibTypes.APIParameterTypeInt64ZP:
		if v >= 0 {
			aeprpv.Value = v
			return nil
		}
	}
	return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
}

// jsonMaxSafeInteger is 2^53 - 1, the largest integer every JSON parser that
// reads numbers as IEEE doubles keeps exactly; 2^53 itself is where
// 9007199254740993 lands too.
const jsonMaxSafeInteger = 1<<53 - 1

// jsonNumberHoldsInt64Exactly says whether a whole float64 read from JSON is
// the integer the sender wrote: its magnitude is at most 2^53 - 1. Past that,
// neighbouring integers read as the same float.
func jsonNumberHoldsInt64Exactly(f float64) bool {
	return f >= -jsonMaxSafeInteger && f <= jsonMaxSafeInteger
}

// rawValueToInt32 takes the same wire shapes as rawValueToInt64 (a JSON number
// arrives as float64, a query-string or X-Var value as a string) and refuses
// anything outside the int32 range. The float is range-checked before it is
// converted: Go leaves an out-of-range float-to-int conversion undefined, so
// the check cannot be done on the converted value.
func (aeprpv *DXAPIEndPointRequestParameterValue) rawValueToInt32(nameIdPath string) (int32, error) {
	var v int64
	switch val := aeprpv.RawValue.(type) {
	case float64:
		if val != math.Trunc(val) || val < math.MinInt32 || val > math.MaxInt32 {
			return 0, aeprpv.Owner.Log.WarnAndCreateErrorf("INT32_OUT_OF_RANGE:%s=%v", nameIdPath, aeprpv.maskedForMessage(val))
		}
		v = int64(val)
	case int:
		v = int64(val)
	case int32:
		return val, nil
	case int64:
		v = val
	case string:
		p, err := strconv.ParseInt(val, 10, 32)
		if err != nil {
			return 0, aeprpv.Owner.Log.WarnAndCreateErrorf("INVALID_INT32_FORMAT:%s=%q", nameIdPath, aeprpv.maskedForMessage(val))
		}
		return int32(p), nil
	default:
		return 0, aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
	}
	if v < math.MinInt32 || v > math.MaxInt32 {
		return 0, aeprpv.Owner.Log.WarnAndCreateErrorf("INT32_OUT_OF_RANGE:%s=%v", nameIdPath, aeprpv.maskedForMessage(v))
	}
	return int32(v), nil
}

// resolveToInt32XXX mirrors resolveToInt64XXX. A nullable-int32 parameter may
// be left out of the request; when it is, the value stays nil and the Go type
// of a present value is still a plain int32.
func (aeprpv *DXAPIEndPointRequestParameterValue) resolveToInt32XXX(nameIdPath string) (err error) {
	if aeprpv.Metadata.Type == dxlibTypes.APIParameterTypeNullableInt32 && aeprpv.RawValue == nil {
		aeprpv.Value = nil
		return nil
	}
	v, err := aeprpv.rawValueToInt32(nameIdPath)
	if err != nil {
		return err
	}
	switch aeprpv.Metadata.Type {
	case dxlibTypes.APIParameterTypeNullableInt32, dxlibTypes.APIParameterTypeInt32:
		aeprpv.Value = v
		return nil
	case dxlibTypes.APIParameterTypeInt32P:
		if v > 0 {
			aeprpv.Value = v
			return nil
		}
	case dxlibTypes.APIParameterTypeInt32ZP:
		if v >= 0 {
			aeprpv.Value = v
			return nil
		}
	}
	return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
}

// resolveToMoney reads a money parameter from its string form into a
// decimal.Decimal. Only a plain decimal string is taken ("1250000.375",
// "-12.5", "7"); exponent notation, spaces, a currency sign or an empty string
// are refused. Precision and scale are left to the NUMERIC(23,4) column.
func (aeprpv *DXAPIEndPointRequestParameterValue) resolveToMoney(nameIdPath string) (err error) {
	s, ok := aeprpv.RawValue.(string)
	if !ok {
		return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
	}
	if !isPlainDecimalString(s) {
		return aeprpv.Owner.Log.WarnAndCreateErrorf("INVALID_MONEY_FORMAT:%s=%q", nameIdPath, aeprpv.maskedForMessage(s))
	}
	d, err := decimal.NewFromString(s)
	if err != nil {
		return aeprpv.Owner.Log.WarnAndCreateErrorf("INVALID_MONEY_FORMAT:%s=%q", nameIdPath, aeprpv.maskedForMessage(s))
	}
	aeprpv.Value = d
	return nil
}

// isPlainDecimalString accepts an optional sign, digits, and at most one dot
// with digits on at least one side of it.
func isPlainDecimalString(s string) bool {
	if s == "" {
		return false
	}
	if s[0] == '-' || s[0] == '+' {
		s = s[1:]
	}
	digits, dots := 0, 0
	for i := 0; i < len(s); i++ {
		switch {
		case s[i] >= '0' && s[i] <= '9':
			digits++
		case s[i] == '.':
			dots++
		default:
			return false
		}
	}
	return digits > 0 && dots <= 1
}

func (aeprpv *DXAPIEndPointRequestParameterValue) rawValueToFloat64(nameIdPath string) (float64, error) {
	switch val := aeprpv.RawValue.(type) {
	case float64:
		return val, nil
	case int:
		return float64(val), nil
	case int32:
		return float64(val), nil
	case int64:
		return float64(val), nil
	default:
		return 0, aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
	}
}

func (aeprpv *DXAPIEndPointRequestParameterValue) rawValueToFloat64WithFloat32(nameIdPath string) (float64, error) {
	switch val := aeprpv.RawValue.(type) {
	case float64:
		return val, nil
	case int:
		return float64(val), nil
	case int32:
		return float64(val), nil
	case int64:
		return float64(val), nil
	case float32:
		return float64(val), nil
	default:
		return 0, aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
	}
}

func (aeprpv *DXAPIEndPointRequestParameterValue) resolveToFloat64XXX(nameIdPath string) (err error) {
	v, err := aeprpv.rawValueToFloat64(nameIdPath)
	if err != nil {
		return err
	}
	switch aeprpv.Metadata.Type {
	case dxlibTypes.APIParameterTypeFloat64:
		aeprpv.Value = v
		return nil
	case dxlibTypes.APIParameterTypeFloat64ZP:
		if v >= 0 {
			aeprpv.Value = v
			return nil
		}
	case dxlibTypes.APIParameterTypeFloat64P:
		if v > 0 {
			aeprpv.Value = v
			return nil
		}
	default:
		return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
	}
	return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
}

func (aeprpv *DXAPIEndPointRequestParameterValue) resolveToFloat32XXX(nameIdPath string) (err error) {
	v, err := aeprpv.rawValueToFloat64WithFloat32(nameIdPath)
	if err != nil {
		return err
	}
	switch aeprpv.Metadata.Type {
	case dxlibTypes.APIParameterTypeFloat32:
		aeprpv.Value = float32(v)
		return nil
	case dxlibTypes.APIParameterTypeFloat32ZP:
		if v >= 0 {
			aeprpv.Value = float32(v)
			return nil
		}
	case dxlibTypes.APIParameterTypeFloat32P:
		if v > 0 {
			aeprpv.Value = float32(v)
			return nil
		}
	default:
		return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
	}
	return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
}

func (aeprpv *DXAPIEndPointRequestParameterValue) resolveToStringXXX(nameIdPath string) (err error) {
	switch aeprpv.Metadata.Type {
	case dxlibTypes.APIParameterTypeProtectedString:
		s, ok := aeprpv.RawValue.(string)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		if security.StringCheckPossibleSQLInjection(s) {
			return aeprpv.Owner.Log.WarnAndCreateErrorf("Possible SQL injection found [%s]", aeprpv.maskedForMessage(s))
		}
		aeprpv.Value = s
		return nil
	case dxlibTypes.APIParameterTypeProtectedNonEmptyString:
		s, ok := aeprpv.RawValue.(string)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		s = strings.Trim(s, " ")
		if len(s) == 0 {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		if security.StringCheckPossibleSQLInjection(s) {
			return aeprpv.Owner.Log.WarnAndCreateErrorf("Possible SQL injection found [%s]", aeprpv.maskedForMessage(s))
		}
		aeprpv.Value = s
		return nil
	case dxlibTypes.APIParameterTypeProtectedSQLString:
		s, ok := aeprpv.RawValue.(string)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		if security.PartSQLStringCheckPossibleSQLInjection(s) {
			return aeprpv.Owner.Log.WarnAndCreateErrorf("Possible SQL injection found [%s]", aeprpv.maskedForMessage(s))
		}
		aeprpv.Value = s
		return nil
	case dxlibTypes.APIParameterTypeNullableString:
		if aeprpv.RawValue == nil {
			aeprpv.Value = nil
			return nil
		}
		s, ok := aeprpv.RawValue.(string)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		aeprpv.Value = s
		return nil
	case dxlibTypes.APIParameterTypeString:
		s, ok := aeprpv.RawValue.(string)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		aeprpv.Value = s
		return nil
	case dxlibTypes.APIParameterTypeNonEmptyString:
		s, ok := aeprpv.RawValue.(string)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		s = strings.Trim(s, " ")
		if len(s) == 0 {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		aeprpv.Value = s
		return nil
	case dxlibTypes.APIParameterTypeEmail:
		s, ok := aeprpv.RawValue.(string)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		if s != "" {
			if !FormatEMailCheckValid(s) {
				return aeprpv.Owner.Log.WarnAndCreateErrorf("INVALID_EMAIL_FORMAT:%s", aeprpv.maskedForMessage(s))
			}
		}
		aeprpv.Value = s
		return nil
	case dxlibTypes.APIParameterTypePhoneNumber:
		s, ok := aeprpv.RawValue.(string)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		if s != "" {
			if !FormatPhoneNumberCheckValid(s) {
				return aeprpv.Owner.Log.WarnAndCreateErrorf("INVALID_PHONENUMBER_FORMAT:%s", aeprpv.maskedForMessage(s))
			}
		}
		aeprpv.Value = s
		return nil
	case dxlibTypes.APIParameterTypeNPWP:
		s, ok := aeprpv.RawValue.(string)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		if s != "" {
			if !FormatNPWPorNIKCheckValid(s) {
				return aeprpv.Owner.Log.WarnAndCreateErrorf("INVALID_NPWP_FORMAT:%s", aeprpv.maskedForMessage(s))
			}
		}
		aeprpv.Value = s
		return nil
	default:
		return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
	}
}

func (aeprpv *DXAPIEndPointRequestParameterValue) resolveValue(nameIdPath string) (err error) {
	switch aeprpv.Metadata.Type {
	case
		dxlibTypes.APIParameterTypeNullableInt64,
		dxlibTypes.APIParameterTypeInt64,
		dxlibTypes.APIParameterTypeInt64P,
		dxlibTypes.APIParameterTypeInt64ZP,
		dxlibTypes.APIParameterTypeID:
		return aeprpv.resolveToInt64XXX(nameIdPath)
	case
		dxlibTypes.APIParameterTypeNullableInt32,
		dxlibTypes.APIParameterTypeInt32,
		dxlibTypes.APIParameterTypeInt32P,
		dxlibTypes.APIParameterTypeInt32ZP:
		return aeprpv.resolveToInt32XXX(nameIdPath)
	case dxlibTypes.APIParameterTypeMoney:
		return aeprpv.resolveToMoney(nameIdPath)
	case
		dxlibTypes.APIParameterTypeFloat64,
		dxlibTypes.APIParameterTypeFloat64P,
		dxlibTypes.APIParameterTypeFloat64ZP:
		return aeprpv.resolveToFloat64XXX(nameIdPath)
	case
		dxlibTypes.APIParameterTypeFloat32,
		dxlibTypes.APIParameterTypeFloat32P,
		dxlibTypes.APIParameterTypeFloat32ZP:
		return aeprpv.resolveToFloat32XXX(nameIdPath)
	case
		dxlibTypes.APIParameterTypeProtectedString,
		dxlibTypes.APIParameterTypeProtectedNonEmptyString,
		dxlibTypes.APIParameterTypeProtectedSQLString,
		dxlibTypes.APIParameterTypeNullableString,
		dxlibTypes.APIParameterTypeString,
		dxlibTypes.APIParameterTypeNonEmptyString,
		dxlibTypes.APIParameterTypeEmail,
		dxlibTypes.APIParameterTypePhoneNumber,
		dxlibTypes.APIParameterTypeNPWP:
		return aeprpv.resolveToStringXXX(nameIdPath)
	case dxlibTypes.APIParameterTypeJSON:
		s := utils.JSON{}
		for _, v := range aeprpv.Children {
			s[v.Metadata.NameId] = v.Value
		}
		aeprpv.Value = s
		return nil
	case dxlibTypes.APIParameterTypeJSONPassthrough:
		s, ok := aeprpv.RawValue.(map[string]any)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		aeprpv.Value = s
		return nil
	case dxlibTypes.APIParameterTypeMapStringString:
		rawMap, ok := aeprpv.RawValue.(map[string]any)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		s := make(map[string]string, len(rawMap))
		for k, v := range rawMap {
			switch typed := v.(type) {
			case string:
				s[k] = typed
			case float64:
				// %v writes an exponent from 1e+06 up on a decoded number.
				s[k] = strconv.FormatFloat(typed, 'f', -1, 64)
			default:
				s[k] = fmt.Sprintf("%v", v)
			}
		}
		aeprpv.Value = s
		return nil
	case dxlibTypes.APIParameterTypeArray:
		s, ok := aeprpv.RawValue.([]any)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		aeprpv.Value = s
		return nil
	case dxlibTypes.APIParameterTypeArrayJSONTemplate:
		var s []any
		for _, v := range aeprpv.ArrayChildren {
			err = v.Validate()
			if err != nil {
				return err
			}
			s = append(s, v.Value.(utils.JSON))
		}
		aeprpv.Value = s
		return nil
	case dxlibTypes.APIParameterTypeArrayString:
		rawSlice, ok := aeprpv.RawValue.([]any)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}

		// Convert []any to []string
		s := make([]string, len(rawSlice))
		for i, v := range rawSlice {
			str, ok := v.(string)
			if !ok {
				return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
			}
			s[i] = str
		}
		aeprpv.Value = s
		return nil
	case dxlibTypes.APIParameterTypeArrayInt64:
		rawSlice, ok := aeprpv.RawValue.([]any)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}

		// Each element arrives as a float64 from encoding/json and gets the
		// same whole-number and exactness check as a scalar int64 parameter;
		// an element past 2^53 travels as a decimal string, as a scalar does.
		s := make([]int64, len(rawSlice))
		for i, v := range rawSlice {
			switch aNumber := v.(type) {
			case float64:
				if !utils.IfFloatIsInt(aNumber) {
					return aeprpv.Owner.Log.WarnAndCreateErrorf("INT64_OUT_OF_RANGE:%s[%d]=%v", nameIdPath, i, aeprpv.maskedForMessage(aNumber))
				}
				if !jsonNumberHoldsInt64Exactly(aNumber) {
					return aeprpv.Owner.Log.WarnAndCreateErrorf("INT64_NOT_EXACT_AS_JSON_NUMBER:%s[%d]=%v:SEND_IT_AS_A_DECIMAL_STRING", nameIdPath, i, aeprpv.maskedForMessage(aNumber))
				}
				s[i] = int64(aNumber)
			case string:
				parsed, err := strconv.ParseInt(aNumber, 10, 64)
				if err != nil {
					return aeprpv.Owner.Log.WarnAndCreateErrorf("INVALID_INT64_FORMAT:%s[%d]=%q", nameIdPath, i, aeprpv.maskedForMessage(aNumber))
				}
				s[i] = parsed
			default:
				return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
			}
		}
		aeprpv.Value = s
		return nil
	case dxlibTypes.APIParameterTypeISO8601:
		/* RFC3339Nano format conforms to RFC3339 RFC, not Go https://pkg.go.dev/time#pkg-constants.
		   The golang time package documentation (https://pkg.go.dev/time#pkg-constants) has wrong information on the RFC3339/RFC3329Nano format.
		   but the code is conformed to the standard. Only the documentation is incorrect.
		*/
		s, ok := aeprpv.RawValue.(string)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		if strings.Contains(s, " ") {
			s = strings.Replace(s, " ", "T", 1)
		}
		t, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			return aeprpv.Owner.Log.WarnAndCreateErrorf("INVALID_RFC3339NANO_FORMAT:%s", aeprpv.maskedForMessage(s))
		}
		aeprpv.Value = t
		return nil
	case dxlibTypes.APIParameterTypeDate:
		/* RFC3339Nano format conforms to RFC3339 RFC, not Go https://pkg.go.dev/time#pkg-constants.
		   The golang time package documentation (https://pkg.go.dev/time#pkg-constants) has wrong information on the RFC3339/RFC3329Nano format.
		   but the code is conformed to the standard. Only the documentation is incorrect.
		*/
		s, ok := aeprpv.RawValue.(string)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		t, err := time.Parse(time.DateOnly, s)
		if err != nil {
			return aeprpv.Owner.Log.WarnAndCreateErrorf("INVALID_DATE_FROMAT:%s=%s", nameIdPath, aeprpv.maskedForMessage(s))
		}
		aeprpv.Value = t
		return nil
	case dxlibTypes.APIParameterTypeTime:
		/* RFC3339Nano format conforms to RFC3339 RFC, not Go https://pkg.go.dev/time#pkg-constants.
		   The golang time package documentation (https://pkg.go.dev/time#pkg-constants) has wrong information on the RFC3339/RFC3329Nano format.
		   but the code is conformed to the standard. Only the documentation is incorrect.
		*/
		s, ok := aeprpv.RawValue.(string)
		if !ok {
			return aeprpv.Owner.Log.WarnAndCreateErrorf(ErrorMessageIncompatibleTypeReceived, nameIdPath, aeprpv.Metadata.Type, utils.TypeAsString(aeprpv.RawValue), aeprpv.maskedForMessage(aeprpv.RawValue))
		}
		t, err := time.Parse(time.TimeOnly, s)
		if err != nil {
			return aeprpv.Owner.Log.WarnAndCreateErrorf("INVALID_TIME_FROMAT:%s=%s", nameIdPath, aeprpv.maskedForMessage(s))
		}
		aeprpv.Value = t
		return nil
	default:
		aeprpv.Value = aeprpv.RawValue
		return nil
	}
}
func (aeprpv *DXAPIEndPointRequestParameterValue) Validate() (err error) {
	if aeprpv.Metadata.IsMustExist {
		if aeprpv.RawValue == nil {
			return errors.New("MISSING_MANDATORY_FIELD:" + aeprpv.GetNameIdPath())
		}
	}
	if aeprpv.RawValue == nil {
		return nil
	}
	rawValueType := utils.TypeAsString(aeprpv.RawValue)
	nameIdPath := aeprpv.GetNameIdPath()
	if string(aeprpv.Metadata.Type) != rawValueType {
		err = aeprpv.validateWhenNotSameWithRawValue(rawValueType, nameIdPath)
		if err != nil {
			return err
		}
	}
	err = aeprpv.resolveValue(nameIdPath)
	if err != nil {
		return err
	}
	if len(aeprpv.Metadata.Enum) > 0 {
		if items, isArray := enumCheckedItems(aeprpv.Metadata.Type, aeprpv.Value); isArray {
			// On an array type the enum is the items' (items.enum in the
			// document): every item must be one of its members.
			for i, item := range items {
				if !isEnumMember(aeprpv.Metadata.Enum, item) {
					return aeprpv.Owner.Log.WarnAndCreateErrorf("INVALID_ENUM_VALUE:%s[%d]=%v, allowed=%v", nameIdPath, i, aeprpv.maskedForMessage(item), aeprpv.Metadata.Enum)
				}
			}
		} else if !isEnumMember(aeprpv.Metadata.Enum, aeprpv.Value) {
			return aeprpv.Owner.Log.WarnAndCreateErrorf("INVALID_ENUM_VALUE:%s=%v, allowed=%v", nameIdPath, aeprpv.maskedForMessage(aeprpv.Value), aeprpv.Metadata.Enum)
		}
	}
	if aeprpv.isLeftOutOfQuery {
		return nil
	}
	return aeprpv.validateBounds(nameIdPath)
}

// isEnumMember compares by formatted text, case-insensitively, as dxlib has
// always compared enum members: an enum read from a document holds int64 where
// one written in Go may hold int, and both print the same.
func isEnumMember(enum []any, v any) bool {
	valStr := fmt.Sprintf("%v", v)
	for _, enumVal := range enum {
		if strings.EqualFold(valStr, fmt.Sprintf("%v", enumVal)) {
			return true
		}
	}
	return false
}

// enumCheckedItems returns the items of an array-typed value whose enum
// applies to each item, and false for every other type. array-json-template
// items are objects; their own children carry their enums.
func enumCheckedItems(t dxlibTypes.APIParameterType, v any) ([]any, bool) {
	switch t {
	case dxlibTypes.APIParameterTypeArray, dxlibTypes.APIParameterTypeArrayString, dxlibTypes.APIParameterTypeArrayInt64:
	default:
		return nil, false
	}
	switch items := v.(type) {
	case []any:
		return items, true
	case []string:
		out := make([]any, len(items))
		for i, item := range items {
			out[i] = item
		}
		return out, true
	case []int64:
		out := make([]any, len(items))
		for i, item := range items {
			out[i] = item
		}
		return out, true
	}
	return nil, false
}
