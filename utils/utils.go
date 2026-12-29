package utils

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"os"
	"reflect"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/donnyhardyanto/dxlib"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/log"
)

// JSON is a type alias for map[string]any, representing a JSON object.
type JSON = map[string]any

// OverrideShowPasswordOnLog disables sensitive field masking in logs when true.
var OverrideShowPasswordOnLog = false

// ArrayToJSON converts a slice of any type to a JSON string.
func ArrayToJSON[T any](arr []T) (string, error) {
	jsonBytes, err := json.Marshal(arr)
	if err != nil {
		return "", errors.Errorf("failed to marshal array: %+v", err)
	}
	return string(jsonBytes), nil
}

// StringsToJSON converts a slice of strings to a JSON string.
func StringsToJSON(arr []string) string {
	jsonBytes, _ := json.Marshal(arr)
	return string(jsonBytes)
}

// IntsToJSON converts a slice of ints to a JSON string.
func IntsToJSON(arr []int) string {
	jsonBytes, err := json.Marshal(arr)
	if err != nil {
		return "[]" // Return empty array in extremely unlikely error case
	}
	return string(jsonBytes)
}

// Int64sToJSON converts a slice of int64s to a JSON string.
func Int64sToJSON(arr []int64) string {
	jsonBytes, _ := json.Marshal(arr)
	return string(jsonBytes)
}

// Int64sToStrings converts a slice of int64s to a slice of strings.
func Int64sToStrings(arr []int64) []string {
	r := make([]string, len(arr))
	for i, v := range arr {
		r[i] = strconv.FormatInt(v, 10)
	}
	return r
}

// Float64sToJSON converts a slice of float64s to a JSON string.
func Float64sToJSON(arr []float64) string {
	jsonBytes, _ := json.Marshal(arr)
	return string(jsonBytes)
}

// StringToJSON converts a JSON string to a JSON object.
func StringToJSON(s string) (JSON, error) {
	v := JSON{}
	err := json.Unmarshal([]byte(s), &v)
	if err != nil {
		return nil, err
	}
	return v, nil
}

// JSONToString converts a JSON object to a string.
func JSONToString(v JSON) (string, error) {
	s, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(s), nil
}

// JSONToBytes converts a JSON object to a byte slice.
func JSONToBytes(v JSON) ([]byte, error) {
	s, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// TsIsContain checks if a slice of a comparable type contains a specific value.
func TsIsContain[T comparable](arr []T, v T) bool {
	for _, a := range arr {
		if a == v {
			return true
		}
	}
	return false
}

// Int64sIsContain checks if a slice of int64s contains a specific value.
func Int64sIsContain(arr []int64, v int64) bool {
	return TsIsContain[int64](arr, v)
}

// StringsIsContain checks if a slice of strings contains a specific value.
func StringsIsContain(arr []string, v string) bool {
	return TsIsContain[string](arr, v)
}

// GetAllMachineIP4s retrieves all non-loopback IPv4 addresses of the machine.
func GetAllMachineIP4s() []string {
	address, err := net.InterfaceAddrs()
	if err != nil {
		panic(err)
	}

	var ips []string
	for _, addr := range address {
		if ipNetwork, ok := addr.(*net.IPNet); ok && !ipNetwork.IP.IsLoopback() {
			if ipNetwork.IP.To4() != nil {
				ips = append(ips, ipNetwork.IP.String())
			}
		}
	}
	return ips
}

// GetAllActualBindingAddress returns a list of actual binding addresses based on a configured address.
// If the configured IP is not found on the machine, it returns all available IPs with the configured port.
func GetAllActualBindingAddress(configuredBindingAddress string) []string {

	// Split the config value to get the IP and port; without a port there is
	// nothing to bind to.
	configIP, port, err := net.SplitHostPort(configuredBindingAddress)
	if err != nil {
		return nil
	}

	// Get all binding IPs
	ips := GetAllMachineIP4s()

	// Check if the config IP is in the list of binding IPs
	var validIPs []string
	for _, ip := range ips {
		if ip == configIP {
			validIPs = append(validIPs, ip)
			break
		}
	}

	// If the config IP is not in the list of binding IPs, use all IPs
	if len(validIPs) == 0 {
		validIPs = ips
	}

	var r []string
	// Append the port to each IP and print
	for _, ip := range validIPs {
		r = append(r, ip+":"+port)
	}
	return r
}

// TCPIPPortCanConnect checks if a TCP connection can be established to a given IP and port.
func TCPIPPortCanConnect(ip string, port string) bool {
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(ip, port), time.Second*3)
	if err != nil {
		fmt.Println("Failed to connect:", err.Error())
		return false
	}
	if conn != nil {
		defer func() {
			_ = conn.Close()
		}()
	}
	return true
}

// TCPAddressCanConnect checks if a TCP connection can be established to a given address.
func TCPAddressCanConnect(address string) bool {
	conn, err := net.DialTimeout("tcp", address, time.Second*3)
	if err != nil {
		fmt.Println("Failed to connect:", err.Error())
		return false
	}
	if conn != nil {
		defer func() {
			_ = conn.Close()
		}()
	}
	return true
}

// NowAsString returns the current UTC time as a string in RFC3339 format.
func NowAsString() string {
	return time.Now().UTC().Format(time.RFC3339)
}

// IfFloatIsInt reports whether f is a finite whole number: no fractional part
// in either sign, and neither NaN nor an infinity. It says nothing about
// whether the value fits an int64; FloatFitsInt64 adds that.
//
// The earlier test, f - float64(int64(f)) > 0, saw only a positive remainder,
// so a negative fraction such as -5.5 passed and was truncated downstream.
func IfFloatIsInt(f float64) bool {
	return !math.IsInf(f, 0) && math.Trunc(f) == f
}

// twoPow63 is one past the largest int64. float64 cannot hold MaxInt64 itself
// (it rounds up to 2^63), so the int64 upper bound on a float is exclusive here.
const twoPow63 = float64(1 << 63)

// FloatFitsInt64 reports whether f is a whole number an int64 can hold. The
// bounds are checked on the float before any conversion: Go leaves an
// out-of-range float-to-int conversion undefined, so the converted value
// cannot be inspected afterwards.
func FloatFitsInt64(f float64) bool {
	return IfFloatIsInt(f) && f >= math.MinInt64 && f < twoPow63
}

// TypeAsString returns the type of a variable as a string.
func TypeAsString(v any) string {
	return fmt.Sprintf("%T", v)
}

// Int64ToString converts an int64 to a string.
func Int64ToString(i int64) string {
	return strconv.FormatInt(i, 10)
}

// GetValueFromNestedMap retrieves a value from a nested map using a dot-separated key.
// It traverses the map based on the keys provided in the dot-separated string.
// For example, given a map `{"a": {"b": 1}}` and a key `"a.b"`, it will return `1`.
// If any key in the path does not exist, it returns an error.
func GetValueFromNestedMap(data map[string]interface{}, key string) (interface{}, error) {
	keys := strings.Split(key, ".")
	var value interface{}

	value = data
	for _, k := range keys {
		valueMap, ok := value.(map[string]interface{})
		if !ok {
			return nil, errors.Errorf("key %s does not exist", k)
		}
		value, ok = valueMap[k]
		if !ok {
			return nil, errors.Errorf("key %s does not exist", k)
		}
	}
	return value, nil
}

// SetValueInNestedMap sets a value in a nested map using a dot-separated key.
// It creates nested maps if they don't exist.
func SetValueInNestedMap(data map[string]interface{}, key string, value interface{}) {
	keys := strings.Split(key, ".")
	lastKeyIndex := len(keys) - 1

	for i, k := range keys {
		if i == lastKeyIndex {
			data[k] = value
		} else {
			nextMap, ok := data[k].(map[string]interface{})
			if !ok {
				nextMap = make(map[string]interface{})
				data[k] = nextMap
			}
			data = nextMap
		}
	}
	return
}

// StringIsInSlice checks if a string exists in a slice of strings.
func StringIsInSlice(str string, list []string) bool {
	for _, v := range list {
		if v == str {
			return true
		}
	}
	return false
}

// TsIsInSlice checks if all elements of a slice exist in another slice.
func TsIsInSlice[T comparable](v []T, aSlice []T) bool {
	for _, vi := range v {
		if !TsIsContain(aSlice, vi) {
			return false
		}
	}
	return true
}

// TimeSubToString returns the string representation of the duration between two time.Time objects.
func TimeSubToString(t1 any, t2 any) (r string) {
	if t1 == nil {
		return ""
	}
	if t2 == nil {
		return ""
	}
	dt1, ok1 := t1.(time.Time)
	dt2, ok2 := t2.(time.Time)
	if !ok1 || !ok2 {
		return ""
	}
	d := dt2.Sub(dt1)
	return d.String()
}

// ConvertToInterfaceBoolFromAny converts a value of any type to a boolean interface.
func ConvertToInterfaceBoolFromAny(v any) (r any, err error) {
	switch v.(type) {
	case nil:
		r = nil
		break
	case bool:
		r = v
		break
	case string:
		s := v.(string)
		if s == "" {
			r = false
			break
		}
		v, err := strconv.ParseBool(s)
		if err != nil {
			return nil, err
		}
		r = v
		break
	case int:
		r = v.(int) != 0
		break
	case int64:
		r = v.(int64) != 0
		break
	case float32:
		r = v.(float32) != 0
		break
	case float64:
		r = v.(float64) != 0
		break
	default:
		err := errors.New(fmt.Sprintf("TYPE_IS_NOT_CONVERTABLE_TO_INT64:%T", v))
		return nil, err
	}
	return r, nil
}

// ConvertToInterfaceIntFromAny converts a value of any type to an integer interface.
func ConvertToInterfaceIntFromAny(v any) (r any, err error) {
	switch v.(type) {
	case nil:
		r = nil
		break
	case string:
		s := v.(string)
		if s == "" {
			r = int(0)
			break
		}
		v, err := strconv.Atoi(s)
		if err != nil {
			return nil, err
		}
		r = v
		break
	case int:
		r = v.(int)
		break
	case int64:
		i := v.(int64)
		if strconv.IntSize < 64 && (i < math.MinInt || i > math.MaxInt) {
			return nil, errors.Errorf("INTEGER_OUT_OF_RANGE_FOR_INT:%d", i)
		}
		r = int(i)
		break
	case float32:
		i, err := floatToInt64Exact(float64(v.(float32)), strconv.IntSize)
		if err != nil {
			return nil, err
		}
		r = int(i)
		break
	case float64:
		i, err := floatToInt64Exact(v.(float64), strconv.IntSize)
		if err != nil {
			return nil, err
		}
		r = int(i)
		break
	default:
		err := errors.New(fmt.Sprintf("TYPE_IS_NOT_CONVERTABLE_TO_INT:%T", v))
		return nil, err
	}
	return r, nil
}

// ConvertToInterfaceInt64FromAny converts a value of any type to an int64 interface.
func ConvertToInterfaceInt64FromAny(v any) (r any, err error) {
	switch v.(type) {
	case nil:
		r = nil
		break
	case string:
		s := v.(string)
		if s == "" {
			r = int64(0)
			break
		}
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, err
		}
		r = v
		break
	case int:
		r = int64(v.(int))
		break
	case int64:
		r = v.(int64)
		break
	case float32:
		i, err := floatToInt64Exact(float64(v.(float32)), 64)
		if err != nil {
			return nil, err
		}
		r = i
		break
	case float64:
		i, err := floatToInt64Exact(v.(float64), 64)
		if err != nil {
			return nil, err
		}
		r = i
		break
	default:
		err := errors.New(fmt.Sprintf("TYPE_IS_NOT_CONVERTABLE_TO_INT64:%T", v))
		return nil, err
	}
	return r, nil
}

// ConvertToInterfaceFloat64FromAny converts a value of any type to a float64 interface.
func ConvertToInterfaceFloat64FromAny(v any) (r any, err error) {
	switch v.(type) {
	case nil:
		r = nil
		break
	case int64:
		r = float64(v.(int64))
		break
	case float64:
		r = v.(float64)
		break
	case string:
		vs, err := strconv.ParseFloat(v.(string), 64)
		if err != nil {
			return nil, err
		}
		r = vs
		break
	default:
		err := errors.New(fmt.Sprintf("TYPE_IS_NOT_CONVERTABLE_TO_FLOAT64:%T", v))
		return nil, err
	}
	return r, nil
}

// ConvertToInterfaceArrayInterfaceFromAny converts a value of any type to a slice of interfaces.
func ConvertToInterfaceArrayInterfaceFromAny(v any) (r any, err error) {
	switch v.(type) {
	case nil:
		r = nil
		err = errors.New("VALUE_CANT_BE_NIL")
		return nil, err
	case []any:
		r = v
		break
	default:
		err = errors.New(fmt.Sprintf("TYPE_IS_NOT_CONVERTABLE_TO_ARRAY:%T", v))
		return nil, err
	}
	return r, nil
}

// ConvertToInterfaceStringFromAny converts a value of any type to a string interface.
func ConvertToInterfaceStringFromAny(v any) (r any, err error) {
	switch v.(type) {
	case nil:
		r = nil
		err = errors.New("VALUE_CANT_BE_NIL")
		return nil, err
	case int64:
		r = strconv.FormatInt(v.(int64), 10)
		break
	case float64:
		// Shortest text that reads back as the same value; "%f" rounded to
		// six decimals, so 1e-7 became "0.000000".
		r = strconv.FormatFloat(v.(float64), 'f', -1, 64)
		break
	case string:
		r = v.(string)
		break
	case map[string]any:
		vs, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		r = string(vs)
		break
	case []uint8:
		r = string(v.([]byte))
		break
	case time.Time:
		vt := v.(time.Time)
		r = vt.Format(time.RFC3339)
		break
	case bool:
		vb := v.(bool)
		if vb {
			r = "TRUE"
		} else {
			r = "FALSE"
		}
		break
	default:
		err = errors.New(fmt.Sprintf("TYPE_IS_NOT_CONVERTABLE_TO_STRING:%T", v))
		return nil, err
	}
	return r, nil
}

// MustConvertToInterfaceStringFromAny converts a value of any type to a string interface, panicking on error.
func MustConvertToInterfaceStringFromAny(v any) (r any) {
	r, err := ConvertToInterfaceStringFromAny(v)
	if err != nil {
		panic(err)
	}
	return r
}

// ConvertToMapStringInterfaceFromAny converts a value of any type to a map[string]any interface.
func ConvertToMapStringInterfaceFromAny(v any) (r any, err error) {
	switch v.(type) {
	case nil:
		r = nil
		break
	case map[string]any:
		r = v
		break
	default:
		err := errors.Errorf("TYPE_IS_NOT_CONVERTABLE_TO_MAP[STRING]ANY:%T", v)
		return nil, err
	}
	return r, nil
}

// ConvertToArrayOfMapStringAnyFromAny converts a value of any type to []map[string]any.
// Handles both []map[string]any (direct) and []interface{} (from JSON unmarshal) cases.
func ConvertToArrayOfMapStringAnyFromAny(v any) ([]map[string]any, error) {
	switch val := v.(type) {
	case []map[string]any:
		return val, nil
	case []any:
		result := make([]map[string]any, len(val))
		for i, item := range val {
			m, ok := item.(map[string]any)
			if !ok {
				return nil, errors.Errorf("ELEMENT_AT_INDEX_%d_IS_NOT_MAP_STRING_ANY:%T", i, item)
			}
			result[i] = m
		}
		return result, nil
	default:
		return nil, errors.Errorf("TYPE_IS_NOT_CONVERTABLE_TO_ARRAY_OF_MAP_STRING_ANY:%T", v)
	}
}

// JSONToMapStringString converts a JSON object to a map[string]string.
func JSONToMapStringString(kv JSON) (r map[string]string) {
	r = map[string]string{}
	for k, v := range kv {
		switch v.(type) {
		case string:
			r[k] = v.(string)
		default:
			r[k] = fmt.Sprintf("%v", v)
		}
	}
	return r
}

// MapStringStringToJSON converts a map[string]string to a JSON object.
func MapStringStringToJSON(kv map[string]string) (r JSON) {
	r = JSON{}
	for k, v := range kv {
		r[k] = v
	}
	return r
}

// ShouldStrictJSONToMapStringString strictly converts a JSON object to a map[string]string, returning an error if any value is not a string.
func ShouldStrictJSONToMapStringString(kv JSON) (r map[string]string, err error) {
	r = map[string]string{}
	for k, v := range kv {
		switch v.(type) {
		case string:
			r[k] = v.(string)
		default:
			err = errors.Errorf("error convert JSON to Map[string]string")
			return nil, err
		}
	}
	return r, nil
}

// AnyToBytes converts a value of a supported type to a byte slice.
func AnyToBytes(data interface{}) ([]byte, error) {
	buf := new(bytes.Buffer)
	switch v := data.(type) {
	case int:
		err := binary.Write(buf, binary.BigEndian, int64(v))
		if err != nil {
			return nil, err
		}
	case int64:
		err := binary.Write(buf, binary.BigEndian, v)
		if err != nil {
			return nil, err
		}
	case float64:
		err := binary.Write(buf, binary.BigEndian, v)
		if err != nil {
			return nil, err
		}
	case string:
		err := binary.Write(buf, binary.BigEndian, []byte(v))
		if err != nil {
			return nil, err
		}
	case []byte:
		err := binary.Write(buf, binary.BigEndian, v)
		if err != nil {
			return nil, err
		}
	default:
		return nil, errors.New(fmt.Sprintf("UNSUPPORTED_TYPE:%T", v))
	}
	return buf.Bytes(), nil
}

// BytesToInt64 converts a byte slice to an int64.
func BytesToInt64(b []byte) int64 {
	if len(b) < 8 {
		return 0 // or handle the error as needed
	}
	return int64(binary.BigEndian.Uint64(b))
}

// Int64ToBytes encodes v as an 8-byte big-endian slice.
func Int64ToBytes(v int64) []byte {
	out := make([]byte, 8)
	binary.BigEndian.PutUint64(out, uint64(v))
	return out
}

// Uint32ToBytes encodes v as a 4-byte big-endian slice.
func Uint32ToBytes(v uint32) []byte {
	out := make([]byte, 4)
	binary.BigEndian.PutUint32(out, v)
	return out
}

// AskForConfirmation prompts the user for two confirmation keys and returns an error if they don't match the provided keys.
func AskForConfirmation(key1 string, key2 string) (err error) {
	reader := bufio.NewReader(os.Stdin)

	log.Log.Warnf("Input confirmation key 1?")
	userInputConfirmationKey1, err := reader.ReadString('\n')
	if err != nil {
		log.Log.Errorf(err, "Failed to input confirmation key 1")
		return errors.Wrap(err, "ERROR_IN_ASK_FOR_CONFIRMATION_KEY_1")
	}
	userInputConfirmationKey1 = strings.TrimSpace(userInputConfirmationKey1)

	log.Log.Warnf("Input the input confirmation key 2 to confirm:")
	userInputConfirmationKey2, err := reader.ReadString('\n')
	if err != nil {
		log.Log.Errorf(err, "Failed to input confirmation key 2")
		return errors.Wrap(err, "ERROR_IN_ASK_FOR_CONFIRMATION_KEY_2")
	}
	userInputConfirmationKey2 = strings.TrimSpace(userInputConfirmationKey2)

	if userInputConfirmationKey1 != key1 {
		err := log.Log.ErrorAndCreateErrorf("Confirmation key mismatch")
		return err
	}
	if userInputConfirmationKey2 != key2 {
		err := log.Log.ErrorAndCreateErrorf("Confirmation key mismatch")
		return err
	}

	return nil
}

// Diff returns the intersection and difference between two arrays
// Returns:
//   - included: values from first that exist in second
//   - missing: values from first that do NOT exist in second
func Diff[T comparable](first []T, second []T) (included, missing []T) {
	// RequestCreate a map of all values from second array
	valueMap := make(map[T]bool)
	for _, value := range second {
		valueMap[value] = true
	}

	// For each value in first array:
	// - if it exists in valueMap -> add to included
	// - if it doesn't exist in valueMap -> add to missing
	for _, value := range first {
		if valueMap[value] {
			included = append(included, value)
		} else {
			missing = append(missing, value)
		}
	}

	return included, missing
}

// DiffJsonFieldValues checks values existence between valuesToCheck and jsonData[fieldName]
// Returns:
//   - included: values from valuesToCheck that exist in jsonData[fieldName]
//   - missing: values from valuesToCheck that do NOT exist in jsonData[fieldName]
func DiffJsonFieldValues[T comparable](valuesToCheck []T, jsonData []map[string]any, fieldName string) (included, missing []T) {
	// RequestCreate a map of all values from jsonData[fieldName]
	valueMap := make(map[T]bool)
	for _, record := range jsonData {
		if value, ok := record[fieldName].(T); ok {
			valueMap[value] = true
		}
	}

	// For each value in valuesToCheck:
	// - if it exists in valueMap -> add to included
	// - if it doesn't exist in valueMap -> add to missing
	for _, value := range valuesToCheck {
		if valueMap[value] {
			included = append(included, value)
		} else {
			missing = append(missing, value)
		}
	}

	return included, missing
}

// K is the type for the map key (usually string)
// V is the type for the values we're comparing (must be comparable)
// FindCommonValues finds common values in a specific key between two slices of maps.
func FindCommonValues[K comparable, V comparable](arrays1, arrays2 []map[K]any, key K) []V {
	// RequestCreate maps to store unique values from each array
	values1 := make(map[V]bool)
	values2 := make(map[V]bool)

	// Collect values from first array
	for _, m := range arrays1 {
		if val, exists := m[key]; exists {
			if typedVal, ok := val.(V); ok {
				values1[typedVal] = true
			}
		}
	}

	// Collect values from second array
	for _, m := range arrays2 {
		if val, exists := m[key]; exists {
			if typedVal, ok := val.(V); ok {
				values2[typedVal] = true
			}
		}
	}

	// Find common values
	var common []V
	for val := range values1 {
		if values2[val] {
			common = append(common, val)
		}
	}

	return common
}

// FindCommonValuesInMapString is a specialization of FindCommonValues for maps with string keys.
func FindCommonValuesInMapString[V comparable](arrays1, arrays2 []map[string]any, key string) []V {
	return FindCommonValues[string, V](arrays1, arrays2, key)
}

// StringsHasCommonItem checks if two string slices have any common items.
func StringsHasCommonItem(arr1, arr2 []string) bool {
	for _, str := range arr1 {
		if slices.Contains(arr2, str) {
			return true
		}
	}
	return false
}

// GetJSONFromV converts an `any` type to a JSON object.
//
// A JSON/CLOB column does not arrive as []byte on every engine: Oracle hands a
// CLOB back as a Go string, and row-type normalisation turns a []byte text
// column into a string before this runs. Accept both encodings of the same
// document rather than rejecting one of them as "not JSON".
func GetJSONFromV(v any) (r JSON, err error) {
	if r, ok := v.(JSON); ok {
		return r, nil
	}
	var rASBytes []byte
	switch value := v.(type) {
	case []byte:
		rASBytes = value
	case string:
		rASBytes = []byte(value)
	default:
		return nil, errors.Errorf("VALUE_IS_NOT_JSON:%v", v)
	}
	r = JSON{}
	err = json.Unmarshal(rASBytes, &r)
	if err != nil {
		return nil, err
	}
	return r, nil
}

// GetArrayFromV converts an `any` type to a slice of `any`.
//
// Accepts a string as well as []byte, for the same reason as GetJSONFromV.
func GetArrayFromV(v any) (r []any, err error) {
	if v == nil {
		return nil, nil
	}
	var rASBytes []byte
	switch value := v.(type) {
	case []byte:
		rASBytes = value
	case string:
		rASBytes = []byte(value)
	default:
		return nil, errors.Errorf("VALUE_IS_NOT_ARRAY_BYTE:%v", v)
	}
	r = []any{}
	err = json.Unmarshal(rASBytes, &r)
	if err != nil {
		return nil, err
	}
	return r, nil
}

// GetJSONFromKV retrieves a JSON object from a map by key.
func GetJSONFromKV(kv map[string]any, key string) (r JSON, err error) {
	if kv == nil {
		return nil, nil
	}
	r, ok := kv[key].(JSON)
	if !ok {
		var rASBytes []byte
		switch value := kv[key].(type) {
		case []byte:
			rASBytes = value
		case string:
			rASBytes = []byte(value) // Convert string to []byte
		default:
			err = errors.Errorf("KEY_%s_IS_NOT_JSON", key)
			return nil, err
		}
		r = JSON{}
		err = json.Unmarshal(rASBytes, &r)
		if err != nil {
			return nil, err
		}
	}
	return r, nil
}

// GetKVFromKV retrieves a nested map[string]any (KV) from a map by key.
// This is an alias to GetJSONFromKV since JSON is defined as map[string]any.
func GetKVFromKV(kv map[string]any, key string) (r map[string]any, err error) {
	return GetJSONFromKV(kv, key)
}

// GetVFromKV retrieves a value of a specific generic type T from a map[string]any.
// Error messages are structured for client-side parsing and localization.
func GetVFromKV[T any](kv map[string]any, key string) (r T, err error) {
	if kv == nil {
		// Error Code: KV_IS_NIL
		return r, errors.New("KV_IS_NIL")
	}

	// 1. Map Lookup
	v, ok := kv[key]
	if !ok {
		// Error Code: KEY_IS_NOT_EXIST
		return r, errors.Errorf("KEY_IS_NOT_EXIST:%s", key)
	}

	// 2. Type Assertion
	vAsT, ok := v.(T)
	if !ok {
		// Error Code: KEY_VALUE_IS_NOT_TYPE_T_BUT_X
		// %s: Key, %T: Expected Type (from r), %T: Actual Type (from v)
		return r, errors.Errorf("KEY_VALUE_IS_NOT_TYPE_T_BUT_X:%s:%T:%T", key, r, v)
	}

	return vAsT, nil
}

// GetStringFromKV retrieves a string value for the given key from a map[string]any.
// It relies on the generic GetVFromKV function to perform the key lookup and type assertion.
func GetStringFromKV(kv map[string]any, key string) (r string, err error) {
	return GetVFromKV[string](kv, key)
}

func GetStringFromMapStringString(kv map[string]string, key string) (r string, err error) {
	if kv == nil {
		// Error Code: KV_IS_NIL
		return r, errors.New("GetStringFromMapStringString:KV_IS_NIL")
	}

	v, ok := kv[key]
	if !ok {
		// Error Code: KEY_IS_NOT_EXIST
		return r, errors.Errorf("GetStringFromMapStringString:KEY_IS_NOT_EXIST:%s", key)
	}

	return v, nil
}

func GetStringFromMapStringStringDefault(kv map[string]string, key string, defaultValue string) (r string) {
	r, err := GetStringFromMapStringString(kv, key)
	if err != nil {
		return defaultValue
	}
	return r
}

// GetInt64FromKV retrieves an int64 value for the given key from a map[string]any.
// It relies on the generic GetVFromKV function for key lookup and type assertion.
func GetInt64FromKV(kv map[string]any, key string) (r int64, err error) {
	return GetVFromKV[int64](kv, key)
}

// GetIntFromKV retrieves an int value (default 32 or 64 bit) for the given key.
func GetIntFromKV(kv map[string]any, key string) (r int, err error) {
	return GetVFromKV[int](kv, key)
}

// GetUint64FromKV retrieves a uint64 value for the given key.
func GetUint64FromKV(kv map[string]any, key string) (r uint64, err error) {
	return GetVFromKV[uint64](kv, key)
}

// GetFloat64FromKV retrieves a float64 value for the given key.
func GetFloat64FromKV(kv map[string]any, key string) (r float64, err error) {
	return GetVFromKV[float64](kv, key)
}

// GetBoolFromKV retrieves a bool value for the given key.
func GetBoolFromKV(kv map[string]any, key string) (r bool, err error) {
	return GetVFromKV[bool](kv, key)
}

// GetBytesFromKV retrieves a []byte (byte slice) value for the given key.
func GetBytesFromKV(kv map[string]any, key string) (r []byte, err error) {
	return GetVFromKV[[]byte](kv, key)
}

// GetTimeFromKV retrieves a time.Time value for the given key.
func GetTimeFromKV(kv map[string]any, key string) (r time.Time, err error) {
	return GetVFromKV[time.Time](kv, key)
}

// GetMapStringStringFromV converts any value to map[string]string.
// Handles: direct map[string]string, []byte or string (JSON), map[string]any
// (converts values to string).
func GetMapStringStringFromV(v any) (r map[string]string, err error) {
	if v == nil {
		return nil, errors.New("VALUE_IS_NIL")
	}
	// Direct type assertion
	if m, ok := v.(map[string]string); ok {
		return m, nil
	}
	// From []byte or string (JSONB from a database; a CLOB or a normalised text
	// column arrives as a string, not []byte)
	var rASBytes []byte
	isEncodedJSON := false
	switch value := v.(type) {
	case []byte:
		rASBytes, isEncodedJSON = value, true
	case string:
		rASBytes, isEncodedJSON = []byte(value), true
	}
	if isEncodedJSON {
		r = map[string]string{}
		err = json.Unmarshal(rASBytes, &r)
		if err != nil {
			return nil, errors.Wrapf(err, "VALUE_IS_NOT_MAP_STRING_STRING")
		}
		return r, nil
	}
	// From map[string]any (convert values to string)
	if m, ok := v.(map[string]any); ok {
		r = make(map[string]string, len(m))
		for k, val := range m {
			if str, ok := val.(string); ok {
				r[k] = str
			} else {
				r[k] = fmt.Sprintf("%v", val)
			}
		}
		return r, nil
	}
	return nil, errors.Errorf("VALUE_IS_NOT_MAP_STRING_STRING:%T", v)
}

// GetMapStringStringFromKV retrieves a map[string]string value for the given key.
func GetMapStringStringFromKV(kv map[string]any, key string) (r map[string]string, err error) {
	if kv == nil {
		return nil, errors.New("KV_IS_NIL")
	}
	v, ok := kv[key]
	if !ok {
		return nil, errors.Errorf("KEY_IS_NOT_EXIST:%s", key)
	}
	return GetMapStringStringFromV(v)
}

// Int64SliceToStrings converts a slice of int64 to a slice of strings.
func Int64SliceToStrings(nums []int64) []string {
	strs := make([]string, len(nums))
	for i, num := range nums {
		strs[i] = strconv.FormatInt(num, 10)
	}
	return strs
}

func ConvertInt64FromKV(kv map[string]any, key string) (r int64, err error) {
	if kv == nil {
		// Error Code: KV_IS_NIL
		return r, errors.New("KV_IS_NIL")
	}

	// 1. Map Lookup
	v, ok := kv[key]
	if !ok {
		// Error Code: KEY_IS_NOT_EXIST
		return r, errors.Errorf("KEY_IS_NOT_EXIST:%s", key)
	}

	return ConvertToInt64(v)
}

// ConvertIntFromKV retrieves a value from map and converts it to int
func ConvertIntFromKV(kv map[string]any, key string) (r int, err error) {
	if kv == nil {
		// Error Code: KV_IS_NIL
		return r, errors.New("KV_IS_NIL")
	}

	// 1. Map Lookup
	v, ok := kv[key]
	if !ok {
		// Error Code: KEY_IS_NOT_EXIST
		return r, errors.Errorf("KEY_IS_NOT_EXIST:%s", key)
	}

	return ConvertToInt(v)
}

// ConvertFloat32FromKV retrieves a value from map and converts it to float32
func ConvertFloat32FromKV(kv map[string]any, key string) (r float32, err error) {
	if kv == nil {
		// Error Code: KV_IS_NIL
		return r, errors.New("KV_IS_NIL")
	}

	// 1. Map Lookup
	v, ok := kv[key]
	if !ok {
		// Error Code: KEY_IS_NOT_EXIST
		return r, errors.Errorf("KEY_IS_NOT_EXIST:%s", key)
	}

	return ConvertToFloat32(v)
}

// ConvertFloat64FromKV retrieves a value from map and converts it to float64
func ConvertFloat64FromKV(kv map[string]any, key string) (r float64, err error) {
	if kv == nil {
		// Error Code: KV_IS_NIL
		return r, errors.New("KV_IS_NIL")
	}

	// 1. Map Lookup
	v, ok := kv[key]
	if !ok {
		// Error Code: KEY_IS_NOT_EXIST
		return r, errors.Errorf("KEY_IS_NOT_EXIST:%s", key)
	}

	return ConvertToFloat64(v)
}

// GetMapValue safely retrieves and type-asserts a value from a map[string]any.
// Returns:
// - exists: True if the key exists in the map
// - value: The typed value if key exists and type assertion succeeds, nil otherwise
// - err: Error if type assertion fails for existing key
func GetMapValue[T any](m map[string]any, key string) (exist bool, value T, err error) {
	// Check if key exist
	rawValue, keyExist := m[key]
	if !keyExist {
		return false, value, nil
	}

	// If value is nil, return early
	if rawValue == nil {
		return true, value, nil
	}

	// Attempt type assertion
	typedValue, ok := rawValue.(T)
	if !ok {
		return true, value, errors.Errorf("value for key '%s' cannot be converted to requested type", key)
	}

	return true, typedValue, nil
}

// ExtractMapValue retrieves a value from a map and deletes the key.
func ExtractMapValue[T any](m *map[string]any, key string) (exists bool, value T, err error) {
	exists, value, err = GetMapValue[T](*m, key)
	if err != nil {
		return exists, value, err
	}
	if exists {
		delete(*m, key)
	}
	return exists, value, nil
}

// GetMapValueFromJSONs extracts values for a given key from a slice of maps.
func GetMapValueFromJSONs[T any](a []map[string]any, key string) (values []T, error error) {
	values = []T{}
	for _, m := range a {
		isExist, value, err := GetMapValue[T](m, key)
		if isExist {
			if err != nil {
				return nil, err
			}
			values = append(values, value)
		}
	}
	return values, nil
}

// RemoveDuplicates removes duplicate values from a slice of any comparable type
func RemoveDuplicates[T comparable](slice []T) []T {
	// Create a map to track seen values
	seen := make(map[T]bool)
	result := make([]T, 0)

	// Iterate through the slice
	for _, value := range slice {
		// If the value hasn't been seen before, add it to result
		if !seen[value] {
			seen[value] = true
			result = append(result, value)
		}
	}

	return result
}

// GetBuildTime retrieves the VCS build time from the build info.
func GetBuildTime() string {
	// Try to get VCS timestamp from build info
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "vcs.time" {
				// Parse and format the time to ensure consistent output
				if t, err := time.Parse(time.RFC3339, setting.Value); err == nil {
					return t.Format(time.RFC3339)
				}
				return setting.Value
			}
		}
	}
	return ""
}

// floatToInt64Exact returns f as an integer of the given width, refusing a
// fraction, NaN, an infinity and a value outside the width's range: a bare
// conversion truncates the fraction and leaves an out-of-range result to the
// platform.
func floatToInt64Exact(f float64, bits int) (int64, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) {
		return 0, errors.Errorf("FLOAT_NUMBER_IS_NOT_INTEGER:%v", f)
	}
	limit := math.Ldexp(1, bits-1)
	if f < -limit || f >= limit {
		return 0, errors.Errorf("FLOAT_NUMBER_OUT_OF_RANGE:%v", f)
	}
	return int64(f), nil
}

// ConvertToInt64 converts various types to int64
func ConvertToInt64(value interface{}) (int64, error) {
	switch v := value.(type) {
	case int64:
		return v, nil
	case int:
		return int64(v), nil
	case int32:
		return int64(v), nil
	case float64:
		return floatToInt64Exact(v, 64)
	case float32:
		return floatToInt64Exact(float64(v), 64)
	case string:
		if v == "" {
			return int64(0), nil
		}
		parsed, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return 0, errors.Wrap(err, "failed to convert string count to int64")
		}
		return parsed, nil
	case []byte:
		parsed, err := strconv.ParseInt(string(v), 10, 64)
		if err != nil {
			return 0, errors.Wrap(err, "failed to convert []byte count to int64")
		}
		return parsed, nil
	default:
		return 0, errors.Errorf("unexpected count value type: %T", value)
	}
}

// ConvertToInt converts various types to int
func ConvertToInt(value interface{}) (int, error) {
	switch v := value.(type) {
	case int:
		return v, nil
	case int64:
		if strconv.IntSize < 64 && (v < math.MinInt || v > math.MaxInt) {
			return 0, errors.Errorf("INTEGER_OUT_OF_RANGE_FOR_INT:%d", v)
		}
		return int(v), nil
	case int32:
		return int(v), nil
	case float64:
		i, err := floatToInt64Exact(v, strconv.IntSize)
		return int(i), err
	case float32:
		i, err := floatToInt64Exact(float64(v), strconv.IntSize)
		return int(i), err
	case string:
		if v == "" {
			return int(0), nil
		}
		parsed, err := strconv.Atoi(v)
		if err != nil {
			return 0, errors.Wrap(err, "failed to convert string to int")
		}
		return parsed, nil
	case []byte:
		parsed, err := strconv.Atoi(string(v))
		if err != nil {
			return 0, errors.Wrap(err, "failed to convert []byte to int")
		}
		return parsed, nil
	default:
		return 0, errors.Errorf("unexpected value type for int conversion: %T", value)
	}
}

// ConvertToFloat32 converts various types to float32
func ConvertToFloat32(value interface{}) (float32, error) {
	switch v := value.(type) {
	case float32:
		return v, nil
	case float64:
		return float32(v), nil
	case int:
		return float32(v), nil
	case int64:
		return float32(v), nil
	case int32:
		return float32(v), nil
	case string:
		parsed, err := strconv.ParseFloat(v, 32)
		if err != nil {
			return 0, errors.Wrap(err, "failed to convert string to float32")
		}
		return float32(parsed), nil
	case []byte:
		parsed, err := strconv.ParseFloat(string(v), 32)
		if err != nil {
			return 0, errors.Wrap(err, "failed to convert []byte to float32")
		}
		return float32(parsed), nil
	default:
		return 0, errors.Errorf("unexpected value type for float32 conversion: %T", value)
	}
}

// ConvertToFloat64 converts various types to float64
func ConvertToFloat64(value interface{}) (float64, error) {
	switch v := value.(type) {
	case float64:
		return v, nil
	case float32:
		return float64(v), nil
	case int:
		return float64(v), nil
	case int64:
		return float64(v), nil
	case int32:
		return float64(v), nil
	case string:
		parsed, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return 0, errors.Wrap(err, "failed to convert string to float64")
		}
		return parsed, nil
	case []byte:
		parsed, err := strconv.ParseFloat(string(v), 64)
		if err != nil {
			return 0, errors.Wrap(err, "failed to convert []byte to float64")
		}
		return parsed, nil
	default:
		return 0, errors.Errorf("unexpected value type for float64 conversion: %T", value)
	}
}

// ConvertToInt64FromKV gets value from map by key and converts it to int64
func ConvertToInt64FromKV(kv map[string]any, key string) (int64, error) {
	val, ok := kv[key]
	if !ok {
		return 0, errors.Errorf("key '%s' not found in map", key)
	}
	return ConvertToInt64(val)
}

// ConvertToIntFromKV gets value from map by key and converts it to int
func ConvertToIntFromKV(kv map[string]any, key string) (int, error) {
	val, ok := kv[key]
	if !ok {
		return 0, errors.Errorf("key '%s' not found in map", key)
	}
	return ConvertToInt(val)
}

// ConvertToFloat32FromKV gets value from map by key and converts it to float32
func ConvertToFloat32FromKV(kv map[string]any, key string) (float32, error) {
	val, ok := kv[key]
	if !ok {
		return 0, errors.Errorf("key '%s' not found in map", key)
	}
	return ConvertToFloat32(val)
}

// ConvertToFloat64FromKV gets value from map by key and converts it to float64
func ConvertToFloat64FromKV(kv map[string]any, key string) (float64, error) {
	val, ok := kv[key]
	if !ok {
		return 0, errors.Errorf("key '%s' not found in map", key)
	}
	return ConvertToFloat64(val)
}

// ConvertToStringFromKV gets value from map by key and converts it to string
func ConvertToStringFromKV(kv map[string]any, key string) (string, error) {
	val, ok := kv[key]
	if !ok {
		return "", errors.Errorf("key '%s' not found in map", key)
	}
	if val == nil {
		return "", nil
	}
	switch v := val.(type) {
	case string:
		return v, nil
	case []byte:
		return string(v), nil
	default:
		return fmt.Sprintf("%v", val), nil
	}
}

// IsSensitiveField checks if a field name contains sensitive keywords.
// This is a unified function to detect sensitive data across the codebase.
func IsSensitiveField(fieldName string) bool {
	lowerFieldName := strings.ToLower(fieldName)

	exceptions := []string{
		"filter_key_values",
		// A non-secret retirement DATE that only matches the "key" heuristic by its
		// name. Exempt explicitly so its value is visible in logs (intentional, not heuristic accident).
		"key_v1_inner_deadline_date_time",
	}
	for _, exception := range exceptions {
		if lowerFieldName == exception {
			return false
		}
	}

	sensitiveKeywords := []string{
		// Authentication & Authorization
		"password", "passwd", "pwd",
		"pin", "otp", "totp",
		"secret", "token", "key",
		"authorization", "auth",
		"credential", "private",
		"api_key", "apikey",
		"session", "cookie",

		// Encryption & Security
		"salt", "hash", "passphrase",
		"encryption", "cipher",

		// Database & Storage
		"user_password", "db_password",
		"connection_string",
	}

	for _, keyword := range sensitiveKeywords {
		if strings.Contains(lowerFieldName, keyword) {
			return true
		}
	}
	return false
}

// ── PII partial-masking ───────────────────────────────────────────────────────
// dxlib provides the MECHANISM (how to mask); the HOST (the service) injects the WHAT
// (which fields, how many chars to reveal) via SetMaskRules, because PII field names are
// domain-specific and dxlib must stay generic. Credentials (IsSensitiveField) are ALWAYS
// fully masked and are NOT affected by these rules.

// MaskKind selects how a PII field is masked. The zero value, MaskKindPartial, is the original
// Front+Back rule, so a host's existing rules keep their meaning.
type MaskKind int

const (
	// MaskKindPartial keeps Front leading and Back trailing characters of the whole value with a
	// fixed "***" between them (MaskFrontBack). {Front: 0, Back: 0} (or MaskStrict) is the full
	// "********".
	MaskKindPartial MaskKind = iota
	// MaskKindEmail is MaskEmail2by2: "adinda@mail.example.co.id" becomes "ad***da@ma***.co.id".
	MaskKindEmail
	// MaskKindInitials keeps the first letter of each word and masks the rest of it with three
	// asterisks, three whatever the word's length: "Budi Santoso" becomes "B*** S***". Words
	// are split on any run of whitespace, so surrounding and doubled spaces vanish; a
	// one-letter word is "A***" too, so a word's length cannot be read off the mask; a
	// hyphenated name is one word. An empty value is fully masked.
	MaskKindInitials
	// MaskKindLocation rounds a coordinate to two decimals (about 1 km), so an area is logged,
	// not a doorstep. It applies to a number, a "lat,lng" string, and, unlike the other kinds,
	// to the numeric leaves of an object or array under the key, so {"location": {"lat": ..,
	// "lng": ..}} is walked rather than masked whole. A value that is not a coordinate is fully
	// masked.
	MaskKindLocation
	// MaskKindNumber is MaskKindPartial for a number written with spaces or dashes: they are
	// dropped first, so only digits are kept at the ends (MaskNumber).
	MaskKindNumber
	// MaskKindRedacted replaces the value with "***REDACTED***", the marker for a secret.
	MaskKindRedacted
)

// MaskRule says how a PII field is masked for a log. Front and Back belong to MaskKindPartial and
// MaskKindNumber; the other kinds ignore them. Build it with keyed fields, or take a named rule
// (RuleMask2by2, RuleMaskEmail2by2 and the others in mask_rules.go).
type MaskRule struct {
	Front, Back int
	Kind        MaskKind
}

var (
	maskRules  = map[string]MaskRule{} // lowercased field keyword → rule (host-populated)
	maskStrict = false                 // true → ignore Front/Back, force full mask (prod/compliance)

	// maskDefaultDeny decides what happens to a field that matches NEITHER the credential
	// keywords NOR maskRules. false (the default) = ALLOW: the value is logged as-is, which is
	// what makes the decrypted-request dump readable for the developer who deliberately opened
	// it. true = DENY: anything not explicitly named in logAllowedFields is masked.
	//
	// Neither setting is right everywhere, which is why this is a switch rather than a decision
	// baked into the library. ALLOW suits a laptop or a dev VM, where the dump is
	// off by default and the only reader is the developer who turned it on. DENY suits any
	// environment whose logs leave that machine — a shipped log pipeline, a bank's SIEM — where
	// a field nobody remembered to name must not be the thing that leaks.
	//
	// The trade-off is real and must not be hidden: under DENY the dump prints "********" for
	// every field the host did not enumerate, and the request body's key space is CLIENT
	// controlled, so a dump can legitimately go almost entirely blank. That is the price of
	// fail-closed, and it is the host's call to pay it.
	maskDefaultDeny  = false
	logAllowedFields = map[string]bool{} // lowercased EXACT field name → safe to log verbatim
)

// SetMaskRules replaces the PII field→rule map (called once by the host at init).
func SetMaskRules(rules map[string]MaskRule) {
	m := make(map[string]MaskRule, len(rules))
	for k, v := range rules {
		m[strings.ToLower(k)] = v
	}
	maskRules = m
}

// SetMaskStrict forces full masking of PII regardless of per-field rules (prod hardening).
func SetMaskStrict(b bool) { maskStrict = b }

// SetMaskDefaultDeny chooses what happens to a field the rules do not mention: false = log it
// (default, current behaviour), true = mask it unless SetLogAllowedFields names it. Called once
// by the host at init from its own configuration; see maskDefaultDeny for why this is a switch.
func SetMaskDefaultDeny(b bool) { maskDefaultDeny = b }

// SetLogAllowedFields replaces the set of field names that stay readable under default-deny.
// Matched EXACTLY (lowercased), deliberately unlike maskRules: a deny rule should be fuzzy so it
// catches `foto_ktp` from `ktp`, but an ALLOW rule must not, or a substring like `id` would
// silently un-mask `national_id`.
func SetLogAllowedFields(names []string) {
	m := make(map[string]bool, len(names))
	for _, n := range names {
		m[strings.ToLower(n)] = true
	}
	logAllowedFields = m
}

// MaskDefaultDeny reports the current default, so a host can log which posture it started in.
func MaskDefaultDeny() bool { return maskDefaultDeny }

// piiRuleFor returns the partial-mask rule for a field name (longest keyword match), if any.
func piiRuleFor(fieldName string) (MaskRule, bool) {
	lf := strings.ToLower(fieldName)
	best, found := MaskRule{}, false
	bestLen := 0
	for kw, r := range maskRules {
		if strings.Contains(lf, kw) && len(kw) > bestLen {
			best, found, bestLen = r, true, len(kw)
		}
	}
	return best, found
}

// applyMaskRule masks one leaf value under rule r, by its kind. MaskStrict wins over every kind.
func applyMaskRule(value any, r MaskRule) any {
	if maskStrict {
		return maskFull
	}
	switch r.Kind {
	case MaskKindEmail:
		return MaskEmail2by2(fmt.Sprintf("%v", value))
	case MaskKindInitials:
		return MaskInitials(fmt.Sprintf("%v", value))
	case MaskKindLocation:
		return MaskLocation2Decimals(value)
	case MaskKindNumber:
		return MaskNumber(fmt.Sprintf("%v", value), r.Front, r.Back)
	case MaskKindRedacted:
		return maskRedacted
	default:
		if r.Front <= 0 && r.Back <= 0 {
			return maskFull
		}
		return MaskFrontBack(fmt.Sprintf("%v", value), r.Front, r.Back)
	}
}

// firstRunes returns the first n runes of s, or all of s when it is shorter.
func firstRunes(s string, n int) string {
	runes := []rune(s)
	if len(runes) <= n {
		return s
	}
	return string(runes[:n])
}

// MaskSensitiveValue masks a value for logging.
//   - Credential fields (IsSensitiveField): ALWAYS "***REDACTED***".
//   - PII fields (SetMaskRules): masked by the rule's kind (partial Front+Back, e-mail,
//     initials or location) unless SetMaskStrict → full.
//   - Unmatched fields: logged as-is under default-ALLOW, masked under default-DENY unless
//     SetLogAllowedFields names them (SetMaskDefaultDeny).
//   - Requires BOTH dxlib.IsDebug AND OverrideShowPasswordOnLog to show raw values
//     (prevents accidental exposure from a single env flip).
func MaskSensitiveValue(fieldName string, value interface{}) interface{} {
	return maskLeaf(fieldName, value, nil, showRawOnLog())
}

// showRawOnLog reports whether the debug override is on: dxlib.IsDebug and
// OverrideShowPasswordOnLog together, so that one env flip alone cannot show raw values. It is
// an operator's switch for reading their own log; what leaves the process in an answer goes
// through MaskForAnswer and MaskHeaderValueForAnswer, which never consult it.
func showRawOnLog() bool {
	return dxlib.IsDebug && OverrideShowPasswordOnLog
}

// maskLeaf is MaskSensitiveValue with an inherited rule: the rule of an enclosing location key,
// applied to a numeric leaf that has no rule of its own (see MaskKindLocation). showRaw is the
// debug override as the caller reads it: true returns the value as it is.
func maskLeaf(fieldName string, value any, inherited *MaskRule, showRaw bool) any {
	if showRaw {
		return value
	}
	if IsSensitiveField(fieldName) {
		return maskRedacted // credentials: never partial
	}
	if r, ok := piiRuleFor(fieldName); ok {
		return applyMaskRule(value, r)
	}
	if inherited != nil && isNumeric(value) {
		return applyMaskRule(value, *inherited)
	}
	// The field matched no rule. Under default-ALLOW it is logged; under default-DENY it is
	// masked unless the host named it safe.
	if maskDefaultDeny && !logAllowedFields[strings.ToLower(fieldName)] {
		return "********"
	}
	return value
}

func isNumeric(v any) bool {
	switch v.(type) {
	case float64, float32, int, int32, int64, json.Number:
		return true
	}
	return false
}

// MaskSensitiveDataInJSON recursively masks sensitive fields in a JSON structure.
// Returns a deep copy with sensitive values replaced by "***REDACTED***".
//
// Only the built-in credential keywords (IsSensitiveField) apply here, at any depth of nested
// objects; arrays are copied as they are. It serves configuration.FilterSensitiveData, whose
// readers expect the host's PII rules and default-deny posture NOT to apply (a DENY host's config
// dump would otherwise go blank). A log dump of request or response data goes through
// MaskForLog instead.
func MaskSensitiveDataInJSON(data JSON) JSON {
	return maskSensitiveDataInJSONRecursive(data, "")
}

// MaskForLog returns a deep copy of data with every value masked the way MaskSensitiveValue
// masks it, at every depth: nested objects, arrays, and objects inside arrays all get the same
// treatment, so a body that puts everything under one "params" key is masked the same as a
// flat one. The credential keywords, the host's PII rules (SetMaskRules, SetMaskStrict) and the
// default-deny switch (SetMaskDefaultDeny, SetLogAllowedFields) all apply, each to the leaf
// field's own name.
//
// A key that matches a credential keyword masks whatever it holds, object or array, whole as
// "***REDACTED***". A key that matches a PII rule and holds an object masks it whole as
// "********": there is no
// front or back of a nested object to reveal, and fail-closed is the safer reading. The one
// exception is MaskKindLocation, which walks the object and rounds its numeric leaves. An
// array's elements take the array's key, so {"phone_numbers": ["0812...", "0813..."]} masks each
// number under the rule that matches phone_numbers, and an object inside that array is masked
// whole. A struct, a pointer and a json.RawMessage are walked as the JSON they are written as;
// one that cannot be written as JSON is masked whole as "********".
//
// Use it for anything written to a log; it never changes the data it is given. The debug
// override (dxlib.IsDebug with OverrideShowPasswordOnLog) returns every value raw, as it does
// for every log line; MaskForAnswer is the same walk without it.
func MaskForLog(data JSON) JSON {
	return maskForLogMap(data, nil, showRawOnLog())
}

// MaskForAnswer is MaskForLog for data that leaves the process in an answer: the same walk,
// the same rules, but the debug override (dxlib.IsDebug with OverrideShowPasswordOnLog) is not
// consulted, so what a caller is answered does not depend on a switch meant for an operator
// reading their own log. It never changes the data it is given.
func MaskForAnswer(data JSON) JSON {
	return maskForLogMap(data, nil, false)
}

func maskForLogMap(data map[string]any, inherited *MaskRule, showRaw bool) JSON {
	result := make(JSON, len(data))
	for k, v := range data {
		result[k] = maskForLogValue(k, v, inherited, showRaw)
	}
	return result
}

// maskForLogValue masks one value under the field name key, descending into containers.
// inherited is the location rule of an enclosing key, if any, so the numeric leaves of a
// location object are rounded. showRaw is the debug override as the caller reads it.
func maskForLogValue(key string, v any, inherited *MaskRule, showRaw bool) any {
	switch typed := v.(type) {
	case map[string]any:
		if maskCredentialWhole(key, showRaw) {
			return maskRedacted
		}
		if maskContainerWhole(key, showRaw) {
			return maskFull
		}
		return maskForLogMap(typed, locationRuleFor(key, inherited), showRaw)
	case []any:
		if maskCredentialWhole(key, showRaw) {
			return maskRedacted
		}
		out := make([]any, len(typed))
		for i, e := range typed {
			out[i] = maskForLogValue(key, e, inherited, showRaw)
		}
		return out
	case []map[string]any:
		if maskCredentialWhole(key, showRaw) {
			return maskRedacted
		}
		out := make([]any, len(typed))
		for i, e := range typed {
			out[i] = maskForLogValue(key, e, inherited, showRaw)
		}
		return out
	default:
		if walked, ok := asWalkableContainer(v); ok {
			return maskForLogValue(key, walked, inherited, showRaw)
		}
		if showRaw {
			return v
		}
		plain, ok := asPlainJSON(v)
		if !ok {
			return maskFull
		}
		switch plain.(type) {
		case map[string]any, []any:
			return maskForLogValue(key, plain, inherited, showRaw)
		}
		return maskLeaf(key, plain, inherited, showRaw)
	}
}

// asPlainJSON turns a value that can hold fields but is no map or slice of the
// walk (a struct, a pointer, a map with keys that are not strings, a
// json.RawMessage or another type with its own MarshalJSON) into what
// encoding/json writes for it, so its fields are masked by the names that the
// log shows. A value that is written as one text or number stays as it is; a
// pointer to one, and a json.RawMessage, give the value itself. ok is false
// when the value cannot be written as JSON: its content is then not known to be
// safe.
func asPlainJSON(v any) (plain any, ok bool) {
	rv := reflect.ValueOf(v)
	_, marshals := v.(json.Marshaler)
	switch rv.Kind() {
	case reflect.Struct, reflect.Pointer:
	case reflect.Map:
		if rv.IsNil() {
			return v, true
		}
	default:
		if !marshals {
			return v, true
		}
	}
	if rv.Kind() == reflect.Pointer && rv.IsNil() {
		return v, true
	}
	text, err := json.Marshal(v)
	if err != nil {
		return nil, false
	}
	decoder := json.NewDecoder(bytes.NewReader(text))
	decoder.UseNumber()
	if err := decoder.Decode(&plain); err != nil {
		return nil, false
	}
	switch plain.(type) {
	case map[string]any, []any:
		return plain, true
	}
	if _, raw := v.(json.RawMessage); raw || rv.Kind() == reflect.Pointer {
		return plain, true
	}
	return v, true
}

// asWalkableContainer copies a typed container the walk would otherwise pass to
// maskLeaf whole (map[string]string, map[string][]string, []string, []int...)
// into a map[string]any or []any, so its contents are masked field by field.
// A nil map or slice and []byte stay leaves; asPlainJSON takes a map with keys
// that are not strings.
func asWalkableContainer(v any) (any, bool) {
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Map:
		if rv.IsNil() || rv.Type().Key().Kind() != reflect.String {
			return nil, false
		}
		out := make(map[string]any, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			out[iter.Key().String()] = iter.Value().Interface()
		}
		return out, true
	case reflect.Slice, reflect.Array:
		if rv.Kind() == reflect.Slice && rv.IsNil() {
			return nil, false
		}
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			return nil, false
		}
		out := make([]any, rv.Len())
		for i := range out {
			out[i] = rv.Index(i).Interface()
		}
		return out, true
	default:
		return nil, false
	}
}

// locationRuleFor returns the location rule an object under key passes to its leaves: the
// key's own location rule, else the one already inherited.
func locationRuleFor(key string, inherited *MaskRule) *MaskRule {
	if r, ok := piiRuleFor(key); ok && r.Kind == MaskKindLocation {
		return &r
	}
	return inherited
}

// maskCredentialWhole reports whether a container under key is a credential and so masked as
// one value. showRaw, the debug override as the caller reads it, applies here as it does to
// leaves: true masks nothing.
func maskCredentialWhole(key string, showRaw bool) bool {
	if showRaw {
		return false
	}
	return IsSensitiveField(key)
}

// maskContainerWhole reports whether an object under key is masked as one value: when the key
// is a credential or matches a PII rule of any kind but location, which walks the object and
// rounds its coordinates instead.
func maskContainerWhole(key string, showRaw bool) bool {
	if maskCredentialWhole(key, showRaw) {
		return true
	}
	if showRaw {
		return false
	}
	r, hasRule := piiRuleFor(key)
	return hasRule && r.Kind != MaskKindLocation
}

// maskSensitiveDataInJSONRecursive is the internal recursive implementation.
// The keyPath parameter tracks the full dot-notation path for nested keys.
func maskSensitiveDataInJSONRecursive(data JSON, keyPath string) JSON {
	result := make(JSON)

	for k, v := range data {
		// Build full key path for nested keys
		var fullKey string
		if keyPath == "" {
			fullKey = k
		} else {
			fullKey = keyPath + "." + k
		}

		// Check if this key is sensitive
		if IsSensitiveField(fullKey) || IsSensitiveField(k) {
			result[k] = maskRedacted
			continue
		}

		// Recursively process nested maps
		switch typedValue := v.(type) {
		case map[string]interface{}:
			result[k] = maskSensitiveDataInJSONRecursive(typedValue, fullKey)
		default:
			result[k] = v
		}
	}

	return result
}

// ConvertToBoolFromKV gets value from map by key and converts it to bool
func ConvertToBoolFromKV(kv map[string]any, key string) (bool, error) {
	val, ok := kv[key]
	if !ok {
		return false, errors.Errorf("key '%s' not found in map", key)
	}
	switch v := val.(type) {
	case bool:
		return v, nil
	case int:
		return v != 0, nil
	case int64:
		return v != 0, nil
	case string:
		if v == "" {
			return false, nil
		}
		parsed, err := strconv.ParseBool(v)
		if err != nil {
			return false, errors.Wrap(err, "failed to convert string to bool")
		}
		return parsed, nil
	default:
		return false, errors.Errorf("unexpected value type for bool conversion: %T", val)
	}
}

func IsValuesMatch(a, b any) bool {
	// 1. Two integers are compared as integers: as float64, two ids past 2^53
	// would compare equal.
	ia, okA := exactInteger(a)
	ib, okB := exactInteger(b)
	if okA && okB {
		return ia == ib
	}

	// 2. []byte, the form some drivers return a key column in.
	ba, okA := a.([]byte)
	bb, okB := b.([]byte)
	if okA && okB {
		return bytes.Equal(ba, bb)
	}

	// 3. An integer against a float matches only when the float is that very
	// whole number.
	if okA := isInteger(a); okA {
		if f, ok := ConvertToFloat(b); ok {
			i, err := floatToInt64Exact(f, 64)
			return err == nil && i == ia && math.Abs(f) <= 1<<53
		}
	}
	if okB := isInteger(b); okB {
		if f, ok := ConvertToFloat(a); ok {
			i, err := floatToInt64Exact(f, 64)
			return err == nil && i == ib && math.Abs(f) <= 1<<53
		}
	}

	// 4. Two floats.
	fa, okA := ConvertToFloat(a)
	fb, okB := ConvertToFloat(b)
	if okA && okB {
		return fa == fb
	}

	// 5. Anything else matches only when it is the same comparable value.
	// This ensures "1" (string) != 1 (int); maps and slices never match.
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	if !reflect.TypeOf(a).Comparable() || !reflect.TypeOf(b).Comparable() {
		return false
	}
	return a == b
}

// exactInteger returns an integer value as int64; an unsigned value past
// MaxInt64 is not one.
func exactInteger(v any) (int64, bool) {
	switch t := v.(type) {
	case int:
		return int64(t), true
	case int8:
		return int64(t), true
	case int16:
		return int64(t), true
	case int32:
		return int64(t), true
	case int64:
		return t, true
	case uint:
		return int64(t), uint64(t) <= math.MaxInt64
	case uint8:
		return int64(t), true
	case uint16:
		return int64(t), true
	case uint32:
		return int64(t), true
	case uint64:
		return int64(t), t <= math.MaxInt64
	default:
		return 0, false
	}
}

func isInteger(v any) bool {
	_, ok := exactInteger(v)
	return ok
}

func ConvertToFloat(v any) (float64, bool) {
	switch t := v.(type) {
	case int:
		return float64(t), true
	case int64:
		return float64(t), true
	case float64:
		return t, true
	case float32:
		return float64(t), true
	default:
	}
	return 0, false
}
