package json

import (
	"encoding/json"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
)

type Number interface {
	int | int8 | int16 | int32 | int64 | float32 | float64
}

func Encapsulate(envelopeName string, data utils.JSON) utils.JSON {
	if envelopeName == "" {
		return data
	}
	return utils.JSON{envelopeName: data}
}

func PrettyPrint(v utils.JSON) (string, error) {
	vAsString, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		// The data can hold a secret: it goes neither to the standard output
		// nor into the error.
		return "", errors.Wrap(err, "cannot write the data as JSON")
	}
	return string(vAsString), nil
}

// MarshalableMerge merges the two JSON-marshalable values x1 and x2,
// preferring x1 over x2 except where x1 and x2 are
// JSON objects, in which case the keys from both objects
// are included and their values merged recursively.
//
// It returns an error if x1 or x2 cannot be JSON-marshaled.
func MarshalableMerge(x1, x2 any) (any, error) {
	data1, err := json.Marshal(x1)
	if err != nil {
		return nil, err
	}
	data2, err := json.Marshal(x2)
	if err != nil {
		return nil, err
	}
	var j1 any
	err = json.Unmarshal(data1, &j1)
	if err != nil {
		return nil, err
	}
	var j2 any
	err = json.Unmarshal(data2, &j2)
	if err != nil {
		return nil, err
	}
	return anyMerge(j1, j2), nil
}

// DeepMerge merges x2 into x1 in place and returns x1. A nil x1 gets a new map,
// so the merge never writes to a nil map.
func DeepMerge(x1, x2 utils.JSON) utils.JSON {
	if x1 == nil {
		x1 = utils.JSON{}
	}
	return anyMerge(x1, x2).(utils.JSON)
}

func anyMerge(newerValue, olderValue any) any {
	switch x1 := newerValue.(type) {
	case utils.JSON:
		x2, ok := olderValue.(utils.JSON)
		if !ok {
			return x1
		}
		for k, v3 := range x2 {
			if v1, ok := x1[k]; ok {
				x1[k] = anyMerge(v1, v3)
			} else {
				x1[k] = v3
			}
		}
	case nil:
		// anyMerge(nil, map[string]interface{...}) -> map[string]interface{...}
		x2, ok := olderValue.(utils.JSON)
		if ok {
			return x2
		}
	default:
	}
	return newerValue
}

func DeepMerge2(x1, x2 utils.JSON) utils.JSON {
	return anyMerge2(x1, x2).(utils.JSON)
}

func anyMerge2(newerValue, olderValue any) any {
	x1, isMap1 := newerValue.(utils.JSON)
	x2, isMap2 := olderValue.(utils.JSON)

	// Case 1: Both are maps, perform a deep merge into a new map.
	if isMap1 && isMap2 {
		// Start with a deep copy of the newer map to ensure no mutation of the original.
		out := Copy(x1)

		// Merge keys from the older map into our new map.
		for k, v2 := range x2 {
			if v1, ok := out[k]; ok {
				// Key exists in both, so we recurse.
				out[k] = anyMerge2(v1, v2)
			} else {
				// Key only exists in the older map, so add it.
				out[k] = v2
			}
		}
		return out
	}

	// Case 2: newerValue is nil, and olderValue is a map. Return the older map.
	// This is safe as we don't mutate our inputs.
	if newerValue == nil && isMap2 {
		return x2
	}

	// Case 3: In all other scenarios, the newerValue takes precedence.
	// We return it directly. This function has fulfilled its contract of not
	// mutating its inputs.
	return newerValue
}

func GetBool(kv utils.JSON, k string) (bool, error) {
	val, exists := kv[k]
	if !exists {
		return false, errors.Errorf("key %q not found", k)
	}

	switch v := val.(type) {
	case bool:
		return v, nil
	// One numeric type per clause, deliberately. A multi-type case clause leaves
	// `v` with its interface type, so `v != 0` compared an interface against the
	// untyped constant 0 -- which defaults to int -- and any(int64(0)) is never
	// equal to any(int(0)). GetBool therefore returned true for zero on every
	// width except plain int, which is what every driver returns for an INT
	// column and what encoding/json returns for a JSON number.
	case int:
		return v != 0, nil
	case int8:
		return v != 0, nil
	case int16:
		return v != 0, nil
	case int32:
		return v != 0, nil
	case int64:
		return v != 0, nil
	case float32:
		return v != 0, nil
	case float64:
		return v != 0, nil
	case string:
		switch strings.ToLower(v) {
		case "true", "1", "yes", "on":
			return true, nil
		case "false", "0", "no", "off":
			return false, nil
		default:
		}
	default:
	}

	return false, errors.Errorf("cannot convert the %T value of key %q to bool", val, k)
}

func GetBoolWithDefault(kv utils.JSON, k string, defaultValue bool) bool {
	v, err := GetBool(kv, k)
	if err != nil {
		return defaultValue
	}
	return v
}

// getterError reports why kv[k] could not be read as want. It names the key and
// the type it found, never a value: the map can hold credentials beside k.
func getterError(kv utils.JSON, k string, want any) error {
	raw, exists := kv[k]
	if !exists {
		return errors.Errorf("can not get %q as %T: key not found", k, want)
	}
	return errors.Errorf("can not get %q as %T: the value is a %T", k, want, raw)
}

func GetString(kv utils.JSON, k string) (v string, err error) {
	switch x := kv[k].(type) {
	case []uint8:
		return string(x), nil
	case string:
		return x, nil
	default:
		return "", getterError(kv, k, v)
	}
}

// GetNumber reads kv[k] as A. It takes A itself, any Go integer or float type,
// a float64 (what encoding/json decodes a number into) and the decimal text of
// a number as []byte (what database drivers hand back). A value A cannot hold
// exactly is refused, never truncated or wrapped: a fraction, NaN or an
// infinity for an integer type, a value outside A's range, and a float64 past
// 2^53 for an integer type (it has already lost digits).
func GetNumber[A Number](kv utils.JSON, k string) (v A, err error) {
	raw, exists := kv[k]
	if !exists {
		return 0, getterError(kv, k, v)
	}
	if a, ok := raw.(A); ok {
		return a, nil
	}
	switch x := raw.(type) {
	case []uint8:
		return parseNumber[A](k, string(x))
	case float64:
		return numberFromFloat[A](k, x)
	case float32:
		return numberFromFloat[A](k, float64(x))
	case int:
		return numberFromInt[A](k, int64(x))
	case int8:
		return numberFromInt[A](k, int64(x))
	case int16:
		return numberFromInt[A](k, int64(x))
	case int32:
		return numberFromInt[A](k, int64(x))
	case int64:
		return numberFromInt[A](k, x)
	default:
		return 0, getterError(kv, k, v)
	}
}

// integerBits returns the width of A when A is an integer type, else 0.
func integerBits[A Number]() int {
	var zero A
	switch any(zero).(type) {
	case int8:
		return 8
	case int16:
		return 16
	case int32:
		return 32
	case int64:
		return 64
	case int:
		return strconv.IntSize
	default:
		return 0
	}
}

func numberFromInt[A Number](k string, x int64) (A, error) {
	bits := integerBits[A]()
	if bits == 0 {
		return A(x), nil
	}
	if bits < 64 {
		limit := int64(1) << (bits - 1)
		if x < -limit || x >= limit {
			var zero A
			return 0, errors.Errorf("can not get %q as %T: %d is out of range", k, zero, x)
		}
	}
	return A(x), nil
}

func numberFromFloat[A Number](k string, f float64) (A, error) {
	bits := integerBits[A]()
	if bits == 0 {
		return A(f), nil
	}
	var zero A
	if math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) {
		return 0, errors.Errorf("can not get %q as %T: %v is not a whole number", k, zero, f)
	}
	if math.Abs(f) > 1<<53 {
		return 0, errors.Errorf("can not get %q as %T: %v is past 2^53 and may have lost digits; send it as text", k, zero, f)
	}
	// 2^(bits-1) is exact as a float64, so the bound is checked without rounding.
	limit := math.Ldexp(1, bits-1)
	if f < -limit || f >= limit {
		return 0, errors.Errorf("can not get %q as %T: %v is out of range", k, zero, f)
	}
	return A(f), nil
}

func parseNumber[A Number](k string, s string) (A, error) {
	var zero A
	bits := integerBits[A]()
	if bits != 0 {
		if n, err := strconv.ParseInt(s, 10, bits); err == nil {
			return A(n), nil
		}
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, errors.Errorf("can not get %q as %T: the text is not a number", k, zero)
	}
	if bits != 0 && math.Abs(f) > 1<<53 {
		return 0, errors.Errorf("can not get %q as %T: the text is out of range", k, zero)
	}
	return numberFromFloat[A](k, f)
}

// GetNumberWithDefault is GetNumber, with defaultValue in place of any error.
func GetNumberWithDefault[A Number](kv utils.JSON, k string, defaultValue A) (v A) {
	y, err := GetNumber[A](kv, k)
	if err != nil {
		return defaultValue
	}
	return y
}

func GetInt64(kv utils.JSON, k string) (v int64, err error) {
	var a int64
	a, err = GetNumber[int64](kv, k)
	if err != nil {
		return 0, err
	}
	return a, err
}

func MustGetInt64(kv utils.JSON, k string) (v int64) {
	a, err := GetInt64(kv, k)
	if err != nil {
		panic(err)
	}
	return a
}

func GetInt64WithDefault(kv utils.JSON, k string, defaultValue int64) (v int64, err error) {
	var a int64
	a = GetNumberWithDefault(kv, k, defaultValue)
	return a, err
}

func GetInt(kv utils.JSON, k string) (v int, err error) {
	a, err := GetNumber[int](kv, k)
	if err != nil {
		return 0, err
	}
	return a, err
}

func GetFloat32(kv utils.JSON, k string) (v float32, err error) {
	a, err := GetNumber[float32](kv, k)
	if err != nil {
		return 0, err
	}
	return a, err
}

func GetFloat64(kv utils.JSON, k string) (v float64, err error) {
	a, err := GetNumber[float64](kv, k)
	if err != nil {
		return 0, err
	}
	return a, err
}

func GetIntWithDefault(kv utils.JSON, k string, defaultValue int) (v int, err error) {
	a := GetNumberWithDefault(kv, k, defaultValue)
	return a, err
}

func GetTime(kv utils.JSON, k string) (v time.Time, err error) {
	var z time.Time
	switch kv[k].(type) {
	case time.Time:
		z = kv[k].(time.Time)
	case string:
		z, err = time.Parse(time.RFC3339, kv[k].(string))
		if err != nil {
			return time.Time{}, err
		}
	default:
		return time.Time{}, getterError(kv, k, v)
	}
	return z, nil
}

func ReplaceMergeMap(m1 utils.JSON, m2 utils.JSON) utils.JSON {
	for i, e := range m2 {
		m1[i] = e
	}
	return m1
}

func Copy(m utils.JSON) utils.JSON {
	cp := make(utils.JSON)
	for k, v := range m {
		vm, ok := v.(utils.JSON)
		if ok {
			cp[k] = Copy(vm)
		} else {
			cp[k] = v
		}
	}
	return cp
}

func MapStringStringCopy(m map[string]string) map[string]string {
	cp := make(map[string]string)
	for k, v := range m {
		cp[k] = v
	}
	return cp
}

func ResponseBodyToJSON(r *http.Response) (utils.JSON, error) {
	v := utils.JSON{}
	bodyAll, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}

	err = json.Unmarshal(bodyAll, &v)
	if err != nil {
		return nil, err
	}

	return v, nil
}

func GetValueWithFieldPathString(fieldPath string, data utils.JSON) (any, error) {
	path := strings.Split(fieldPath, ".")
	d := data
	var r any
	var ok bool
	for i, v := range path {
		r, ok = d[v]
		if !ok {
			err := errors.Errorf("GetValueWithFieldPathString: Part %d:'%s' from %s not found ", i, v, fieldPath)
			return nil, err
		}
		switch r.(type) {
		case utils.JSON:
			d = r.(utils.JSON)
		default:
			d = utils.JSON{}
		}
	}
	return r, nil
}

func getValueByFieldPathMap(dataPath utils.JSON, data utils.JSON) (r any, err error) {
	var d any
	var ok bool
	for k, v := range dataPath {
		d, ok = data[k]
		if !ok {
			return nil, errors.Errorf("path not valid %s", k)
		}
		switch v.(type) {
		case utils.JSON:
			switch d.(type) {
			case utils.JSON:
				r, err = getValueByFieldPathMap(v.(utils.JSON), d.(utils.JSON))

			default:
				return nil, errors.Errorf("type does not match v=%T with d=%T", v, d)
			}
		default:
			return d, nil
		}
	}
	return d, nil
}
