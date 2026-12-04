package json

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/utils"
)

// GetString, GetNumber and GetTime put the whole map into their error text
// with %v, so a password or key that sat beside the wanted key was written
// into the error and from there into the log (BUG-073).
func TestGetterErrorsDoNotCarryTheOtherValuesOfTheMap(t *testing.T) {
	kv := utils.JSON{"password": "hunter2-secret", "name": 42, "when": 7, "n": true}
	_, errString := GetString(kv, "name")
	_, errNumber := GetNumber[int64](kv, "n")
	_, errTime := GetTime(kv, "when")
	_, errMissing := GetInt64(kv, "absent")
	for name, err := range map[string]error{"GetString": errString, "GetNumber": errNumber, "GetTime": errTime, "missing": errMissing} {
		if err == nil {
			t.Fatalf("%s: no error", name)
		}
		if strings.Contains(err.Error(), "hunter2-secret") {
			t.Errorf("%s: error carries another key's value: %v", name, err)
		}
	}
	if !strings.Contains(errString.Error(), `"name"`) || !strings.Contains(errString.Error(), "int") {
		t.Errorf("GetString error should name the key and the type it found: %v", errString)
	}
}

// GetNumber turned a float64 into an integer type with a plain conversion:
// 1.5 came back as 1, and a value past the type's range wrapped or came back
// as the minimum, with no error. GetInt64 is what reads row ids (BUG-074).
func TestGetNumberRefusesWhatAnIntegerCannotHold(t *testing.T) {
	refused := map[string]utils.JSON{
		"fraction":          {"k": 1.5},
		"negative fraction": {"k": -0.25},
		"NaN":               {"k": math.NaN()},
		"Inf":               {"k": math.Inf(1)},
		"past int64":        {"k": 1e19},
		"past 2^53":         {"k": float64(1 << 60)},
		"fraction bytes":    {"k": []byte("2.5")},
	}
	for name, kv := range refused {
		if v, err := GetNumber[int64](kv, "k"); err == nil {
			t.Errorf("%s: GetNumber[int64] gave %d and no error", name, v)
		}
	}
	if v, err := GetNumber[int8](utils.JSON{"k": 300.0}, "k"); err == nil {
		t.Errorf("300 as int8: got %d and no error", v)
	}
	if v, err := GetNumber[int32](utils.JSON{"k": float64(math.MaxInt32) + 1}, "k"); err == nil {
		t.Errorf("MaxInt32+1 as int32: got %d and no error", v)
	}

	accepted := []struct {
		kv   utils.JSON
		want int64
	}{
		{utils.JSON{"k": 42.0}, 42},
		{utils.JSON{"k": -7.0}, -7},
		{utils.JSON{"k": float64(1 << 53)}, 1 << 53},
		{utils.JSON{"k": []byte("9007199254740993")}, 9007199254740993},
		{utils.JSON{"k": []byte("1234.0")}, 1234},
		{utils.JSON{"k": int64(math.MaxInt64)}, math.MaxInt64},
		{utils.JSON{"k": 12}, 12},
		{utils.JSON{"k": int32(-12)}, -12},
	}
	for _, tc := range accepted {
		got, err := GetNumber[int64](tc.kv, "k")
		if err != nil || got != tc.want {
			t.Errorf("%#v: got %d, %v; want %d", tc.kv["k"], got, err, tc.want)
		}
	}
	if v, err := GetNumber[int8](utils.JSON{"k": int64(300)}, "k"); err == nil {
		t.Errorf("int64 300 as int8: got %d and no error", v)
	}
	if v, err := GetNumber[float64](utils.JSON{"k": 1.5}, "k"); err != nil || v != 1.5 {
		t.Errorf("1.5 as float64: got %v, %v", v, err)
	}
	if v, err := GetNumber[float64](utils.JSON{"k": int64(3)}, "k"); err != nil || v != 3 {
		t.Errorf("int64 3 as float64: got %v, %v", v, err)
	}
}

// GetNumberWithDefault read only a float64, so a value the map held as the
// very type asked for (an int64 from a driver) came back as the default, and
// a fraction was truncated (BUG-074).
func TestGetNumberWithDefaultReadsEveryNumberGetNumberReads(t *testing.T) {
	if v := GetNumberWithDefault[int64](utils.JSON{"k": int64(5)}, "k", 9); v != 5 {
		t.Errorf("int64 5: got %d, want 5", v)
	}
	if v, _ := GetInt64WithDefault(utils.JSON{"k": int64(5)}, "k", 9); v != 5 {
		t.Errorf("GetInt64WithDefault int64 5: got %d, want 5", v)
	}
	if v := GetNumberWithDefault[int64](utils.JSON{"k": 1.5}, "k", 9); v != 9 {
		t.Errorf("1.5: got %d, want the default 9", v)
	}
	if v := GetNumberWithDefault[int64](utils.JSON{}, "k", 9); v != 9 {
		t.Errorf("missing: got %d, want the default 9", v)
	}
}

// DeepMerge into a nil map panicked: the typed nil map took the map branch
// and was written to (BUG-075).
func TestDeepMergeIntoANilMap(t *testing.T) {
	var target utils.JSON
	got := DeepMerge(target, utils.JSON{"a": 1})
	if got["a"] != 1 {
		t.Fatalf("got %v, want a=1", got)
	}
	if got := DeepMerge(nil, nil); len(got) != 0 {
		t.Fatalf("nil, nil: got %v", got)
	}
}

func TestGetTimeStillReadsTimesAndRFC3339(t *testing.T) {
	now := time.Date(2026, 12, 4, 1, 2, 3, 0, time.UTC)
	if v, err := GetTime(utils.JSON{"t": now}, "t"); err != nil || !v.Equal(now) {
		t.Errorf("time.Time: %v, %v", v, err)
	}
	if v, err := GetTime(utils.JSON{"t": "2026-12-04T01:02:03Z"}, "t"); err != nil || !v.Equal(now) {
		t.Errorf("RFC3339: %v, %v", v, err)
	}
}
