package utils

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

type maskTestCard struct {
	Phone    string         `json:"phone"`
	Password string         `json:"password"`
	City     string         `json:"city"`
	Next     *maskTestCard  `json:"next,omitempty"`
	Extra    map[string]any `json:"extra,omitempty"`
}

type maskTestWriter struct{ secret string }

func (w maskTestWriter) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"password": w.secret})
}

// BUG-199: MaskForLog gave a struct, a pointer and a json.RawMessage to the leaf
// masker as one value, so under a key with no rule a password in it was logged.
func TestMaskForLogWalksStructsPointersAndRawJSON(t *testing.T) {
	resetMaskState(t)
	SetMaskRules(map[string]MaskRule{"phone": {Front: 2, Back: 2}, "place": {Kind: MaskKindLocation}})
	card := maskTestCard{Phone: "081234567890", Password: "hunter2", City: "Bandung", Next: &maskTestCard{Password: "hunter2"}, Extra: map[string]any{"password": "hunter2"}}
	phone, latitude := "081234567890", -6.914744
	cyclic := &maskTestCard{Password: "hunter2"}
	cyclic.Next = cyclic
	in := JSON{
		"a struct":             card,
		"a pointer":            &card,
		"structs":              []maskTestCard{card},
		"structs by name":      map[string]*maskTestCard{"x": &card},
		"structs by number":    map[int]maskTestCard{7: card},
		"raw JSON":             json.RawMessage(`{"phone":"081234567890","password":"hunter2"}`),
		"a pointer to a map":   &map[string]any{"password": "hunter2"},
		"its own JSON":         maskTestWriter{secret: "hunter2"},
		"raw that is not JSON": json.RawMessage(`password=hunter2`),
		"not JSON at all":      struct{ Password, C any }{"hunter2", make(chan int)},
		"its own next":         cyclic,
		"phone":                &phone,
		"place":                map[string]any{"lat": &latitude},
	}
	for name, mask := range map[string]func(JSON) JSON{"MaskForLog": MaskForLog, "MaskForAnswer": MaskForAnswer} {
		out := mask(in)
		for key := range in {
			text, err := json.Marshal(out[key])
			if err != nil {
				t.Errorf("%s, %s: %v", name, key, err)
			}
			if s := string(text); strings.Contains(s, "hunter2") || strings.Contains(s, "081234567890") || strings.Contains(s, "914744") {
				t.Errorf("%s, %s is not masked: %s", name, key, s)
			}
		}
		got, _ := out["a struct"].(JSON)
		if got["phone"] != "08***90" || got["password"] != maskRedacted || got["city"] != "Bandung" {
			t.Errorf("%s: a struct = %#v", name, out["a struct"])
		}
		if out["phone"] != "08***90" {
			t.Errorf("%s: phone = %#v", name, out["phone"])
		}
	}
	if card.Password != "hunter2" || card.Next.Password != "hunter2" {
		t.Error("MaskForLog changed its input")
	}
}

func TestMaskForLogKeepsAPlainValue(t *testing.T) {
	resetMaskState(t)
	now, n := time.Unix(1700000000, 0), 5
	var none *maskTestCard
	in := JSON{"at": now, "n": n, "big": int64(math.MaxInt64), "bytes": []byte("b"), "nothing": nil, "none": none, "raw": json.RawMessage(`12345678901234567890`), "count": &n}
	out := MaskForLog(in)
	for _, key := range []string{"at", "n", "big", "bytes", "nothing", "none"} {
		if !reflect.DeepEqual(out[key], in[key]) {
			t.Errorf("%s: got %#v, want %#v", key, out[key], in[key])
		}
	}
	for key := range in {
		want, _ := json.Marshal(in[key])
		if got, _ := json.Marshal(out[key]); string(got) != string(want) {
			t.Errorf("%s: %s, want %s", key, got, want)
		}
	}
}
