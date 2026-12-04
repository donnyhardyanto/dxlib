package utils

import "testing"

// MaskForLog walked only map[string]any, []any and []map[string]any. A
// map[string]string (how a map-string-string parameter or a header map is
// held) or a []string under a plain key was handed to the leaf masker as one
// value, and under default-allow a password inside it was logged as it was
// (BUG-076).
func TestMaskForLog_WalksTypedMapsAndSlices(t *testing.T) {
	resetMaskState(t)
	SetMaskRules(map[string]MaskRule{"phone": {Front: 2, Back: 2}})

	in := JSON{
		"params": map[string]string{"username": "budi", "password": "hunter2"},
		"nested": map[string]any{"extra": map[string][]string{"api_token": {"tok-1"}, "phone": {"081234567890"}}},
		"phone":  []string{"081234567890", "081398765432"},
		"raw":    []byte("bytes stay a leaf"),
	}
	out := MaskForLog(in)

	params, ok := out["params"].(JSON)
	if !ok {
		t.Fatalf("params: got %T, want a walked map", out["params"])
	}
	if params["password"] != "***REDACTED***" || params["username"] != "budi" {
		t.Errorf("params: got %v", params)
	}
	tokens := out["nested"].(JSON)["extra"].(JSON)
	if tokens["api_token"] != "***REDACTED***" {
		t.Errorf("api_token: got %v", tokens["api_token"])
	}
	phones := out["phone"].([]any)
	if phones[0] != "08***90" || phones[1] != "08***32" {
		t.Errorf("phone: got %v", phones)
	}
	if _, isBytes := out["raw"].([]byte); !isBytes {
		t.Errorf("raw: got %T, want []byte left as a leaf", out["raw"])
	}
	if in["params"].(map[string]string)["password"] != "hunter2" {
		t.Error("MaskForLog changed its input")
	}
}
