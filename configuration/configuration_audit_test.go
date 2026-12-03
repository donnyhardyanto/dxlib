package configuration

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/utils"
)

// A secret inside an array (a list of upstreams, each with its own password)
// is masked in the dump, and the configuration itself keeps the real value.
// FilterSensitiveData did not walk arrays, so ShowToLog printed those
// passwords at every start (BUG-053).
func TestFilterSensitiveDataMasksSecretsInsideArrays(t *testing.T) {
	data := utils.JSON{
		"upstreams": []any{
			map[string]any{"host": "a.example.test", "password": "hunter2"},
			map[string]any{"host": "b.example.test", "auth": map[string]any{"api_key": "k-123"}},
		},
	}
	c := &DXConfiguration{NameId: "t", Data: &data}
	got := c.AsNonSensitiveString()
	for _, secret := range []string{"hunter2", "k-123"} {
		if strings.Contains(got, secret) {
			t.Errorf("the dump shows %q:\n%s", secret, got)
		}
	}
	if !strings.Contains(got, "a.example.test") {
		t.Errorf("the dump lost a value that is not secret:\n%s", got)
	}
	first := data["upstreams"].([]any)[0].(map[string]any)
	if first["password"] != "hunter2" {
		t.Errorf("filtering changed the configuration itself: password = %v", first["password"])
	}
}

// GetInt and GetInt64 read a whole number however the file format decoded it:
// JSON gives float64, YAML gives int. Before, GetInt failed on every JSON file
// and GetInt64 on every JSON and YAML file (BUG-054).
func TestGetIntReadsJSONAndYAMLNumbers(t *testing.T) {
	jsonData, err := (&DXConfiguration{}).ByteArrayJSONToJSON([]byte(`{"a":{"port":8080,"big":4000000000,"frac":1.5}}`))
	if err != nil {
		t.Fatal(err)
	}
	yamlData, err := (&DXConfiguration{}).ByteArrayYAMLToJSON([]byte("a:\n  port: 8080\n  big: 4000000000\n  frac: 1.5\n"))
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]utils.JSON{"json": jsonData, "yaml": yamlData} {
		c := &DXConfiguration{NameId: name, Data: &data}
		if v, err := c.GetInt("a.port"); err != nil || v != 8080 {
			t.Errorf("%s GetInt(a.port) = %v, %v; want 8080", name, v, err)
		}
		if v, err := c.GetInt64("a.big"); err != nil || v != 4000000000 {
			t.Errorf("%s GetInt64(a.big) = %v, %v; want 4000000000", name, v, err)
		}
		if _, err := c.GetInt("a.frac"); err == nil {
			t.Errorf("%s GetInt(a.frac) accepted 1.5", name)
		}
	}
}
