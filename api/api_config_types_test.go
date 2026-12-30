package api

import (
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"

	dxlibConfiguration "github.com/donnyhardyanto/dxlib/configuration"
	"github.com/donnyhardyanto/dxlib/utils"
)

// configTypesAPI applies a configuration whose API block is block to a new API.
func configTypesAPI(t *testing.T, block utils.JSON) *DXAPI {
	t.Helper()
	const configurationNameId, name = "api-types-test", "types"
	data := utils.JSON{name: block}
	dxlibConfiguration.Manager.Configurations[configurationNameId] = &dxlibConfiguration.DXConfiguration{NameId: configurationNameId, Data: &data}
	a, err := Manager.NewAPI(name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		delete(dxlibConfiguration.Manager.Configurations, configurationNameId)
		delete(Manager.APIs, name)
	})
	if err := a.ApplyConfigurations(configurationNameId); err != nil {
		t.Fatal(err)
	}
	return a
}

// configBoolSettings are the settings that are true or false, each with the
// field it sets.
var configBoolSettings = map[string]func(a *DXAPI) bool{
	"enable-browser-security-headers": func(a *DXAPI) bool { return a.EnableBrowserSecurityHeaders },
	"problem-details":                 func(a *DXAPI) bool { return a.ProblemDetailsEnabled },
	"omit-server-error-cause":         func(a *DXAPI) bool { return a.OmitServerErrorCause },
	"echo-raw-request":                func(a *DXAPI) bool { return a.EchoRawRequest },
}

// configTimeoutSettings are the timeouts, each with the field it sets.
var configTimeoutSettings = map[string]func(a *DXAPI) int{
	"writetimeout-sec":     func(a *DXAPI) int { return a.WriteTimeoutSec },
	"readtimeout-sec":      func(a *DXAPI) int { return a.ReadTimeoutSec },
	"shutdown-timeout-sec": func(a *DXAPI) int { return a.ShutdownTimeoutSec },
}

// ApplyConfigurations reads every form utils/json reads: a true or false may
// also be a number or one of the texts GetBool knows, and an absent key gives
// the default.
func TestApplyConfigurationsReadsItsSettings(t *testing.T) {
	apply := func(t *testing.T, key string, value any) *DXAPI {
		return configTypesAPI(t, utils.JSON{"address": "127.0.0.1:0", key: value})
	}
	for key, field := range configBoolSettings {
		for _, c := range []struct {
			name  string
			value any
			want  bool
		}{
			{"true", true, true},
			{"false", false, false},
			{"text true", "true", true},
			{"text True", "True", true},
			{"text on", "on", true},
			{"text false", "false", false},
			{"text off", "off", false},
			{"JSON number 1", float64(1), true},
			{"JSON number 0", float64(0), false},
			{"YAML number 1", 1, true},
		} {
			t.Run(key+"/"+c.name, func(t *testing.T) {
				if got := field(apply(t, key, c.value)); got != c.want {
					t.Errorf("%s = %v gives %v, want %v", key, c.value, got, c.want)
				}
			})
		}
	}
	for key, field := range configTimeoutSettings {
		for name, value := range map[string]any{"JSON number": float64(30), "YAML number": 30} {
			t.Run(key+"/"+name, func(t *testing.T) {
				if got := field(apply(t, key, value)); got != 30 {
					t.Errorf("%s = %v gives %d, want 30", key, value, got)
				}
			})
		}
	}
	for _, value := range []string{"https://example.com/problems/", ""} {
		t.Run("problem-type-base-uri/"+value, func(t *testing.T) {
			if got := apply(t, "problem-type-base-uri", value).ProblemTypeBaseURI; got != value {
				t.Errorf("ProblemTypeBaseURI = %q, want %q", got, value)
			}
		})
	}
	t.Run("absent", func(t *testing.T) {
		a := configTypesAPI(t, utils.JSON{"address": "127.0.0.1:0"})
		for key, field := range configBoolSettings {
			if field(a) {
				t.Errorf("%s absent gives true, want false", key)
			}
		}
		if a.WriteTimeoutSec != DXAPIDefaultWriteTimeoutSec || a.ReadTimeoutSec != DXAPIDefaultReadTimeoutSec {
			t.Errorf("timeouts absent give %d and %d, want the defaults", a.WriteTimeoutSec, a.ReadTimeoutSec)
		}
		if a.ShutdownTimeoutSec != 0 {
			t.Errorf("shutdown-timeout-sec absent gives %d, want 0", a.ShutdownTimeoutSec)
		}
		if a.ProblemTypeBaseURI != "" {
			t.Errorf("ProblemTypeBaseURI absent = %q, want empty", a.ProblemTypeBaseURI)
		}
	})
}

// A setting whose value cannot be read stops the process at the start, with
// the key and the type named. Dropped, it would leave a security setting off
// without a message. Each check runs in a child process, because the fatal log
// exits.
func TestApplyConfigurationsRefusesASettingOfAnotherType(t *testing.T) {
	const flag = "DXLIB_API_TYPES_CRASH_CHILD"
	const otherSetting, badText = "value-of-another-key", "unreadable-text"

	type wrongValue struct {
		name     string
		value    any
		typeName string
	}
	array := wrongValue{"array", []any{true}, "[]interface {}"}
	object := wrongValue{"object", utils.JSON{"value": badText}, "map[string]interface {}"}
	null := wrongValue{"null", nil, "<nil>"}
	boolean := wrongValue{"bool", true, "bool"}

	type refusal struct {
		key, expected string
		wrongValue
	}
	negative := wrongValue{"negative", float64(-1), ""}
	cases := map[string]refusal{}
	add := func(key, expected string, values ...wrongValue) {
		for _, v := range values {
			cases[key+"/"+v.name] = refusal{key, expected, v}
		}
	}
	for key := range configBoolSettings {
		add(key, "EXPECTED_TRUE_OR_FALSE", array, object, null, wrongValue{"text", badText, "string"})
	}
	for key := range configTimeoutSettings {
		add(key, "EXPECTED_WHOLE_NUMBER", array, object, null, boolean,
			wrongValue{"text", badText, "string"},
			wrongValue{"number as text", "30", "string"},
			wrongValue{"fraction", 1.5, "float64"})
	}
	cases["shutdown-timeout-sec/negative"] = refusal{"shutdown-timeout-sec", "EXPECTED_ZERO_OR_MORE", negative}
	add("problem-type-base-uri", "EXPECTED_TEXT", array, object, null, boolean, wrongValue{"number", float64(1), "float64"})

	if child := os.Getenv(flag); child != "" {
		c, ok := cases[child]
		if !ok {
			t.Fatalf("no case %q", child)
		}
		configTypesAPI(t, utils.JSON{"address": "127.0.0.1:0", "another-key": otherSetting, c.key: c.value})
		// Reaching here means the process did not exit; make that visible.
		t.Log("APPLY_CONFIGURATIONS_RETURNED_INSTEAD_OF_EXITING")
		os.Exit(3)
	}

	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestApplyConfigurationsRefusesASettingOfAnotherType$", "-test.v")
			cmd.Env = append(os.Environ(), flag+"="+name)
			out, err := cmd.CombinedOutput()
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) {
				t.Fatalf("child did not exit with a failure status (err=%v); output:\n%s", err, out)
			}
			if code := exitErr.ExitCode(); code != 1 {
				t.Errorf("child exit code %d, want 1 (the fatal-log exit); output:\n%s", code, out)
			}
			reason := "WRONG_TYPE:" + c.typeName
			if c.typeName == "" { // the type is right, the value is not
				reason = "OUT_OF_RANGE"
			}
			want := "API_CONFIG_ERROR:api-types-test.types/" + c.key + ":" + reason + ":" + c.expected
			if !strings.Contains(string(out), want) {
				t.Errorf("child output does not carry %q:\n%s", want, out)
			}
			for _, secret := range []string{otherSetting, badText} {
				if strings.Contains(string(out), secret) {
					t.Errorf("child output prints the configured value %q:\n%s", secret, out)
				}
			}
		})
	}
}
