package redis

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/utils"
)

// A sentinel_addresses value of another type (a number, an object, a list
// holding a non-string) was read as no sentinel, so the client went to a
// single node without a word.

func TestSentinelAddressesAcceptedForms(t *testing.T) {
	setRedisConfiguration(t, utils.JSON{
		"csv":    utils.JSON{"address": "127.0.0.1:1", "database_index": 0, "sentinel_master_name": "m", "sentinel_addresses": "a:1, b:2"},
		"list":   utils.JSON{"address": "127.0.0.1:1", "database_index": 0, "sentinel_master_name": "m", "sentinel_addresses": []any{"a:1", "b:2"}},
		"absent": utils.JSON{"address": "127.0.0.1:1", "database_index": 0},
	})
	for name, wantSentinel := range map[string]bool{"csv": true, "list": true, "absent": false} {
		r := newTestManager().NewRedis(name, false, false)
		if err := r.ApplyFromConfiguration(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if r.HasSentinel != wantSentinel {
			t.Errorf("%s: HasSentinel = %v, want %v (addresses %v)", name, r.HasSentinel, wantSentinel, r.SentinelAddresses)
		}
		if wantSentinel && strings.Join(r.SentinelAddresses, ",") != "a:1,b:2" {
			t.Errorf("%s: addresses %v, want [a:1 b:2]", name, r.SentinelAddresses)
		}
	}
}

func TestSentinelAddressesWrongTypeIsReported(t *testing.T) {
	cases := map[string]struct {
		value any
		want  string
	}{
		"number":             {value: float64(26379), want: "the value has type float64"},
		"object":             {value: utils.JSON{"a": "b"}, want: "the value has type map[string]interface {}"},
		"non-string in list": {value: []any{"a:1", float64(2)}, want: "item 1 has type float64"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			setRedisConfiguration(t, utils.JSON{"bad": utils.JSON{"address": "127.0.0.1:1", "database_index": 0, "sentinel_master_name": "m", "sentinel_addresses": c.value}})
			r := newTestManager().NewRedis("bad", false, false)
			err := r.ApplyFromConfiguration()
			if err == nil {
				t.Fatalf("no error; HasSentinel = %v, addresses %v", r.HasSentinel, r.SentinelAddresses)
			}
			for _, w := range []string{"SENTINEL_ADDRESSES_WRONG_TYPE", "redis.bad.sentinel_addresses", c.want, "allowed: a comma-separated string or a list of strings"} {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("err = %v, does not name %q", err, w)
				}
			}
		})
	}
}
