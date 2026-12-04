package redis

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/donnyhardyanto/dxlib/configuration"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-099: pool settings in a configuration file are float64 after JSON
// decoding; they used to be read as int only, so they were dropped.
func TestRedisPoolSettingsFromJSONConfiguration(t *testing.T) {
	var block utils.JSON
	if err := json.Unmarshal([]byte(`{
		"pool-json": {"address": "127.0.0.1:1", "database_index": 3,
			"pool_size": 25, "min_idle_conns": 4, "max_conn_age_minutes": 30, "idle_timeout_minutes": 7},
		"pool-bad": {"address": "127.0.0.1:1", "database_index": 0,
			"pool_size": 2.5, "min_idle_conns": -1}
	}`), &block); err != nil {
		t.Fatal(err)
	}
	configuration.Manager.NewIfNotExistConfiguration("redis", "redis.json", "json", false, false, block, nil)

	r := &DXRedis{NameId: "pool-json", Context: context.Background()}
	if err := r.ApplyFromConfiguration(); err != nil {
		t.Fatalf("ApplyFromConfiguration: %v", err)
	}
	if r.DatabaseIndex != 3 || r.PoolSize != 25 || r.MinIdleConns != 4 || r.MaxConnAgeMinutes != 30 || r.IdleTimeoutMinutes != 7 {
		t.Fatalf("pool settings not taken from the JSON configuration: db=%d pool=%d minIdle=%d maxAge=%d idle=%d",
			r.DatabaseIndex, r.PoolSize, r.MinIdleConns, r.MaxConnAgeMinutes, r.IdleTimeoutMinutes)
	}

	bad := &DXRedis{NameId: "pool-bad", Context: context.Background()}
	if err := bad.ApplyFromConfiguration(); err != nil {
		t.Fatalf("ApplyFromConfiguration with unusable pool settings: %v", err)
	}
	if bad.PoolSize != 0 || bad.MinIdleConns != 0 {
		t.Fatalf("an unusable pool setting was used: pool=%d minIdle=%d", bad.PoolSize, bad.MinIdleConns)
	}
}
