package login_system

import (
	"context"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/log"
)

// A StorageType or DeviceInstanceType value that no switch handles used to be
// silent: Start returned nil and started nothing, GetOrCreate panicked on a nil
// LoginSystem in Start before it stored anything, and a register kicked no older session.

func TestStartRefusesAnUnknownStorage(t *testing.T) {
	l := &LoginSystem{
		TenantId: 7,
		Storage:  StorageType(99),
		Log:      log.NewLog(nil, context.Background(), "login-system-unknown-storage-test"),
	}
	err := l.Start()
	if err == nil {
		t.Fatal("Start with StorageType 99 returned nil")
	}
	for _, want := range []string{"LoginSystem.Start", "tenant 7", "unknown StorageType 99", "RedisOnly (0)", "RedisWithDB (1)", "DBOnly (2)"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
}

func TestManagerRefusesAnUnknownDefaultStorage(t *testing.T) {
	m := &LoginSystemManager{
		Instances:      map[int64]*LoginSystem{},
		DefaultStorage: StorageType(99),
		Log:            log.NewLog(nil, context.Background(), "login-system-manager-unknown-storage-test"),
	}

	if ls := m.GetOrCreate(3, 0); ls != nil {
		t.Fatalf("GetOrCreate with DefaultStorage 99 returned %+v, want nil", ls)
	}
	if _, stored := m.Instances[3]; stored {
		t.Fatal("GetOrCreate stored a LoginSystem for tenant 3 although DefaultStorage is unknown")
	}

	err := m.InstanceRegister(3, testSessionKey, 1, "device-1", nil, 0)
	if err == nil {
		t.Fatal("InstanceRegister with DefaultStorage 99 returned nil")
	}
	for _, want := range []string{"LoginSystemManager.InstanceRegister", "tenant 3", "DefaultStorage", "unknown StorageType 99"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
}

func TestRegisterRefusesAnUnknownDeviceInstanceType(t *testing.T) {
	l := &LoginSystem{
		TenantId: 5,
		Type:     DeviceInstanceType(42),
		Storage:  RedisOnly,
		Log:      log.NewLog(nil, context.Background(), "login-system-unknown-type-test"),
	}
	// No Redis client is set: the check must refuse before any store is touched.
	err := l.InstanceRegister(testSessionKey, 1, "device-1", nil)
	if err == nil {
		t.Fatal("InstanceRegister with DeviceInstanceType 42 returned nil")
	}
	for _, want := range []string{"InstanceRegisterWithTTL", "tenant 5", "unknown DeviceInstanceType 42", "MultipleDeviceMultipleInstancePerDevice (3)"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
}
