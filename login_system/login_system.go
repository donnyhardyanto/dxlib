package login_system

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"runtime/debug"
	"strings"
	"time"

	goredis "github.com/go-redis/redis/v8"
	"github.com/google/uuid"

	"github.com/donnyhardyanto/dxlib/databases"
	databaseDb "github.com/donnyhardyanto/dxlib/databases/db"
	dxlibLog "github.com/donnyhardyanto/dxlib/log"
)

// ====================== Type Definitions ======================

type DeviceInstanceType int

const (
	SingleDeviceSingleInstancePerDevice     DeviceInstanceType = iota // Kick all existing sessions for user
	SingleDeviceMultipleInstancePerDevice                             // Kick sessions on OTHER devices
	MultipleDeviceSingleInstancePerDevice                             // Kick sessions on SAME device
	MultipleDeviceMultipleInstancePerDevice                           // No kick-out
)

type StorageType int

const (
	RedisOnly   StorageType = iota // Redis is session store + auth cache
	RedisWithDB                    // Redis is auth cache, PG is authoritative store
	DBOnly                         // PG is both session store and auth cache
)

type TokenLifetimeType int

const (
	ShortLived TokenLifetimeType = iota // Sliding window: renews TTL on every read (web browsers)
	LongLived                           // Fixed expiry: no renewal on read (mobile apps)
)

type TokenRemoveReasonType int

const (
	LoggedOut   TokenRemoveReasonType = iota // User explicitly logged out
	Replaced                                 // Kicked by new login (DeviceInstanceType rules)
	Expired                                  // TTL expired
	ServerError                              // Server error / capacity
	Closed                                   // Server shutdown
	Evicted                                  // Redis eviction
)

// ====================== Callback Types ======================

type OnSessionRegisteredFunc func(sessionKey string, sessionData map[string]any)
type OnSessionUnregisteredFunc func(sessionKey string, reason TokenRemoveReasonType, reasonData any, sessionData map[string]any)

// ====================== Constants ======================

const SessionStoreName = "runtime_currently_user_sessions" // Redis HASH key and PG table name

// ====================== LoginSystem Struct ======================

type LoginSystem struct {
	TenantId              int64  // 0 = single-tenant / system
	KeyPrefix             string // e.g. "t42:" — prepended to all Redis keys
	Type                  DeviceInstanceType
	Storage               StorageType
	TokenLifetime         TokenLifetimeType
	OnSessionRegistered   OnSessionRegisteredFunc
	OnSessionUnregistered OnSessionUnregisteredFunc
	ExpiredTimeDuration   time.Duration
	Log                   dxlibLog.DXLog
	RedisClient           *goredis.Client // nil in DBOnly mode
	RedisDB               int
	Db                    *databases.DXDatabase // nil in RedisOnly mode
	SyncInterval          time.Duration
	SyncTicker            *time.Ticker
	PubSubKeyExpired      *goredis.PubSub // nil in DBOnly mode
	PubSubKeyEvicted      *goredis.PubSub // nil in DBOnly mode
	syncStop              chan struct{}   // closed by Stop to end the sync loop
}

// ====================== Constructors ======================

// NewLoginSystem creates a Redis-only backed LoginSystem.
// tenantId: 0 = single-tenant/system (no key prefix), any other value = per-tenant (prefixed Redis keys).
func NewLoginSystem(tenantId int64, aType DeviceInstanceType, tokenLifetime TokenLifetimeType,
	expiredTime, syncInterval time.Duration,
	redisAddress, redisUsername, redisPassword string, redisDB int,
	onRegistered OnSessionRegisteredFunc, onUnregistered OnSessionUnregisteredFunc,
	log dxlibLog.DXLog) *LoginSystem {

	keyPrefix := ""
	if tenantId != 0 {
		keyPrefix = fmt.Sprintf("t%d:", tenantId)
	}
	return &LoginSystem{
		TenantId:              tenantId,
		KeyPrefix:             keyPrefix,
		Type:                  aType,
		Storage:               RedisOnly,
		TokenLifetime:         tokenLifetime,
		ExpiredTimeDuration:   expiredTime,
		SyncInterval:          syncInterval,
		OnSessionRegistered:   onRegistered,
		OnSessionUnregistered: onUnregistered,
		Log:                   log,
		RedisDB:               redisDB,
		RedisClient: goredis.NewClient(&goredis.Options{
			Addr:     redisAddress,
			Username: redisUsername,
			Password: redisPassword,
			DB:       redisDB,
		}),
	}
}

// NewLoginSystemWithDB creates a Redis+DB backed LoginSystem.
// Redis is the auth cache (fast path). PostgreSQL is the authoritative session store.
// tenantId: 0 = single-tenant/system, any other value = per-tenant.
func NewLoginSystemWithDB(tenantId int64, aType DeviceInstanceType, tokenLifetime TokenLifetimeType,
	expiredTime, syncInterval time.Duration,
	redisAddress, redisUsername, redisPassword string, redisDB int,
	db *databases.DXDatabase,
	onRegistered OnSessionRegisteredFunc, onUnregistered OnSessionUnregisteredFunc,
	log dxlibLog.DXLog) *LoginSystem {

	keyPrefix := ""
	if tenantId != 0 {
		keyPrefix = fmt.Sprintf("t%d:", tenantId)
	}
	return &LoginSystem{
		TenantId:              tenantId,
		KeyPrefix:             keyPrefix,
		Type:                  aType,
		Storage:               RedisWithDB,
		TokenLifetime:         tokenLifetime,
		ExpiredTimeDuration:   expiredTime,
		SyncInterval:          syncInterval,
		OnSessionRegistered:   onRegistered,
		OnSessionUnregistered: onUnregistered,
		Log:                   log,
		RedisDB:               redisDB,
		Db:                    db,
		RedisClient: goredis.NewClient(&goredis.Options{
			Addr:     redisAddress,
			Username: redisUsername,
			Password: redisPassword,
			DB:       redisDB,
		}),
	}
}

// NewLoginSystemDBOnly creates a DB-only backed LoginSystem. No Redis dependency.
// tenantId: 0 = single-tenant/system, any other value = per-tenant.
func NewLoginSystemDBOnly(tenantId int64, aType DeviceInstanceType, tokenLifetime TokenLifetimeType,
	expiredTime, syncInterval time.Duration,
	db *databases.DXDatabase,
	onRegistered OnSessionRegisteredFunc, onUnregistered OnSessionUnregisteredFunc,
	log dxlibLog.DXLog) *LoginSystem {

	keyPrefix := ""
	if tenantId != 0 {
		keyPrefix = fmt.Sprintf("t%d:", tenantId)
	}
	return &LoginSystem{
		TenantId:              tenantId,
		KeyPrefix:             keyPrefix,
		Type:                  aType,
		Storage:               DBOnly,
		TokenLifetime:         tokenLifetime,
		ExpiredTimeDuration:   expiredTime,
		SyncInterval:          syncInterval,
		OnSessionRegistered:   onRegistered,
		OnSessionUnregistered: onUnregistered,
		Log:                   log,
		Db:                    db,
	}
}

// ====================== Redis Key Helpers ======================

// sessionWhere finds one session in the session table: by its key and the
// instance's tenant, so a LoginSystem never reads, renews, changes or removes
// another tenant's session, whatever key it is handed.
func (l *LoginSystem) sessionWhere(sessionKey string) map[string]any {
	return map[string]any{
		"appmanagement_appinstance_id": l.TenantId,
		"session_key":                  sessionKey,
	}
}

// hashKey returns the tenant-scoped Redis HASH key name.
func (l *LoginSystem) hashKey() string { return l.KeyPrefix + SessionStoreName }

// ttlKey returns the tenant-scoped Redis TTL sentinel key for a session.
func (l *LoginSystem) ttlKey(sessionKey string) string { return l.KeyPrefix + sessionKey }

// stripPrefix removes this tenant's KeyPrefix from a Redis key.
// Returns the stripped key and true if the prefix matched (or was empty).
func (l *LoginSystem) stripPrefix(redisKey string) (string, bool) {
	if l.KeyPrefix == "" {
		return redisKey, true
	}
	if !strings.HasPrefix(redisKey, l.KeyPrefix) {
		return "", false
	}
	return redisKey[len(l.KeyPrefix):], true
}

// ====================== Session Key Generation ======================

// GenerateSessionKey creates an opaque session key from UUIDv7 + UUIDv4, dashes removed.
func GenerateSessionKey() (string, error) {
	u7, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("GenerateSessionKey:UUIDv7: %w", err)
	}
	u4 := uuid.New()
	key := strings.ReplaceAll(u7.String(), "-", "") + strings.ReplaceAll(u4.String(), "-", "")
	return key, nil
}

// ====================== Lifecycle ======================

// Start initializes the session management backend.
// For Redis modes: starts keyspace notification subscribers and sync ticker.
// For DBOnly mode: starts a background cleanup goroutine.
func (l *LoginSystem) Start() error {
	switch l.Storage {
	case RedisOnly, RedisWithDB:
		return l.startRedis()
	case DBOnly:
		return l.startDBOnly()
	default:
		return fmt.Errorf("LoginSystem.Start: tenant %d: %w", l.TenantId, unknownStorageError(l.Storage))
	}
}

// unknownStorageError names a StorageType value no switch in this package handles.
func unknownStorageError(s StorageType) error {
	return fmt.Errorf("unknown StorageType %d; allowed: RedisOnly (%d), RedisWithDB (%d), DBOnly (%d)",
		s, RedisOnly, RedisWithDB, DBOnly)
}

// checkDeviceInstanceType refuses a DeviceInstanceType value the kick-out
// switches do not handle: such a value would register the session and kick
// no older session, whatever the caller meant.
func checkDeviceInstanceType(t DeviceInstanceType) error {
	switch t {
	case SingleDeviceSingleInstancePerDevice, SingleDeviceMultipleInstancePerDevice,
		MultipleDeviceSingleInstancePerDevice, MultipleDeviceMultipleInstancePerDevice:
		return nil
	default:
		return fmt.Errorf("unknown DeviceInstanceType %d; allowed: SingleDeviceSingleInstancePerDevice (%d), SingleDeviceMultipleInstancePerDevice (%d), MultipleDeviceSingleInstancePerDevice (%d), MultipleDeviceMultipleInstancePerDevice (%d)",
			t, SingleDeviceSingleInstancePerDevice, SingleDeviceMultipleInstancePerDevice,
			MultipleDeviceSingleInstancePerDevice, MultipleDeviceMultipleInstancePerDevice)
	}
}

// Stop shuts down the session management backend.
func (l *LoginSystem) Stop() {
	switch l.Storage {
	case RedisOnly, RedisWithDB:
		l.stopRedis()
	case DBOnly:
		l.stopDBOnly()
	}
}

// ====================== Public API ======================

// SessionTTLField is the system field in sessionData holding a session's own
// TTL in milliseconds, set by InstanceRegisterWithTTL. A session without it
// lives by ExpiredTimeDuration.
const SessionTTLField = "session_ttl_ms"

// InstanceRegister registers a new session. Kicks existing sessions based on DeviceInstanceType rules.
// sessionData should contain all application-specific fields (roles, pn_type, pn_token, etc.)
// System fields (session_key, usermanagement_user_id, device_id) are injected automatically.
func (l *LoginSystem) InstanceRegister(sessionKey string, userId int64, deviceId string, sessionData map[string]any) error {
	return l.InstanceRegisterWithTTL(sessionKey, userId, deviceId, sessionData, 0)
}

// InstanceRegisterWithTTL is InstanceRegister with the session's own TTL. A
// positive ttl is stored in sessionData as SessionTTLField and used both at
// registration and for every sliding renewal of a ShortLived session, so the
// session keeps it for life. Zero or less means ExpiredTimeDuration.
func (l *LoginSystem) InstanceRegisterWithTTL(sessionKey string, userId int64, deviceId string, sessionData map[string]any, ttl time.Duration) error {
	// The kick-out switches of every storage read l.Type; refuse an unknown
	// value here, before anything is written.
	if err := checkDeviceInstanceType(l.Type); err != nil {
		return fmt.Errorf("LoginSystem.InstanceRegisterWithTTL: tenant %d: %w", l.TenantId, err)
	}
	// Inject system fields into sessionData
	if sessionData == nil {
		sessionData = map[string]any{}
	}
	sessionData["session_key"] = sessionKey
	sessionData["usermanagement_user_id"] = userId
	sessionData["device_id"] = deviceId
	if ttl > 0 {
		sessionData[SessionTTLField] = ttl.Milliseconds()
	}

	switch l.Storage {
	case RedisOnly:
		return l.redisOnlyInstanceRegister(sessionKey, userId, deviceId, sessionData)
	case RedisWithDB:
		return l.redisWithDBInstanceRegister(sessionKey, userId, deviceId, sessionData)
	case DBOnly:
		return l.dbOnlyInstanceRegister(sessionKey, userId, deviceId, sessionData)
	}
	return errors.New("InstanceRegister:unknown_storage_type")
}

// InstanceGet retrieves session data by session key. Returns nil if not found or expired.
// For ShortLived tokens, this renews the TTL (sliding window).
// For LongLived tokens, TTL is fixed — no renewal.
func (l *LoginSystem) InstanceGet(sessionKey string) (sessionData map[string]any, err error) {
	switch l.Storage {
	case RedisOnly:
		return l.redisOnlyInstanceGet(sessionKey)
	case RedisWithDB:
		return l.redisWithDBInstanceGet(sessionKey)
	case DBOnly:
		return l.dbOnlyInstanceGet(sessionKey)
	}
	return nil, errors.New("InstanceGet:unknown_storage_type")
}

// InstanceUnregister removes a session and fires OnSessionUnregistered callback.
func (l *LoginSystem) InstanceUnregister(sessionKey string, reason TokenRemoveReasonType, reasonData any) error {
	switch l.Storage {
	case RedisOnly:
		return l.redisOnlyInstanceUnregister(sessionKey, reason, reasonData)
	case RedisWithDB:
		return l.redisWithDBInstanceUnregister(sessionKey, reason, reasonData)
	case DBOnly:
		return l.dbOnlyInstanceUnregister(sessionKey, reason, reasonData)
	}
	return errors.New("InstanceUnregister:unknown_storage_type")
}

// InstanceUpdateSessionData merges updateFields into the existing session data.
// Existing keys not in updateFields are preserved. Keys in updateFields overwrite.
func (l *LoginSystem) InstanceUpdateSessionData(sessionKey string, updateFields map[string]any) error {
	switch l.Storage {
	case RedisOnly:
		return l.redisOnlyInstanceUpdateSessionData(sessionKey, updateFields)
	case RedisWithDB:
		return l.redisWithDBInstanceUpdateSessionData(sessionKey, updateFields)
	case DBOnly:
		return l.dbOnlyInstanceUpdateSessionData(sessionKey, updateFields)
	}
	return errors.New("InstanceUpdateSessionData:unknown_storage_type")
}

// InstanceGetDevicesByUserId returns all active sessions for a user.
func (l *LoginSystem) InstanceGetDevicesByUserId(userId int64) []map[string]any {
	switch l.Storage {
	case RedisOnly:
		return l.redisOnlyInstanceGetDevicesByUserId(userId)
	case RedisWithDB:
		return l.redisWithDBInstanceGetDevicesByUserId(userId)
	case DBOnly:
		return l.dbOnlyInstanceGetDevicesByUserId(userId)
	}
	return nil
}

// ====================== Redis Lifecycle ======================

func (l *LoginSystem) startRedis() error {
	ctx := l.RedisClient.Context()
	_, err := l.RedisClient.Do(ctx, "CONFIG", "SET", "notify-keyspace-events", "Exe").Result()
	if err != nil {
		l.Log.Error("LoginSystem.startRedis:CONFIG_SET_notify-keyspace-events:", err)
		return err
	}

	// Subscribe to expired keys
	expiredChannel := fmt.Sprintf("__keyevent@%d__:expired", l.RedisDB)
	l.PubSubKeyExpired = l.RedisClient.Subscribe(ctx, expiredChannel)
	_, err = l.PubSubKeyExpired.Receive(ctx)
	if err != nil {
		l.Log.Error(fmt.Sprintf("LoginSystem.startRedis:%s:SUBSCRIBE_ERROR:", expiredChannel), err)
		return err
	}
	go func() {
		defer func() {
			if r := recover(); r != nil {
				l.Log.Error("LoginSystem.startRedis:expired-goroutine:PANIC:", fmt.Errorf("%v\n%s", r, debug.Stack()))
			}
		}()
		ch := l.PubSubKeyExpired.Channel()
		for msg := range ch {
			sessionKey, ok := l.stripPrefix(msg.Payload)
			if !ok {
				continue // not our tenant's key
			}
			l.redisExpirationCallback(sessionKey, Expired)
		}
	}()

	// Subscribe to evicted keys
	evictedChannel := fmt.Sprintf("__keyevent@%d__:evicted", l.RedisDB)
	l.PubSubKeyEvicted = l.RedisClient.Subscribe(ctx, evictedChannel)
	_, err = l.PubSubKeyEvicted.Receive(ctx)
	if err != nil {
		l.Log.Error(fmt.Sprintf("LoginSystem.startRedis:%s:SUBSCRIBE_ERROR:", evictedChannel), err)
		_ = l.PubSubKeyExpired.Close()
		return err
	}
	go func() {
		defer func() {
			if r := recover(); r != nil {
				l.Log.Error("LoginSystem.startRedis:evicted-goroutine:PANIC:", fmt.Errorf("%v\n%s", r, debug.Stack()))
			}
		}()
		ch := l.PubSubKeyEvicted.Channel()
		for msg := range ch {
			sessionKey, ok := l.stripPrefix(msg.Payload)
			if !ok {
				continue // not our tenant's key
			}
			l.redisExpirationCallback(sessionKey, Evicted)
		}
	}()

	l.startSyncLoop("LoginSystem.startRedis:sync-goroutine", l.checkSessions)
	return nil
}

// startSyncLoop runs task every SyncInterval until Stop. The ticker is made
// here rather than in the goroutine, so Stop always sees it, and the loop
// waits on syncStop as well: stopping a ticker never closes its channel, so a
// loop ranging over it alone would block for good once Stop ran.
func (l *LoginSystem) startSyncLoop(name string, task func()) {
	if l.SyncInterval <= 0 {
		l.Log.Warnf("%s:SYNC_INTERVAL_NOT_POSITIVE:%v:periodic_sync_disabled", name, l.SyncInterval)
		return
	}
	ticker := time.NewTicker(l.SyncInterval)
	stop := make(chan struct{})
	l.SyncTicker = ticker
	l.syncStop = stop
	go func() {
		defer func() {
			if r := recover(); r != nil {
				l.Log.Error(name+":PANIC:", fmt.Errorf("%v\n%s", r, debug.Stack()))
			}
		}()
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				task()
			}
		}
	}()
}

func (l *LoginSystem) stopSyncLoop() {
	if l.SyncTicker != nil {
		l.SyncTicker.Stop()
	}
	if l.syncStop != nil {
		close(l.syncStop)
		l.syncStop = nil
	}
}

func (l *LoginSystem) stopRedis() {
	l.stopSyncLoop()
	if l.PubSubKeyExpired != nil {
		_ = l.PubSubKeyExpired.Close()
	}
	if l.PubSubKeyEvicted != nil {
		_ = l.PubSubKeyEvicted.Close()
	}
	if l.RedisClient != nil {
		_ = l.RedisClient.Close()
	}
}

func (l *LoginSystem) startDBOnly() error {
	// Start background cleanup goroutine that polls expired_at
	l.startSyncLoop("LoginSystem.startDBOnly:cleanup-goroutine", l.dbOnlyCleanupExpired)
	return nil
}

func (l *LoginSystem) stopDBOnly() {
	l.stopSyncLoop()
}

// ====================== Redis Expiration Callback ======================

// redisExpirationCallback handles Redis key expired/evicted events.
// Reads session data from the HASH (RedisOnly) or PG table (RedisWithDB), then fires callback.
func (l *LoginSystem) redisExpirationCallback(sessionKey string, reason TokenRemoveReasonType) {
	switch l.Storage {
	case RedisOnly:
		l.redisOnlyExpirationCallback(sessionKey, reason)
	case RedisWithDB:
		l.redisWithDBExpirationCallback(sessionKey, reason)
	}
}

// ====================== RedisOnly Implementation ======================

func (l *LoginSystem) redisOnlyInstanceRegister(sessionKey string, userId int64, deviceId string, sessionData map[string]any) error {
	ctx := context.Background()

	// Kick existing sessions based on DeviceInstanceType rules
	tokensToKick := l.redisOnlyFindSessionsToKick(userId, deviceId)
	for _, oldKey := range tokensToKick {
		// Logged by redisOnlyInstanceUnregister; the new session is still registered.
		_ = l.redisOnlyInstanceUnregister(oldKey, Replaced, nil)
	}

	// Store session data in Redis HASH
	sessionDataBytes, err := json.Marshal(sessionData)
	if err != nil {
		return fmt.Errorf("redisOnlyInstanceRegister:marshal: %w", err)
	}
	if err := l.RedisClient.HSet(ctx, l.hashKey(), sessionKey, sessionDataBytes).Err(); err != nil {
		return fmt.Errorf("redisOnlyInstanceRegister:HSET: %w", err)
	}

	// SET the TTL key (the key whose expiry triggers the pub/sub callback)
	if err := l.RedisClient.Set(ctx, l.ttlKey(sessionKey), "1", l.sessionTTL(sessionData)).Err(); err != nil {
		l.Log.Error("redisOnlyInstanceRegister:SET_TTL:", err)
	}

	if l.OnSessionRegistered != nil {
		l.OnSessionRegistered(sessionKey, sessionData)
	}
	return nil
}

func (l *LoginSystem) redisOnlyInstanceGet(sessionKey string) (map[string]any, error) {
	ctx := context.Background()

	// Check TTL key exists
	var err error
	_, err = l.RedisClient.Get(ctx, l.ttlKey(sessionKey)).Result()
	if err != nil {
		return nil, err
	}

	// Read session data from HASH
	val, err := l.RedisClient.HGet(ctx, l.hashKey(), sessionKey).Bytes()
	if err != nil {
		return nil, fmt.Errorf("redisOnlyInstanceGet:HGET: %w", err)
	}

	var sessionData map[string]any
	if err := unmarshalSessionData(val, &sessionData); err != nil {
		return nil, fmt.Errorf("redisOnlyInstanceGet:unmarshal: %w", err)
	}

	// Fix JSON number → int64 for user_id
	l.fixJsonNumbers(sessionData)
	l.redisRenew(ctx, sessionKey, sessionData)
	return sessionData, nil
}

func (l *LoginSystem) redisOnlyInstanceUnregister(sessionKey string, reason TokenRemoveReasonType, reasonData any) error {
	ctx := context.Background()

	// Read session data before deleting
	val, err := l.RedisClient.HGet(ctx, l.hashKey(), sessionKey).Bytes()
	if err != nil && !errors.Is(err, goredis.Nil) {
		l.Log.Errorf(err, "redisOnlyInstanceUnregister: HGET %s field %s (reading the session before removing it, tenant %d): %v; the session is still removed, but the unregister callback is not fired", l.hashKey(), ShortSessionKey(sessionKey), l.TenantId, err)
	}

	// Delete TTL key and HASH entry; a failure of either is returned. The session's data
	// is the HASH field: once HDEL has removed it the session can no longer be read, so
	// the unregister callback fires even when the DEL of the TTL key failed (a retry
	// finds no data and could not fire it). When HDEL failed the session is still live
	// and the callback is not fired.
	dataRemoved, deleteErr := l.redisDeleteSession(ctx, "redisOnlyInstanceUnregister", sessionKey)

	// Fire callback if we have session data
	if dataRemoved && val != nil && l.OnSessionUnregistered != nil {
		var sessionData map[string]any
		if err := unmarshalSessionData(val, &sessionData); err == nil {
			l.fixJsonNumbers(sessionData)
			l.OnSessionUnregistered(sessionKey, reason, reasonData, sessionData)
		}
	}
	return deleteErr
}

func (l *LoginSystem) redisOnlyInstanceUpdateSessionData(sessionKey string, updateFields map[string]any) error {
	ctx := context.Background()

	val, err := l.RedisClient.HGet(ctx, l.hashKey(), sessionKey).Bytes()
	if err != nil {
		return fmt.Errorf("redisOnlyInstanceUpdateSessionData:HGET: %w", err)
	}

	var sessionData map[string]any
	if err := unmarshalSessionData(val, &sessionData); err != nil {
		return fmt.Errorf("redisOnlyInstanceUpdateSessionData:unmarshal: %w", err)
	}

	// Merge updateFields into sessionData
	for k, v := range updateFields {
		sessionData[k] = v
	}

	updated, err := json.Marshal(sessionData)
	if err != nil {
		return fmt.Errorf("redisOnlyInstanceUpdateSessionData:marshal: %w", err)
	}

	return l.RedisClient.HSet(ctx, l.hashKey(), sessionKey, updated).Err()
}

func (l *LoginSystem) redisOnlyInstanceGetDevicesByUserId(userId int64) []map[string]any {
	ctx := context.Background()
	all, err := l.RedisClient.HGetAll(ctx, l.hashKey()).Result()
	if err != nil {
		l.Log.Error("redisOnlyInstanceGetDevicesByUserId:HGETALL:", err)
		return nil
	}

	var result []map[string]any
	for _, val := range all {
		var sessionData map[string]any
		if err := unmarshalSessionData([]byte(val), &sessionData); err != nil {
			continue
		}
		l.fixJsonNumbers(sessionData)
		if uid, ok := sessionData["usermanagement_user_id"].(int64); ok && uid == userId {
			result = append(result, sessionData)
		}
	}
	return result
}

func (l *LoginSystem) redisOnlyFindSessionsToKick(userId int64, deviceId string) []string {
	ctx := context.Background()
	all, err := l.RedisClient.HGetAll(ctx, l.hashKey()).Result()
	if err != nil {
		l.Log.Error("redisOnlyFindSessionsToKick:HGETALL:", err)
		return nil
	}

	var toKick []string
	for key, val := range all {
		var sessionData map[string]any
		if err := unmarshalSessionData([]byte(val), &sessionData); err != nil {
			continue
		}
		l.fixJsonNumbers(sessionData)
		uid, ok := sessionData["usermanagement_user_id"].(int64)
		if !ok || uid != userId {
			continue
		}
		did, _ := sessionData["device_id"].(string)
		switch l.Type {
		case SingleDeviceSingleInstancePerDevice:
			toKick = append(toKick, key)
		case SingleDeviceMultipleInstancePerDevice:
			if did != deviceId {
				toKick = append(toKick, key)
			}
		case MultipleDeviceSingleInstancePerDevice:
			if did == deviceId {
				toKick = append(toKick, key)
			}
		case MultipleDeviceMultipleInstancePerDevice:
			// no kick-out
		}
	}
	return toKick
}

func (l *LoginSystem) redisOnlyExpirationCallback(sessionKey string, reason TokenRemoveReasonType) {
	ctx := context.Background()
	val, err := l.RedisClient.HGet(ctx, l.hashKey(), sessionKey).Bytes()
	if err != nil {
		if !errors.Is(err, goredis.Nil) {
			l.Log.Errorf(err, "redisOnlyExpirationCallback: HGET %s field %s (removal reason %d, tenant %d): %v; the unregister callback is not fired",
				l.hashKey(), ShortSessionKey(sessionKey), reason, l.TenantId, err)
		}
		// goredis.Nil: session data already cleaned up
		return
	}
	if err := l.RedisClient.HDel(ctx, l.hashKey(), sessionKey).Err(); err != nil {
		// The next sync finds the field without its TTL key and calls this again; the
		// callback fires then, once the HDEL has succeeded, so it fires once per session.
		l.Log.Errorf(err, "redisOnlyExpirationCallback: HDEL %s field %s (removal reason %d, tenant %d): %v; the session data stays in the hash until the next sync, and the unregister callback fires once it is removed",
			l.hashKey(), ShortSessionKey(sessionKey), reason, l.TenantId, err)
		return
	}

	if l.OnSessionUnregistered != nil {
		var sessionData map[string]any
		if err := unmarshalSessionData(val, &sessionData); err == nil {
			l.fixJsonNumbers(sessionData)
			l.OnSessionUnregistered(sessionKey, reason, nil, sessionData)
		}
	}
}

// ====================== RedisWithDB Implementation ======================

func (l *LoginSystem) redisWithDBInstanceRegister(sessionKey string, userId int64, deviceId string, sessionData map[string]any) error {
	ctx := context.Background()

	sessionDataBytes, err := json.Marshal(sessionData)
	if err != nil {
		return fmt.Errorf("redisWithDBInstanceRegister:marshal: %w", err)
	}

	err = l.Db.Tx(ctx, &l.Log, databases.LevelSerializable, func(dtx *databases.DXDatabaseTx) (err error) {
		// Find and kick existing sessions based on DeviceInstanceType rules
		var oldSessions []map[string]any

		switch l.Type {
		case SingleDeviceSingleInstancePerDevice:
			_, oldSessions, err = dtx.Select(ctx, SessionStoreName, nil, nil, map[string]any{
				"appmanagement_appinstance_id": l.TenantId,
				"usermanagement_user_id":       userId,
			}, nil, nil, nil, nil, nil, nil, nil)
		case SingleDeviceMultipleInstancePerDevice:
			rows, qErr := dtx.NamedQuery(
				`SELECT * FROM `+SessionStoreName+` WHERE appmanagement_appinstance_id = :appinstance_id AND usermanagement_user_id = :user_id AND device_id != :device_id`,
				map[string]any{"appinstance_id": l.TenantId, "user_id": userId, "device_id": deviceId},
			)
			if qErr != nil {
				return qErr
			}
			defer rows.Close()
			// This path bypasses the framework query helpers, so it needs its
			// own row normaliser: without it session_key and device_id arrive as
			// []byte on MariaDB and every downstream string assertion fails.
			normalizeRow := databaseDb.NewRowNormalizer(dtx.Tx.DriverName(), rows)
			for rows.Next() {
				row := make(map[string]any)
				if scanErr := rows.MapScan(row); scanErr != nil {
					return scanErr
				}
				if normalizeRow != nil {
					normalizeRow(row)
				}
				oldSessions = append(oldSessions, row)
			}
		case MultipleDeviceSingleInstancePerDevice:
			_, oldSessions, err = dtx.Select(ctx, SessionStoreName, nil, nil, map[string]any{
				"appmanagement_appinstance_id": l.TenantId,
				"usermanagement_user_id":       userId,
				"device_id":                    deviceId,
			}, nil, nil, nil, nil, nil, nil, nil)
		case MultipleDeviceMultipleInstancePerDevice:
			// no kick-out
		}
		if err != nil {
			return err
		}

		// Kick old sessions
		for _, oldSession := range oldSessions {
			oldKey, ok := oldSession["session_key"].(string)
			if ok {
				// Logged by redisDeleteSession; the new session is still registered.
				_, _ = l.redisDeleteSession(ctx, "redisWithDBInstanceRegister: replacing an older session", oldKey)
			}
			if e := l.txFireUnregister(dtx, oldSession, Replaced, nil); e != nil {
				l.Log.Error("redisWithDBInstanceRegister:txFireUnregister:", e)
			}
		}

		// Insert new session
		expiredAt := time.Now().UTC().Add(l.sessionTTL(sessionData))
		_, _, err = dtx.Insert(ctx, SessionStoreName, map[string]any{
			"appmanagement_appinstance_id": l.TenantId,
			"usermanagement_user_id":       userId,
			"device_id":                    deviceId,
			"session_key":                  sessionKey,
			"session_data":                 json.RawMessage(sessionDataBytes),
			"expired_at":                   expiredAt,
		}, nil)
		return err
	})
	if err != nil {
		return err
	}

	// SET in Redis after PG commit
	if err := l.RedisClient.HSet(ctx, l.hashKey(), sessionKey, sessionDataBytes).Err(); err != nil {
		l.Log.Error("redisWithDBInstanceRegister:HSET:", err)
	}
	if err := l.RedisClient.Set(ctx, l.ttlKey(sessionKey), "1", l.sessionTTL(sessionData)).Err(); err != nil {
		l.Log.Error("redisWithDBInstanceRegister:SET_TTL:", err)
	}

	if l.OnSessionRegistered != nil {
		l.OnSessionRegistered(sessionKey, sessionData)
	}
	return nil
}

func (l *LoginSystem) redisWithDBInstanceGet(sessionKey string) (map[string]any, error) {
	ctx := context.Background()

	// Check Redis TTL key
	var err error
	_, err = l.RedisClient.Get(ctx, l.ttlKey(sessionKey)).Result()
	if err != nil {
		return nil, err
	}

	// Read from HASH
	val, err := l.RedisClient.HGet(ctx, l.hashKey(), sessionKey).Bytes()
	if err != nil {
		return nil, fmt.Errorf("redisWithDBInstanceGet:HGET: %w", err)
	}

	var sessionData map[string]any
	if err := unmarshalSessionData(val, &sessionData); err != nil {
		return nil, fmt.Errorf("redisWithDBInstanceGet:unmarshal: %w", err)
	}

	l.fixJsonNumbers(sessionData)
	l.redisRenew(ctx, sessionKey, sessionData)
	return sessionData, nil
}

func (l *LoginSystem) redisWithDBInstanceUnregister(sessionKey string, reason TokenRemoveReasonType, reasonData any) error {
	ctx := context.Background()

	// Delete Redis keys. A failed delete leaves the session usable through Redis, so it
	// is returned with the outcome of the PG delete below, which still runs.
	_, redisErr := l.redisDeleteSession(ctx, "redisWithDBInstanceUnregister", sessionKey)

	// Delete from PG and fire callback
	dbErr := l.Db.Tx(ctx, &l.Log, databases.LevelSerializable, func(dtx *databases.DXDatabaseTx) (err error) {
		_, session, err := dtx.SelectOne(ctx, SessionStoreName, nil, nil, l.sessionWhere(sessionKey), nil, nil, nil, nil, nil, nil)
		if err != nil {
			return err
		}
		if session == nil {
			return nil
		}
		return l.txFireUnregister(dtx, session, reason, reasonData)
	})
	if dbErr != nil {
		dbErr = fmt.Errorf("redisWithDBInstanceUnregister: deleting session %s from table %s (tenant %d): %w", ShortSessionKey(sessionKey), SessionStoreName, l.TenantId, dbErr)
		l.Log.Errorf(dbErr, "%v", dbErr)
	}
	return errors.Join(redisErr, dbErr)
}

func (l *LoginSystem) redisWithDBInstanceUpdateSessionData(sessionKey string, updateFields map[string]any) error {
	ctx := context.Background()

	// Read current from HASH
	val, err := l.RedisClient.HGet(ctx, l.hashKey(), sessionKey).Bytes()
	if err != nil {
		return fmt.Errorf("redisWithDBInstanceUpdateSessionData:HGET: %w", err)
	}

	var sessionData map[string]any
	if err := unmarshalSessionData(val, &sessionData); err != nil {
		return fmt.Errorf("redisWithDBInstanceUpdateSessionData:unmarshal: %w", err)
	}

	// Merge
	for k, v := range updateFields {
		sessionData[k] = v
	}

	updated, err := json.Marshal(sessionData)
	if err != nil {
		return fmt.Errorf("redisWithDBInstanceUpdateSessionData:marshal: %w", err)
	}

	// Update Redis HASH. Both writes are tried; a failure of either is
	// returned, so the caller does not take an unsaved change as saved.
	var writeErrs []error
	if err := l.RedisClient.HSet(ctx, l.hashKey(), sessionKey, updated).Err(); err != nil {
		l.Log.Error("redisWithDBInstanceUpdateSessionData:HSET:", err)
		writeErrs = append(writeErrs, fmt.Errorf("redisWithDBInstanceUpdateSessionData:HSET: %w", err))
	}

	// Update PG
	_, _, err = l.Db.Update(ctx, SessionStoreName, map[string]any{
		"session_data": json.RawMessage(updated),
	}, l.sessionWhere(sessionKey), nil)
	if err != nil {
		l.Log.Error("redisWithDBInstanceUpdateSessionData:PG_UPDATE:", err)
		writeErrs = append(writeErrs, fmt.Errorf("redisWithDBInstanceUpdateSessionData:PG_UPDATE: %w", err))
	}
	return errors.Join(writeErrs...)
}

func (l *LoginSystem) redisWithDBInstanceGetDevicesByUserId(userId int64) []map[string]any {
	_, sessions, err := l.Db.Select(context.Background(), SessionStoreName, nil, nil, map[string]any{
		"appmanagement_appinstance_id": l.TenantId,
		"usermanagement_user_id":       userId,
	}, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		l.Log.Error("redisWithDBInstanceGetDevicesByUserId:SELECT:", err)
		return nil
	}
	// Extract session_data from each PG row
	var result []map[string]any
	for _, row := range sessions {
		sd := l.extractSessionData(row)
		if sd != nil {
			result = append(result, sd)
		}
	}
	return result
}

func (l *LoginSystem) redisWithDBExpirationCallback(sessionKey string, reason TokenRemoveReasonType) {
	// Clean up HASH entry
	if err := l.RedisClient.HDel(context.Background(), l.hashKey(), sessionKey).Err(); err != nil {
		l.Log.Errorf(err, "redisWithDBExpirationCallback: HDEL %s field %s (removal reason %d, tenant %d): %v; the session data stays in the hash",
			l.hashKey(), ShortSessionKey(sessionKey), reason, l.TenantId, err)
	}

	// Read from PG and fire callback
	err := l.Db.Tx(context.Background(), &l.Log, databases.LevelSerializable, func(dtx *databases.DXDatabaseTx) (err error) {
		_, session, err := dtx.SelectOne(context.Background(), SessionStoreName, nil, nil, l.sessionWhere(sessionKey), nil, nil, nil, nil, nil, nil)
		if err != nil {
			return err
		}
		if session == nil {
			return nil
		}
		return l.txFireUnregister(dtx, session, reason, nil)
	})
	if err != nil {
		l.Log.Error("LoginSystem.redisWithDBExpirationCallback:TX_ERROR:", err)
	}
}

// ====================== DBOnly Implementation ======================

func (l *LoginSystem) dbOnlyInstanceRegister(sessionKey string, userId int64, deviceId string, sessionData map[string]any) error {
	ctx := context.Background()

	sessionDataBytes, err := json.Marshal(sessionData)
	if err != nil {
		return fmt.Errorf("dbOnlyInstanceRegister:marshal: %w", err)
	}

	err = l.Db.Tx(ctx, &l.Log, databases.LevelSerializable, func(dtx *databases.DXDatabaseTx) (err error) {
		// Find and kick existing sessions
		var oldSessions []map[string]any

		switch l.Type {
		case SingleDeviceSingleInstancePerDevice:
			_, oldSessions, err = dtx.Select(ctx, SessionStoreName, nil, nil, map[string]any{
				"appmanagement_appinstance_id": l.TenantId,
				"usermanagement_user_id":       userId,
			}, nil, nil, nil, nil, nil, nil, nil)
		case SingleDeviceMultipleInstancePerDevice:
			rows, qErr := dtx.NamedQuery(
				`SELECT * FROM `+SessionStoreName+` WHERE appmanagement_appinstance_id = :appinstance_id AND usermanagement_user_id = :user_id AND device_id != :device_id`,
				map[string]any{"appinstance_id": l.TenantId, "user_id": userId, "device_id": deviceId},
			)
			if qErr != nil {
				return qErr
			}
			defer rows.Close()
			// This path bypasses the framework query helpers, so it needs its
			// own row normaliser: without it session_key and device_id arrive as
			// []byte on MariaDB and every downstream string assertion fails.
			normalizeRow := databaseDb.NewRowNormalizer(dtx.Tx.DriverName(), rows)
			for rows.Next() {
				row := make(map[string]any)
				if scanErr := rows.MapScan(row); scanErr != nil {
					return scanErr
				}
				if normalizeRow != nil {
					normalizeRow(row)
				}
				oldSessions = append(oldSessions, row)
			}
		case MultipleDeviceSingleInstancePerDevice:
			_, oldSessions, err = dtx.Select(ctx, SessionStoreName, nil, nil, map[string]any{
				"appmanagement_appinstance_id": l.TenantId,
				"usermanagement_user_id":       userId,
				"device_id":                    deviceId,
			}, nil, nil, nil, nil, nil, nil, nil)
		case MultipleDeviceMultipleInstancePerDevice:
			// no kick-out
		}
		if err != nil {
			return err
		}

		for _, oldSession := range oldSessions {
			if e := l.txFireUnregister(dtx, oldSession, Replaced, nil); e != nil {
				l.Log.Error("dbOnlyInstanceRegister:txFireUnregister:", e)
			}
		}

		// Insert new session
		expiredAt := time.Now().UTC().Add(l.sessionTTL(sessionData))
		_, _, err = dtx.Insert(ctx, SessionStoreName, map[string]any{
			"appmanagement_appinstance_id": l.TenantId,
			"usermanagement_user_id":       userId,
			"device_id":                    deviceId,
			"session_key":                  sessionKey,
			"session_data":                 json.RawMessage(sessionDataBytes),
			"expired_at":                   expiredAt,
		}, nil)
		return err
	})
	if err != nil {
		return err
	}

	if l.OnSessionRegistered != nil {
		l.OnSessionRegistered(sessionKey, sessionData)
	}
	return nil
}

func (l *LoginSystem) dbOnlyInstanceGet(sessionKey string) (map[string]any, error) {
	ctx := context.Background()

	// SELECT with expired_at check
	_, session, err := l.Db.SelectOne(ctx, SessionStoreName, nil, nil, l.sessionWhere(sessionKey), nil, nil, nil, nil, nil, nil)
	if err != nil {
		return nil, err
	}
	if session == nil {
		return nil, ErrSessionNotFound
	}

	// Check expiry
	expiredAt, err := l.getTimeFromRow(session, "expired_at")
	if err != nil {
		return nil, fmt.Errorf("dbOnlyInstanceGet:expired_at: %w", err)
	}
	if time.Now().UTC().After(expiredAt) {
		return nil, ErrSessionExpired
	}

	sessionData := l.extractSessionData(session)
	if sessionData == nil {
		return nil, errors.New("dbOnlyInstanceGet:invalid_session_data")
	}

	// For ShortLived, update expired_at (sliding window)
	if l.TokenLifetime == ShortLived {
		newExpiredAt := time.Now().UTC().Add(l.sessionTTL(sessionData))
		_, _, err = l.Db.Update(ctx, SessionStoreName, map[string]any{
			"expired_at": newExpiredAt,
		}, l.sessionWhere(sessionKey), nil)
		if err != nil {
			l.Log.Error("dbOnlyInstanceGet:UPDATE_expired_at:", err)
		}
	}
	return sessionData, nil
}

func (l *LoginSystem) dbOnlyInstanceUnregister(sessionKey string, reason TokenRemoveReasonType, reasonData any) error {
	ctx := context.Background()
	return l.Db.Tx(ctx, &l.Log, databases.LevelSerializable, func(dtx *databases.DXDatabaseTx) (err error) {
		_, session, err := dtx.SelectOne(ctx, SessionStoreName, nil, nil, l.sessionWhere(sessionKey), nil, nil, nil, nil, nil, nil)
		if err != nil {
			return err
		}
		if session == nil {
			return nil
		}
		return l.txFireUnregister(dtx, session, reason, reasonData)
	})
}

func (l *LoginSystem) dbOnlyInstanceUpdateSessionData(sessionKey string, updateFields map[string]any) error {
	ctx := context.Background()

	// Read current session_data
	_, session, err := l.Db.SelectOne(ctx, SessionStoreName, nil, nil, l.sessionWhere(sessionKey), nil, nil, nil, nil, nil, nil)
	if err != nil {
		return err
	}
	if session == nil {
		return fmt.Errorf("dbOnlyInstanceUpdateSessionData:%w", ErrSessionNotFound)
	}

	sessionData := l.extractSessionData(session)
	if sessionData == nil {
		return errors.New("dbOnlyInstanceUpdateSessionData:invalid_session_data")
	}

	// Merge
	for k, v := range updateFields {
		sessionData[k] = v
	}

	updated, err := json.Marshal(sessionData)
	if err != nil {
		return fmt.Errorf("dbOnlyInstanceUpdateSessionData:marshal: %w", err)
	}

	_, _, err = l.Db.Update(ctx, SessionStoreName, map[string]any{
		"session_data": json.RawMessage(updated),
	}, l.sessionWhere(sessionKey), nil)
	return err
}

func (l *LoginSystem) dbOnlyInstanceGetDevicesByUserId(userId int64) []map[string]any {
	ctx := context.Background()
	_, sessions, err := l.Db.Select(ctx, SessionStoreName, nil, nil, map[string]any{
		"appmanagement_appinstance_id": l.TenantId,
		"usermanagement_user_id":       userId,
	}, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		l.Log.Error("dbOnlyInstanceGetDevicesByUserId:SELECT:", err)
		return nil
	}

	var result []map[string]any
	for _, row := range sessions {
		sd := l.extractSessionData(row)
		if sd != nil {
			result = append(result, sd)
		}
	}
	return result
}

// dbOnlyCleanupExpired is the background goroutine that polls for expired sessions (DBOnly mode).
func (l *LoginSystem) dbOnlyCleanupExpired() {
	ctx := context.Background()
	_, expired, err := l.Db.Select(ctx, SessionStoreName, nil, nil, map[string]any{
		"appmanagement_appinstance_id": l.TenantId,
	}, `AND expired_at <= NOW()`, nil, nil, nil, nil, nil, nil)
	if err != nil {
		l.Log.Error("dbOnlyCleanupExpired:SELECT:", err)
		return
	}

	for _, session := range expired {
		err := l.Db.Tx(ctx, &l.Log, databases.LevelSerializable, func(dtx *databases.DXDatabaseTx) error {
			return l.txFireUnregister(dtx, session, Expired, nil)
		})
		if err != nil {
			l.Log.Error("dbOnlyCleanupExpired:txFireUnregister:", err)
		}
	}
}

// ====================== Shared Helpers ======================

var (
	// ErrSessionNotFound is returned when the store holds no session for the key.
	ErrSessionNotFound = errors.New("session_not_found")
	// ErrSessionExpired is returned when the session's expiry time has passed.
	ErrSessionExpired = errors.New("session_expired")
)

// IsSessionNotFound reports whether err only says the session is not there
// (missing in Redis, not in the table, or expired), as opposed to a store that
// could not be read.
func IsSessionNotFound(err error) bool {
	return errors.Is(err, goredis.Nil) || errors.Is(err, ErrSessionNotFound) || errors.Is(err, ErrSessionExpired)
}

// ShortSessionKey shortens a session key for a log line or an error: a session
// key is a bearer credential, so only its first 8 characters are written,
// enough to tell sessions apart.
func ShortSessionKey(sessionKey string) string {
	if len(sessionKey) > 8 {
		return sessionKey[:8] + "..."
	}
	return sessionKey
}

// redisDeleteSession deletes a session's TTL key (DEL) and its field in the
// session hash (HDEL), both even when the first fails. A failure is logged and
// returned naming the operation, the Redis key, the shortened session key and
// the tenant; op names the caller. dataRemoved says whether the HDEL removed the
// session's data, so a caller can tell a session that can no longer be read
// from one that is still live.
func (l *LoginSystem) redisDeleteSession(ctx context.Context, op string, sessionKey string) (dataRemoved bool, err error) {
	var errs []error
	ttlKey := l.KeyPrefix + ShortSessionKey(sessionKey)
	if err := l.RedisClient.Del(ctx, l.ttlKey(sessionKey)).Err(); err != nil {
		errs = append(errs, fmt.Errorf("%s: DEL %s (the session's TTL key, tenant %d): %w", op, ttlKey, l.TenantId, err))
	}
	if err := l.RedisClient.HDel(ctx, l.hashKey(), sessionKey).Err(); err != nil {
		errs = append(errs, fmt.Errorf("%s: HDEL %s field %s (the session's data, tenant %d): %w", op, l.hashKey(), ShortSessionKey(sessionKey), l.TenantId, err))
	} else {
		dataRemoved = true
	}
	err = errors.Join(errs...)
	if err != nil {
		l.Log.Errorf(err, "%v; the session is not fully removed from Redis", err)
	}
	return dataRemoved, err
}

// txFireUnregister deletes the PG session row and fires OnSessionUnregistered within a transaction.
// BUG-BE-076 fix: only fires callback if TxDelete actually deleted a row (RowsAffected > 0),
// preventing double-fire when another goroutine already deleted the same session.
func (l *LoginSystem) txFireUnregister(dtx *databases.DXDatabaseTx, session map[string]any, reason TokenRemoveReasonType, reasonData any) error {
	sessionKey, ok := session["session_key"].(string)
	if !ok {
		return errors.New("txFireUnregister:session_key_missing_or_wrong_type")
	}

	result, _, err := dtx.TxDelete(context.Background(), SessionStoreName, l.sessionWhere(sessionKey), nil)
	if err != nil {
		return err
	}

	// Only fire callback if we actually deleted a row
	rowsAffected, _ := result.RowsAffected()
	if rowsAffected == 0 {
		return nil
	}

	if l.OnSessionUnregistered != nil {
		sessionData := l.extractSessionData(session)
		if sessionData != nil {
			l.OnSessionUnregistered(sessionKey, reason, reasonData, sessionData)
		}
	}
	return nil
}

// checkSessions is the periodic reconciliation task.
// For RedisOnly: scans HASH for sessions whose TTL key is missing.
// For RedisWithDB: scans PG for sessions whose Redis TTL key is missing.
func (l *LoginSystem) checkSessions() {
	switch l.Storage {
	case RedisOnly:
		l.checkSessionsRedisOnly()
	case RedisWithDB:
		l.checkSessionsRedisWithDB()
	}
}

func (l *LoginSystem) checkSessionsRedisOnly() {
	ctx := context.Background()
	all, err := l.RedisClient.HGetAll(ctx, l.hashKey()).Result()
	if err != nil {
		l.Log.Error("checkSessionsRedisOnly:HGETALL:", err)
		return
	}
	for key := range all {
		exists, err := l.RedisClient.Exists(ctx, l.ttlKey(key)).Result()
		if err != nil {
			l.Log.Error("checkSessionsRedisOnly:EXISTS:", err)
			continue
		}
		if exists == 0 {
			l.Log.Warnf("checkSessionsRedisOnly:session_missing_ttl_key:cleaning_up: %v", ShortSessionKey(key))
			l.redisOnlyExpirationCallback(key, Expired)
		}
	}
}

func (l *LoginSystem) checkSessionsRedisWithDB() {
	ctx := context.Background()
	_, sessions, err := l.Db.Select(ctx, SessionStoreName, nil, []string{"session_key"}, map[string]any{
		"appmanagement_appinstance_id": l.TenantId,
	}, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		l.Log.Error("checkSessionsRedisWithDB:SELECT:", err)
		return
	}
	for _, session := range sessions {
		sessionKey, ok := session["session_key"].(string)
		if !ok {
			continue
		}
		exists, err := l.RedisClient.Exists(ctx, l.ttlKey(sessionKey)).Result()
		if err != nil {
			l.Log.Error("checkSessionsRedisWithDB:EXISTS:", err)
			continue
		}
		if exists == 0 {
			l.Log.Warnf("checkSessionsRedisWithDB:session_missing_in_redis:cleaning_up: %v", ShortSessionKey(sessionKey))
			l.redisWithDBExpirationCallback(sessionKey, Expired)
		}
	}
}

// extractSessionData unmarshals the session_data JSON column from a PG row into map[string]any.
func (l *LoginSystem) extractSessionData(row map[string]any) map[string]any {
	var sessionData map[string]any
	switch v := row["session_data"].(type) {
	case []byte:
		if err := unmarshalSessionData(v, &sessionData); err != nil {
			l.Log.Error("extractSessionData:unmarshal_bytes:", err)
			return nil
		}
	case string:
		if err := unmarshalSessionData([]byte(v), &sessionData); err != nil {
			l.Log.Error("extractSessionData:unmarshal_string:", err)
			return nil
		}
	case map[string]any:
		sessionData = v
	default:
		l.Log.Error("extractSessionData:unexpected_type", fmt.Errorf("%T", v))
		return nil
	}
	l.fixJsonNumbers(sessionData)
	return sessionData
}

// unmarshalSessionData decodes a stored session. Top-level numbers that are
// whole come back as int64 with every digit (a user id past 2^53 included);
// other numbers, and every number below the top level, come back as float64,
// as json.Unmarshal gave them before.
func unmarshalSessionData(b []byte, out *map[string]any) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return fmt.Errorf("unmarshalSessionData: data after the session object")
	}
	for k, v := range m {
		if n, ok := v.(json.Number); ok {
			if i, err := n.Int64(); err == nil {
				m[k] = i
				continue
			}
		}
		m[k] = sessionNumbersToFloat(v)
	}
	*out = m
	return nil
}

// sessionNumbersToFloat turns every json.Number in v into float64.
func sessionNumbersToFloat(v any) any {
	switch t := v.(type) {
	case json.Number:
		f, _ := t.Float64()
		return f
	case map[string]any:
		for k, e := range t {
			t[k] = sessionNumbersToFloat(e)
		}
		return t
	case []any:
		for i, e := range t {
			t[i] = sessionNumbersToFloat(e)
		}
		return t
	}
	return v
}

// fixJsonNumbers converts ALL whole-number float64 values back to int64.
// encoding/json.Unmarshal into map[string]any always produces float64 for JSON numbers.
// After Redis HASH or PG JSON round-trip, int64 fields like appmanagement_appinstance_id,
// usermanagement_user_id, si_login become float64 — breaking dxutils.GetInt64FromKV.
func (l *LoginSystem) fixJsonNumbers(sessionData map[string]any) {
	for k, v := range sessionData {
		if f, ok := v.(float64); ok {
			if f == float64(int64(f)) {
				sessionData[k] = int64(f)
			}
		}
	}
}

// sessionTTL returns the session's own TTL from SessionTTLField, or
// ExpiredTimeDuration when it has none.
func (l *LoginSystem) sessionTTL(sessionData map[string]any) time.Duration {
	var ms int64
	switch v := sessionData[SessionTTLField].(type) {
	case int64:
		ms = v
	case int:
		ms = int64(v)
	case float64:
		ms = int64(v)
	}
	if ms > 0 {
		return time.Duration(ms) * time.Millisecond
	}
	return l.ExpiredTimeDuration
}

// redisRenew slides a ShortLived session's TTL key forward by the session's
// own TTL. The TTL lives in the session data, so this runs after the HGET
// rather than as part of the existence check.
func (l *LoginSystem) redisRenew(ctx context.Context, sessionKey string, sessionData map[string]any) {
	if l.TokenLifetime != ShortLived {
		return
	}
	if err := l.RedisClient.Expire(ctx, l.ttlKey(sessionKey), l.sessionTTL(sessionData)).Err(); err != nil {
		l.Log.Error("LoginSystem.redisRenew:EXPIRE:", err)
	}
}

// getTimeFromRow extracts a time.Time from a PG row field.
func (l *LoginSystem) getTimeFromRow(row map[string]any, field string) (time.Time, error) {
	switch v := row[field].(type) {
	case time.Time:
		return v, nil
	case string:
		t, err := time.Parse(time.RFC3339Nano, v)
		if err != nil {
			t, err = time.Parse(time.RFC3339, v)
		}
		return t, err
	default:
		return time.Time{}, fmt.Errorf("getTimeFromRow:%s:unexpected_type:%T", field, v)
	}
}
