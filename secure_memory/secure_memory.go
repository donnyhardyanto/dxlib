package secure_memory

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime/debug"
	"sync"
	"sync/atomic"

	"github.com/awnumar/memcall"
	"github.com/awnumar/memguard"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/donnyhardyanto/dxlib/vault"
)

// DXSecureMemoryType defines the storage type
type DXSecureMemoryType int

const (
	// DXSecureMemoryTypeLockedBuffer - data in plaintext, RAM locked (no swap)
	// Use for frequently accessed keys (e.g., encryption keys used often)
	DXSecureMemoryTypeLockedBuffer DXSecureMemoryType = iota

	// DXSecureMemoryTypeEnclave - data encrypted in memory
	// Use for sensitive data with less frequent access
	DXSecureMemoryTypeEnclave
)

// keyPages is the most locked memory, in pages, that memguard takes for its key
// in one call: three buffers when it makes the key, and one for a copy of it.
const keyPages = 4

// memguardLock is held from the check of the locked memory to the end of the
// call of memguard that needs the memory, and by every other call here that
// locks memory, so that none takes it in between. A call of memguard can still
// wait for ever, when code outside this package takes the memory. So never wait
// for this lock, and never let memguard lock memory, with the lock of a manager
// held: DestroyAll would wait too, and the program could not stop. Take this lock
// first. Its holder is also the only one that replaces an entry.
var memguardLock sync.Mutex

// checkLockedMemory returns an error when the process cannot lock size bytes and
// extraPages pages more. At its limit (ulimit -l) memguard purges all secrets,
// and with the lock of its key held it waits for ever for that same lock. So the
// memory is locked and given back here, before memguard is called.
func checkLockedMemory(key string, size, extraPages int) error {
	page := os.Getpagesize()
	total := ((size+page-1)/page + extraPages) * page
	if total == 0 {
		return nil
	}
	b, err := memcall.Alloc(total)
	if err == nil {
		err = memcall.Lock(b)
		if err == nil {
			err = memcall.Unlock(b)
		}
		if freeErr := memcall.Free(b); err == nil {
			err = freeErr
		}
	}
	if err != nil {
		return errors.Wrapf(err, "SECURE_MEMORY_NOT_ENOUGH_LOCKED_MEMORY:%s: cannot lock %d bytes; raise the limit of the "+
			"process (ulimit -l) or use fewer secrets at the same time; this call changed no stored secret", key, total)
	}
	return nil
}

// DXSecureMemory holds a single secure memory entry
type DXSecureMemory struct {
	Owner        *DXSecureMemoryManager
	Key          string
	StorageType  DXSecureMemoryType
	LockedBuffer *memguard.LockedBuffer
	Enclave      *memguard.Enclave
	// empty marks an entry stored from empty data: memguard keeps no Enclave
	// for it, and its LockedBuffer looks like a destroyed one.
	empty bool
}

// Get returns a copy of the stored data. After or during a purge of memguard,
// which destroys the stored data, it returns an error, and also when the process
// has too little locked memory to decrypt an Enclave.
func (sm *DXSecureMemory) Get() ([]byte, error) {
	switch sm.StorageType {
	case DXSecureMemoryTypeLockedBuffer:
		if sm.LockedBuffer == nil {
			return nil, errors.Errorf("SECURE_MEMORY_LOCKED_BUFFER_IS_NIL:%s", sm.Key)
		}
		if sm.empty {
			return []byte{}, nil
		}
		return copyOf(sm.Key, sm.LockedBuffer)

	case DXSecureMemoryTypeEnclave:
		if sm.empty {
			return []byte{}, nil
		}
		if sm.Enclave == nil {
			return nil, errors.Errorf("SECURE_MEMORY_ENCLAVE_IS_NIL:%s", sm.Key)
		}
		// Open enclave to get temporary LockedBuffer
		lockedBuffer, err := func() (*memguard.LockedBuffer, error) {
			memguardLock.Lock()
			defer memguardLock.Unlock()
			return openStored(sm.Key, sm.Enclave)
		}()
		if err != nil {
			return nil, err
		}
		return takeCopy(sm.Key, lockedBuffer)

	default:
		return nil, errors.Errorf("SECURE_MEMORY_UNKNOWN_STORAGE_TYPE:%s", sm.Key)
	}
}

// openStored returns the plain data of enclave in a new buffer, or an error when
// the process has too little locked memory for it. The caller holds memguardLock.
func openStored(key string, enclave *memguard.Enclave) (*memguard.LockedBuffer, error) {
	// An Enclave that is too short to be one has a negative size.
	if err := checkLockedMemory(key, max(enclave.Size(), 0), keyPages); err != nil {
		return nil, err
	}
	return openEnclave(key, enclave.Open)
}

// openEnclave returns the buffer that open, the Open of an Enclave, returns. A
// purge during open makes memguard panic, or touch memory that the purge gave
// back; openEnclave returns both as an error. A recover alone does not stop the
// second, a fault that ends the program, so faults are made panics while open
// runs. No code of a caller may run in open: its panics would be hidden.
func openEnclave(key string, open func() (*memguard.LockedBuffer, error)) (b *memguard.LockedBuffer, err error) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if r := recover(); r != nil {
			cause, ok := r.(error)
			if !ok {
				cause = errors.Errorf("%v", r)
			}
			b, err = nil, errors.Wrapf(cause, "SECURE_MEMORY_ENCLAVE_OPEN_ERROR:%s: panic in memguard", key)
		}
	}()
	b, err = open()
	if err != nil {
		return nil, errors.Wrapf(err, "SECURE_MEMORY_ENCLAVE_OPEN_ERROR:%s", key)
	}
	return b, nil
}

// withData calls fn with the data of b and returns true, or returns false when b
// is destroyed. A purge of memguard can destroy b at any moment: it wipes the
// data, then gives the memory back. It takes the write lock of b for that, so
// under the read lock the data stays whole until fn returns. fn must be short
// and must not make memguard purge, which would wait for this lock for ever.
// IsAlive takes the same lock, so the check is on the data: a destroyed buffer
// has none, and b is never the buffer of an entry stored from empty data.
func withData(b *memguard.LockedBuffer, fn func(data []byte)) bool {
	b.RLock()
	defer b.RUnlock()
	data := b.Bytes()
	if len(data) == 0 {
		return false
	}
	fn(data)
	return true
}

func destroyedError(key string) error {
	return errors.Errorf("SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED:%s", key)
}

// copyOf returns a copy of the data of b.
func copyOf(key string, b *memguard.LockedBuffer) ([]byte, error) {
	var result []byte
	if !withData(b, func(data []byte) {
		result = make([]byte, len(data))
		copy(result, data)
	}) {
		return nil, destroyedError(key)
	}
	return result, nil
}

// takeCopy returns a copy of the data of temporary, and destroys temporary.
func takeCopy(key string, temporary *memguard.LockedBuffer) ([]byte, error) {
	defer temporary.Destroy()
	return copyOf(key, temporary)
}

// open returns the plain data in a locked, read-only buffer of its own, which
// the caller destroys. For an entry stored from empty data it returns nil. The
// caller holds memguardLock.
func (sm *DXSecureMemory) open() (*memguard.LockedBuffer, error) {
	switch sm.StorageType {
	case DXSecureMemoryTypeLockedBuffer:
		if sm.LockedBuffer == nil {
			return nil, errors.Errorf("SECURE_MEMORY_LOCKED_BUFFER_IS_NIL:%s", sm.Key)
		}
		if sm.empty {
			return nil, nil
		}
		return ownBuffer(sm.Key, sm.LockedBuffer)

	case DXSecureMemoryTypeEnclave:
		if sm.empty {
			return nil, nil
		}
		if sm.Enclave == nil {
			return nil, errors.Errorf("SECURE_MEMORY_ENCLAVE_IS_NIL:%s", sm.Key)
		}
		return openStored(sm.Key, sm.Enclave)

	default:
		return nil, errors.Errorf("SECURE_MEMORY_UNKNOWN_STORAGE_TYPE:%s", sm.Key)
	}
}

// ownBuffer returns the data of stored in a new read-only buffer, or an error
// when the process has too little locked memory for it. The caller holds
// memguardLock.
func ownBuffer(key string, stored *memguard.LockedBuffer) (*memguard.LockedBuffer, error) {
	size := 0
	withData(stored, func(data []byte) { size = len(data) })
	if err := checkLockedMemory(key, size, 0); err != nil {
		return nil, err
	}
	// Not under the lock of stored: NewBuffer purges when it gets no memory.
	own := memguard.NewBuffer(size)
	if !withData(stored, func(data []byte) { own.Copy(data) }) {
		own.Destroy()
		return nil, destroyedError(key)
	}
	own.Freeze()
	return own, nil
}

// Destroy securely wipes and releases the memory
func (sm *DXSecureMemory) Destroy() {
	if sm.LockedBuffer != nil {
		sm.LockedBuffer.Destroy()
		sm.LockedBuffer = nil
	}
	if sm.Enclave != nil {
		sm.Enclave = nil // Enclave doesn't have Destroy, it's garbage collected
	}
}

// DXSecureMemoryManager manages secure memory entries
type DXSecureMemoryManager struct {
	Memories map[string]*DXSecureMemory
	mutex    sync.RWMutex
}

// Store stores data using LockedBuffer (for frequently accessed keys). When the
// process cannot lock the memory for it, memguard destroys all secrets and panics.
func (m *DXSecureMemoryManager) Store(key string, data []byte) error {
	memguardLock.Lock()
	defer memguardLock.Unlock()

	// Without memory for the old and the new data together, the old data makes
	// room. Until the new data is stored, a Get then returns an error.
	if checkLockedMemory(key, len(data), 0) != nil {
		m.destroyBuffer(key)
	}
	// Create new LockedBuffer from data, before the manager is locked: memguard
	// can wait here (see memguardLock).
	lockedBuffer := memguard.NewBufferFromBytes(data)

	m.mutex.Lock()
	defer m.mutex.Unlock()

	if existing, ok := m.Memories[key]; ok {
		existing.Destroy()
	}

	sm := &DXSecureMemory{
		Owner:        m,
		Key:          key,
		StorageType:  DXSecureMemoryTypeLockedBuffer,
		LockedBuffer: lockedBuffer,
		Enclave:      nil,
		empty:        len(data) == 0,
	}

	m.Memories[key] = sm
	log.Log.Tracef("Secure memory stored (LockedBuffer): %s", key)
	return nil
}

// destroyBuffer destroys the LockedBuffer of key, if it has one, and keeps the
// entry: a Get then returns the error for a destroyed secret.
func (m *DXSecureMemoryManager) destroyBuffer(key string) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if sm, ok := m.Memories[key]; ok && sm.LockedBuffer != nil {
		sm.LockedBuffer.Destroy()
	}
}

// StoreEnclave stores data using Enclave (encrypted in memory, for sensitive data).
// When the process has too little locked memory it returns an error, and data and
// the secret stored before under key are not changed.
func (m *DXSecureMemoryManager) StoreEnclave(key string, data []byte) error {
	memguardLock.Lock()
	defer memguardLock.Unlock()

	// memguard needs no memory for empty data, and makes no Enclave of it.
	if len(data) > 0 {
		if err := checkLockedMemory(key, 0, keyPages); err != nil {
			return err
		}
	}
	// Create Enclave from data (data is encrypted in memory), before the manager
	// is locked: memguard can wait here (see memguardLock).
	enclave := memguard.NewEnclave(data)

	m.mutex.Lock()
	defer m.mutex.Unlock()

	if existing, ok := m.Memories[key]; ok {
		existing.Destroy()
	}

	sm := &DXSecureMemory{
		Owner:        m,
		Key:          key,
		StorageType:  DXSecureMemoryTypeEnclave,
		LockedBuffer: nil,
		Enclave:      enclave,
		empty:        len(data) == 0,
	}

	m.Memories[key] = sm
	log.Log.Tracef("Secure memory stored (Enclave): %s", key)
	return nil
}

// StoreFromVault gets value from vault and stores using LockedBuffer
func (m *DXSecureMemoryManager) StoreFromVault(v *vault.DXHashicorpVault, vaultKey string, secureMemoryKey string) error {
	// Get value from vault as string
	value, err := v.GetString(context.Background(), vaultKey)
	if err != nil {
		return errors.Wrapf(err, "SECURE_MEMORY_VAULT_GET_ERROR:%s", vaultKey)
	}
	if value == "" {
		return errors.Errorf("SECURE_MEMORY_VAULT_KEY_EMPTY_OR_NOT_FOUND:%s", vaultKey)
	}

	// Convert string to bytes and store
	data := []byte(value)
	err = m.Store(secureMemoryKey, data)
	if err != nil {
		return errors.Wrapf(err, "SECURE_MEMORY_STORE_FROM_VAULT_ERROR:%s->%s", vaultKey, secureMemoryKey)
	}

	log.Log.Tracef("Secure memory stored from vault (LockedBuffer): %s -> %s", vaultKey, secureMemoryKey)
	return nil
}

// StoreEnclaveFromVault gets value from vault and stores using Enclave
func (m *DXSecureMemoryManager) StoreEnclaveFromVault(v *vault.DXHashicorpVault, vaultKey string, secureMemoryKey string) error {
	// Get value from vault as string
	value, err := v.GetString(context.Background(), vaultKey)
	if err != nil {
		return errors.Wrapf(err, "SECURE_MEMORY_VAULT_GET_ERROR:%s", vaultKey)
	}
	if value == "" {
		return errors.Errorf("SECURE_MEMORY_VAULT_KEY_EMPTY_OR_NOT_FOUND:%s", vaultKey)
	}

	// Convert string to bytes and store as Enclave
	data := []byte(value)
	err = m.StoreEnclave(secureMemoryKey, data)
	if err != nil {
		return errors.Wrapf(err, "SECURE_MEMORY_STORE_ENCLAVE_FROM_VAULT_ERROR:%s->%s", vaultKey, secureMemoryKey)
	}

	log.Log.Tracef("Secure memory stored from vault (Enclave): %s -> %s", vaultKey, secureMemoryKey)
	return nil
}

// Get returns a copy of stored data by key
func (m *DXSecureMemoryManager) Get(key string) ([]byte, error) {
	sm, unlock, err := m.entry(key)
	if err != nil {
		return nil, err
	}
	defer unlock()
	return sm.Get()
}

// entry returns the entry of key to read, and a function to call after the read.
// The manager stays locked until then, so that a LockedBuffer is not destroyed
// during the read. For an Enclave it is not locked, since memguard can wait in
// the read (see memguardLock): the entry is then a copy, which keeps the Enclave
// when the key is replaced or deleted.
func (m *DXSecureMemoryManager) entry(key string) (sm *DXSecureMemory, unlock func(), err error) {
	m.mutex.RLock()
	sm, ok := m.Memories[key]
	if !ok {
		m.mutex.RUnlock()
		return nil, nil, errors.Errorf("SECURE_MEMORY_KEY_NOT_FOUND:%s", key)
	}
	if sm.StorageType != DXSecureMemoryTypeEnclave {
		return sm, m.mutex.RUnlock, nil
	}
	enclave := *sm
	m.mutex.RUnlock()
	return &enclave, func() {}, nil
}

// Use calls fn with the plain data of a key in locked memory, which is wiped
// when fn returns or panics. Unlike Get it leaves no copy in normal memory: fn
// writes the data directly to its destination, and must not change it, keep it,
// or turn it into a string. For an Enclave, memguard makes a short copy in
// normal memory while it decrypts, and wipes it before fn runs. The manager is
// not locked while fn runs, so a slow fn holds up no other key. When the key is
// deleted before the data is copied for fn, Use returns an error.
func (m *DXSecureMemoryManager) Use(key string, fn func(plain []byte) error) error {
	own, err := m.open(key)
	if err != nil {
		return err
	}
	if own == nil {
		return fn(nil)
	}
	return useBuffer(key, own, fn)
}

// useBuffer calls fn with the data of own, and destroys own. It does not lock
// own while fn runs: a purge that fn causes would then wait for ever.
func useBuffer(key string, own *memguard.LockedBuffer, fn func(plain []byte) error) error {
	defer own.Destroy()
	var plain []byte
	if !withData(own, func(data []byte) { plain = data }) {
		return destroyedError(key)
	}
	return fn(plain)
}

// open returns the plain data of key in a buffer of its own (see
// DXSecureMemory.open). It reads a copy of the entry, so that the manager is not
// locked while memguard makes the buffer.
func (m *DXSecureMemoryManager) open(key string) (*memguard.LockedBuffer, error) {
	memguardLock.Lock()
	defer memguardLock.Unlock()

	sm, unlock, err := m.entry(key)
	if err != nil {
		return nil, err
	}
	stored := *sm
	unlock()
	return stored.open()
}

// MustGet returns data or panics if not found
func (m *DXSecureMemoryManager) MustGet(key string) []byte {
	data, err := m.Get(key)
	if err != nil {
		log.Log.Panic("SECURE_MEMORY_MUST_GET_ERROR", err)
	}
	return data
}

// Exists checks if a key exists
func (m *DXSecureMemoryManager) Exists(key string) bool {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	_, ok := m.Memories[key]
	return ok
}

// Delete removes and destroys a secure memory entry
func (m *DXSecureMemoryManager) Delete(key string) {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	if sm, ok := m.Memories[key]; ok {
		sm.Destroy()
		delete(m.Memories, key)
		log.Log.Tracef("Secure memory deleted: %s", key)
	}
}

// DestroyAll destroys all secure memory entries
func (m *DXSecureMemoryManager) DestroyAll() {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	for key, sm := range m.Memories {
		sm.Destroy()
		delete(m.Memories, key)
	}
	log.Log.Trace("All secure memory destroyed")
}

// Count returns number of stored entries
func (m *DXSecureMemoryManager) Count() int {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	return len(m.Memories)
}

// Keys returns all stored keys
func (m *DXSecureMemoryManager) Keys() []string {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	keys := make([]string, 0, len(m.Memories))
	for key := range m.Memories {
		keys = append(keys, key)
	}
	return keys
}

// secureValueCounter is an atomic counter for generating unique SecureValue keys
var secureValueCounter int64

// SecureValue is a token stored in configuration maps in place of plaintext secrets.
// The actual secret is encrypted in a memguard Enclave via the global Manager.
type SecureValue struct {
	Key string
}

// Secure stores a plaintext value into the global SecureMemory Manager as an Enclave
// and returns a *SecureValue token. The original string is no longer referenced by this package.
func Secure(value string) *SecureValue {
	key := fmt.Sprintf("cfg_s_%d", atomic.AddInt64(&secureValueCounter, 1))
	err := Manager.StoreEnclave(key, []byte(value))
	if err != nil {
		log.Log.Fatalf("SECURE_VALUE_STORE_ERROR:%s:%v", key, err)
	}
	return &SecureValue{Key: key}
}

// Resolve decrypts the secret from the Enclave and returns it as a string.
func (sv *SecureValue) Resolve() (string, error) {
	data, err := Manager.Get(sv.Key)
	if err != nil {
		return "", errors.Wrapf(err, "SECURE_VALUE_RESOLVE_ERROR:%s", sv.Key)
	}
	return string(data), nil
}

// Use calls fn with the plain secret in locked memory and leaves no copy in
// normal memory (see DXSecureMemoryManager.Use, also for the short copy that
// memguard makes and wipes while it decrypts).
// Prefer it to Resolve, whose string cannot be wiped.
func (sv *SecureValue) Use(fn func(plain []byte) error) error {
	return Manager.Use(sv.Key, fn)
}

// MarshalJSON ensures that SecureValue never leaks plaintext in JSON output.
func (sv *SecureValue) MarshalJSON() ([]byte, error) {
	return json.Marshal(utils.MaskRedactedMarker + "[SECURE]")
}

// Manager is the global secure memory manager instance
var Manager DXSecureMemoryManager

func init() {
	Manager = DXSecureMemoryManager{
		Memories: make(map[string]*DXSecureMemory),
	}
}
