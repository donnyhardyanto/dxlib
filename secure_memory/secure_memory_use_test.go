package secure_memory

import (
	"bytes"
	"errors"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/awnumar/memguard"
	"github.com/awnumar/memguard/core"
)

const useSecret = "the-secret-of-the-use-tests"

// newUseManager returns a manager that holds useSecret under "buffer" (a
// LockedBuffer) and "enclave" (an Enclave), and an empty secret of each type.
func newUseManager(t *testing.T) *DXSecureMemoryManager {
	t.Helper()
	m := &DXSecureMemoryManager{Memories: map[string]*DXSecureMemory{}}
	t.Cleanup(m.DestroyAll)
	for _, err := range []error{
		m.Store("buffer", []byte(useSecret)),
		m.StoreEnclave("enclave", []byte(useSecret)),
		m.Store("empty-buffer", nil),
		m.StoreEnclave("empty-enclave", nil),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	return m
}

// faults runs f and reports whether it touched memory it may not touch. Any
// other panic of f goes on.
func faults(f func()) (faulted bool) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(interface{ Addr() uintptr }); !ok {
				panic(r)
			}
			faulted = true
		}
	}()
	f()
	return false
}

// A secret of either type, also an empty one, reaches fn whole, and a use does
// not consume it.
func TestUseGivesThePlainData(t *testing.T) {
	m := newUseManager(t)
	for range 2 {
		for key, want := range map[string]string{
			"buffer": useSecret, "enclave": useSecret, "empty-buffer": "", "empty-enclave": "",
		} {
			called := 0
			err := m.Use(key, func(plain []byte) error {
				called++
				if string(plain) != want {
					t.Errorf("%s: got %q, want %q", key, plain, want)
				}
				return nil
			})
			if err != nil || called != 1 {
				t.Errorf("%s: called %d times, %v", key, called, err)
			}
		}
	}
}

// fn gets a buffer of its own, not the stored one, and cannot write to it.
func TestUseGivesAReadOnlyBufferOfItsOwn(t *testing.T) {
	m := newUseManager(t)
	for _, key := range []string{"buffer", "enclave"} {
		err := m.Use(key, func(plain []byte) error {
			if !faults(func() { plain[0] = 'X' }) {
				t.Errorf("%s: fn could write to the data", key)
			}
			if key == "buffer" && &plain[0] == &m.Memories[key].LockedBuffer.Bytes()[0] {
				t.Errorf("%s: fn got the stored buffer", key)
			}
			return m.Use(key, func(second []byte) error {
				if &plain[0] == &second[0] {
					t.Errorf("%s: two uses share one buffer", key)
				}
				return nil
			})
		})
		if err != nil {
			t.Errorf("%s: %v", key, err)
		}
	}
}

// After fn returns, returns an error or panics, the data is gone from the
// memory fn had, and the stored secret is still there.
func TestUseWipesTheData(t *testing.T) {
	m := newUseManager(t)
	ends := map[string]func() error{
		"return": func() error { return nil },
		"error":  func() error { return errors.New("in fn") },
		"panic":  func() error { panic("in fn") },
	}
	for _, key := range []string{"buffer", "enclave"} {
		for name, end := range ends {
			var kept []byte
			var recovered any
			func() {
				defer func() { recovered = recover() }()
				_ = m.Use(key, func(plain []byte) error {
					kept = plain
					return end()
				})
			}()
			if (name == "panic") != (recovered == "in fn") {
				t.Errorf("%s, %s: recovered %v", key, name, recovered)
			}
			if len(kept) != len(useSecret) {
				t.Fatalf("%s, %s: fn got %d bytes", key, name, len(kept))
			}
			// The memory is given back to the system, so a read of it faults,
			// unless something else was mapped there since.
			var after string
			if !faults(func() { after = string(kept) }) && after == useSecret {
				t.Errorf("%s, %s: the secret is still in memory", key, name)
			}
			if got, err := m.Get(key); err != nil || string(got) != useSecret {
				t.Errorf("%s, %s: the stored secret is now %q, %v", key, name, got, err)
			}
		}
	}
}

func TestUseReturnsTheErrorOfTheCaller(t *testing.T) {
	m := newUseManager(t)
	want := errors.New("no connection")
	fn := func([]byte) error { return want }
	for _, key := range []string{"buffer", "enclave", "empty-buffer", "empty-enclave"} {
		if got := m.Use(key, fn); got != want {
			t.Errorf("%s: got %v, want the error itself", key, got)
		}
	}
}

func TestUseOfAMissingKey(t *testing.T) {
	m := newUseManager(t)
	fn := func([]byte) error { t.Error("fn was called"); return nil }
	for name, err := range map[string]error{
		"manager":      m.Use("no-such-key", fn),
		"secure value": (&SecureValue{Key: "no-such-key"}).Use(fn),
	} {
		if err == nil || !strings.Contains(err.Error(), "SECURE_MEMORY_KEY_NOT_FOUND:no-such-key") {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

// A purge of memguard, which it also does before each panic of its own, destroys
// the stored secrets. Use then gives an error, not empty data; a secret stored
// empty is still empty.
func TestUseAfterAPurge(t *testing.T) {
	m := newUseManager(t)
	memguard.Purge()
	for key, want := range map[string]string{
		"buffer":  "SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED:buffer",
		"enclave": "SECURE_MEMORY_ENCLAVE_OPEN_ERROR:enclave",
	} {
		err := m.Use(key, func(plain []byte) error {
			t.Errorf("%s: fn was called with %d bytes", key, len(plain))
			return nil
		})
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %s", key, err, want)
		}
	}
	for _, key := range []string{"empty-buffer", "empty-enclave"} {
		called := false
		err := m.Use(key, func(plain []byte) error {
			called = len(plain) == 0
			return nil
		})
		if err != nil || !called {
			t.Errorf("%s: called with empty data %v, %v", key, called, err)
		}
	}
}

// Get after a purge gives an error too, not empty data that a caller would send
// as the secret; a secret stored empty is still empty (BUG-160).
func TestGetAfterAPurge(t *testing.T) {
	m := newUseManager(t)
	memguard.Purge()
	for key, want := range map[string]string{
		"buffer":  "SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED:buffer",
		"enclave": "SECURE_MEMORY_ENCLAVE_OPEN_ERROR:enclave",
	} {
		got, err := m.Get(key)
		if got != nil || err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %q, %v, want %s", key, got, err, want)
		}
	}
	for _, key := range []string{"empty-buffer", "empty-enclave"} {
		if got, err := m.Get(key); err != nil || got == nil || len(got) != 0 {
			t.Errorf("%s: got %#v, %v, want empty data", key, got, err)
		}
	}
}

// purgedError fails the test unless err says that the buffer of key is gone.
func purgedError(t *testing.T, key string, err error) {
	t.Helper()
	if want := "SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED:" + key; err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("%s: got %v, want %s", key, err, want)
	}
}

// A purge between the opening of an Enclave and the read of the opened buffer
// gives an error, not empty data (BUG-162).
func TestGetOfAnEnclavePurgedAfterTheOpen(t *testing.T) {
	m := newUseManager(t)
	opened, err := m.Memories["enclave"].Enclave.Open()
	if err != nil {
		t.Fatal(err)
	}
	memguard.Purge()
	got, err := takeCopy("enclave", opened)
	if got != nil {
		t.Errorf("got %#v, want nil", got)
	}
	purgedError(t, "enclave", err)
}

// A purge between the opening of the data and the read for fn gives an error,
// and fn is not called (BUG-162).
func TestUsePurgedAfterTheOpen(t *testing.T) {
	for _, key := range []string{"buffer", "enclave"} {
		m := newUseManager(t)
		own, err := m.open(key)
		if err != nil {
			t.Fatal(err)
		}
		memguard.Purge()
		purgedError(t, key, useBuffer(key, own, func(plain []byte) error {
			t.Errorf("%s: fn was called with %d bytes", key, len(plain))
			return nil
		}))
	}
}

// A stored buffer that goes away before it is copied for fn gives an error, not
// a buffer without the data (BUG-162).
func TestOwnBufferOfAPurgedBuffer(t *testing.T) {
	m := newUseManager(t)
	memguard.Purge()
	own, err := ownBuffer("buffer", m.Memories["buffer"].LockedBuffer)
	if own != nil {
		t.Errorf("got a buffer of %d bytes, want nil", own.Size())
	}
	purgedError(t, "buffer", err)
}

// With a purge at any moment of Use, fn gets the whole secret or is not called,
// and then Use gives an error (BUG-162). Only the length is read in fn: a purge
// while fn runs takes the memory away. An Enclave is left out, because memguard
// itself reads without a lock while it decrypts.
func TestUseDuringAPurge(t *testing.T) {
	m := newUseManager(t)
	for range 300 {
		if err := m.Store("buffer", []byte(useSecret)); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			memguard.Purge()
		}()
		called := false
		err := m.Use("buffer", func(plain []byte) error {
			called = true
			if len(plain) != len(useSecret) {
				t.Errorf("fn got %d bytes, want %d", len(plain), len(useSecret))
			}
			return nil
		})
		<-done
		if called != (err == nil) {
			t.Fatalf("fn called %v, error %v", called, err)
		}
		if err != nil {
			purgedError(t, "buffer", err)
		}
	}
}

// With a purge at any moment of Get of a stored buffer, Get gives the whole
// secret or an error (BUG-163). The secret is large, so that its copy takes
// long enough for a purge to start before and during it.
func TestGetDuringAPurge(t *testing.T) {
	m := newUseManager(t)
	secret := bytes.Repeat([]byte{'s'}, 256<<10)
	for round := range 400 {
		// Store wipes the data it is given.
		if err := m.Store("buffer", bytes.Clone(secret)); err != nil {
			t.Fatal(err)
		}
		purging, done := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			close(purging)
			memguard.Purge()
		}()
		<-purging
		for start := time.Now(); time.Since(start) < time.Duration(round%40)*time.Microsecond; {
		}
		var got []byte
		var err error
		faulted := faults(func() { got, err = m.Get("buffer") })
		<-done
		switch {
		case faulted:
			t.Fatalf("round %d: Get read memory that the purge gave back", round)
		case err != nil:
			if got != nil {
				t.Errorf("round %d: got %d bytes with the error %v, want nil", round, len(got), err)
			}
			purgedError(t, "buffer", err)
		case !bytes.Equal(got, secret):
			t.Fatalf("round %d: no error, but %d of %d bytes are not of the secret", round,
				len(secret)-bytes.Count(got, []byte{'s'}), len(secret))
		}
	}
}

// A purge during the Open of an Enclave makes memguard panic, or touch memory
// that is gone, which ends the program even with a recover. Both become an error
// that names the key and the cause (BUG-164).
func TestAPanicOfMemguardInTheOpenIsAnError(t *testing.T) {
	readOnly := memguard.NewBufferFromBytes([]byte(useSecret))
	defer readOnly.Destroy()
	for cause, open := range map[string]func(){
		core.ErrBufferTooSmall.Error():  func() { panic(core.ErrBufferTooSmall) },
		"ciphertext has invalid length": func() { panic("ciphertext has invalid length") },
		"invalid memory address":        func() { readOnly.Bytes()[0] = 'X' },
	} {
		b, err := openEnclave("enclave", func() (*memguard.LockedBuffer, error) {
			open()
			return readOnly, nil
		})
		if b != nil {
			t.Errorf("%s: got a buffer", cause)
		}
		if err == nil || !strings.Contains(err.Error(), "SECURE_MEMORY_ENCLAVE_OPEN_ERROR:enclave") ||
			!strings.Contains(err.Error(), cause) {
			t.Errorf("got %v, want the key and %q", err, cause)
		}
		if errors.Is(err, core.ErrBufferTooSmall) != (cause == core.ErrBufferTooSmall.Error()) {
			t.Errorf("%s: the error does not wrap its cause: %v", cause, err)
		}
	}
}

// The same through Get and Use, with a real panic of memguard: it purges and
// panics when an Enclave is too short to be one (BUG-164).
func TestGetAndUseWhenMemguardPanics(t *testing.T) {
	for name, read := range map[string]func(m *DXSecureMemoryManager) error{
		"Get": func(m *DXSecureMemoryManager) error {
			got, err := m.Get("enclave")
			if got != nil {
				t.Errorf("Get: got %q, want nil", got)
			}
			return err
		},
		"Use": func(m *DXSecureMemoryManager) error {
			return m.Use("enclave", func(plain []byte) error {
				t.Errorf("Use: fn was called with %d bytes", len(plain))
				return nil
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := newUseManager(t)
			m.Memories["enclave"].Enclave = &memguard.Enclave{Enclave: &core.Enclave{}}
			err := read(m)
			for _, want := range []string{
				"SECURE_MEMORY_ENCLAVE_OPEN_ERROR:enclave", "panic in memguard", "ciphertext has invalid length",
			} {
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("got %v, want %q in it", err, want)
				}
			}
		})
	}
}

// The protection covers the Open only: the setting of the goroutine for memory
// faults is as before when openEnclave returns, also after a panic.
func TestOpenEnclaveRestoresTheFaultSetting(t *testing.T) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(false))
	for _, before := range []bool{false, true} {
		for _, panics := range []bool{false, true} {
			debug.SetPanicOnFault(before)
			_, _ = openEnclave("enclave", func() (*memguard.LockedBuffer, error) {
				if panics {
					panic(core.ErrBufferTooSmall)
				}
				return nil, nil
			})
			if after := debug.SetPanicOnFault(false); after != before {
				t.Errorf("panics %v: the setting was %v and is now %v", panics, before, after)
			}
		}
	}
}

func TestSecureValueUse(t *testing.T) {
	want := errors.New("no connection")
	for _, secret := range []string{useSecret, ""} {
		sv := Secure(secret)
		t.Cleanup(func() { Manager.Delete(sv.Key) })
		var kept []byte
		got := sv.Use(func(plain []byte) error {
			if string(plain) != secret {
				t.Errorf("got %q, want %q", plain, secret)
			}
			kept = plain
			return want
		})
		if got != want {
			t.Errorf("got %v, want the error itself", got)
		}
		var after string
		if secret != "" && !faults(func() { after = string(kept) }) && after == secret {
			t.Error("the secret is still in memory")
		}
	}
}

// A slow use, such as a write to a slow connection, must not hold up the
// manager: the same key can be replaced and deleted while fn runs.
func TestUseDoesNotLockTheManager(t *testing.T) {
	m := newUseManager(t)
	store := map[string]func(string, []byte) error{"buffer": m.Store, "enclave": m.StoreEnclave}
	for key, put := range store {
		err := m.Use(key, func(plain []byte) error {
			if err := put(key, []byte("new")); err != nil {
				return err
			}
			if got, err := m.Get(key); err != nil || string(got) != "new" {
				t.Errorf("%s: after the replacement: %q, %v", key, got, err)
			}
			m.Delete(key)
			if string(plain) != useSecret {
				t.Errorf("%s: the data changed during the use: %q", key, plain)
			}
			return nil
		})
		if err != nil || m.Exists(key) {
			t.Errorf("%s: %v, exists %v", key, err, m.Exists(key))
		}
	}
}

// Use does not lock the manager while it makes its buffer, where memguard can
// wait for ever: DestroyAll would wait too. The test holds the lock of the stored
// buffer, so that Use stops on its way to memguard.
func TestUseDoesNotLockTheManagerForItsBuffer(t *testing.T) {
	m := newUseManager(t)
	stored := m.Memories["buffer"].LockedBuffer
	stored.Lock()
	used := make(chan error, 1)
	go func() {
		used <- m.Use("buffer", func(plain []byte) error {
			if string(plain) != useSecret {
				t.Errorf("got %q", plain)
			}
			return nil
		})
	}()
	for memguardLock.TryLock() { // until Use holds it
		memguardLock.Unlock()
		time.Sleep(time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	deleted := make(chan struct{})
	go func() { m.Delete("enclave"); close(deleted) }()
	select {
	case <-deleted:
	case <-time.After(3 * time.Second):
		t.Error("Delete of another key waits for Use")
	}
	stored.Unlock()
	if err := <-used; err != nil {
		t.Error(err)
	}
	<-deleted
}

// A key that is deleted during Use gives the whole secret or an error.
func TestUseWhileTheKeyIsDeleted(t *testing.T) {
	m := newUseManager(t)
	var users sync.WaitGroup
	for range 3 {
		users.Go(func() {
			for range 500 {
				err := m.Use("buffer", func(plain []byte) error {
					if string(plain) != useSecret {
						t.Errorf("got %q", plain)
					}
					return nil
				})
				if err != nil && !strings.Contains(err.Error(), "SECURE_MEMORY_KEY_NOT_FOUND:buffer") &&
					!strings.Contains(err.Error(), "SECURE_MEMORY_LOCKED_BUFFER_IS_DESTROYED:buffer") {
					t.Error(err)
				}
			}
		})
	}
	for range 500 {
		m.Delete("buffer")
		if err := m.Store("buffer", []byte(useSecret)); err != nil {
			t.Error(err)
		}
	}
	users.Wait()
}

// A key that is replaced while it is read gives the old or the new secret,
// whole, and never an error.
func TestReadsWhileTheKeyIsReplaced(t *testing.T) {
	m := newUseManager(t)
	secrets := [][]byte{bytes.Repeat([]byte{'a'}, 5000), bytes.Repeat([]byte{'b'}, 3000)}
	whole := func(got []byte) bool {
		return bytes.Equal(got, secrets[0]) || bytes.Equal(got, secrets[1])
	}
	for key, put := range map[string]func(string, []byte) error{"buffer": m.Store, "enclave": m.StoreEnclave} {
		if err := put(key, bytes.Clone(secrets[0])); err != nil {
			t.Fatal(err)
		}
		var readers sync.WaitGroup
		for range 3 {
			readers.Go(func() {
				for range 200 {
					if got, err := m.Get(key); err != nil || !whole(got) {
						t.Errorf("Get of %s: %d bytes, %v", key, len(got), err)
					}
					if err := m.Use(key, func(plain []byte) error {
						if !whole(plain) {
							t.Errorf("Use of %s: %d bytes that are not a secret", key, len(plain))
						}
						return nil
					}); err != nil {
						t.Errorf("Use of %s: %v", key, err)
					}
				}
			})
		}
		for i := range 200 {
			if err := put(key, bytes.Clone(secrets[i%2])); err != nil {
				t.Error(err)
			}
		}
		readers.Wait()
	}
}
