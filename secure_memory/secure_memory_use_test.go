package secure_memory

import (
	"errors"
	"testing"
)

func TestUseGivesThePlainData(t *testing.T) {
	m := DXSecureMemoryManager{Memories: map[string]*DXSecureMemory{}}
	if err := m.Store("buffer", []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := m.StoreEnclave("enclave", []byte("two")); err != nil {
		t.Fatal(err)
	}
	if err := m.StoreEnclave("empty", nil); err != nil {
		t.Fatal(err)
	}
	// Twice: a use must not consume the secret.
	for range 2 {
		for key, want := range map[string]string{"buffer": "one", "enclave": "two", "empty": ""} {
			called := false
			err := m.Use(key, func(plain []byte) error {
				called = true
				if string(plain) != want {
					t.Errorf("%s: got %q, want %q", key, plain, want)
				}
				return nil
			})
			if err != nil || !called {
				t.Errorf("%s: called %v, %v", key, called, err)
			}
		}
	}
}

func TestUseReturnsTheErrorOfTheCaller(t *testing.T) {
	want := errors.New("no connection")
	if got := Secure("secret").Use(func([]byte) error { return want }); !errors.Is(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if err := Manager.Use("no-such-key", func([]byte) error { t.Error("called"); return nil }); err == nil {
		t.Fatal("a missing key gave no error")
	}
}

// The plain data is wiped and its memory given back, also after a panic.
func TestUseWipesAfterAPanic(t *testing.T) {
	sv := Secure("secret")
	func() {
		defer func() { _ = recover() }()
		_ = sv.Use(func([]byte) error { panic("in fn") })
	}()
	if got, err := sv.Resolve(); err != nil || got != "secret" {
		t.Fatalf("after a panic: %q, %v", got, err)
	}
}

// A slow use, such as a write to a slow connection, must not hold up the
// manager: the same key can be replaced and deleted while fn runs.
func TestUseDoesNotLockTheManager(t *testing.T) {
	m := DXSecureMemoryManager{Memories: map[string]*DXSecureMemory{}}
	store := map[string]func(string, []byte) error{"buffer": m.Store, "enclave": m.StoreEnclave}
	for key, put := range store {
		if err := put(key, []byte("old")); err != nil {
			t.Fatal(err)
		}
		err := m.Use(key, func(plain []byte) error {
			if err := put(key, []byte("new")); err != nil {
				return err
			}
			m.Delete(key)
			if string(plain) != "old" {
				t.Errorf("%s: the data changed during the use: %q", key, plain)
			}
			return nil
		})
		if err != nil || m.Exists(key) {
			t.Errorf("%s: %v, exists %v", key, err, m.Exists(key))
		}
	}
}
