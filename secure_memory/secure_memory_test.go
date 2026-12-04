package secure_memory

import "testing"

// memguard.NewEnclave returns nil for empty data, so Secure("") stored an
// entry whose Resolve failed with SECURE_MEMORY_ENCLAVE_IS_NIL: an empty
// secret in a configuration (a password left blank on purpose) could not be
// read back (BUG-084).
func TestAnEmptySecretResolvesToEmpty(t *testing.T) {
	sv := Secure("")
	got, err := sv.Resolve()
	if err != nil || got != "" {
		t.Fatalf("Resolve: got %q, %v; want \"\", nil", got, err)
	}
	if err := Manager.Store("empty-buffer", nil); err != nil {
		t.Fatal(err)
	}
	if b, err := Manager.Get("empty-buffer"); err != nil || len(b) != 0 {
		t.Fatalf("Store(nil): got %v, %v", b, err)
	}
	sv2 := Secure("s3cret")
	if got, err := sv2.Resolve(); err != nil || got != "s3cret" {
		t.Fatalf("Resolve: got %q, %v", got, err)
	}
}
