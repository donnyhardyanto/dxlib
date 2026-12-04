package tlstest

import (
	"sync"
	"testing"
)

// Tests that run in parallel each build their own PKI; issuing certificates
// from several goroutines at once must be safe and must never hand two
// certificates the same serial.
func TestIssueFromParallelGoroutines(t *testing.T) {
	root := NewRootCA(t, "parallel root")
	const n = 16
	serials := make([]string, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			serials[i] = root.Issue(t, LeafOptions{CommonName: "leaf"}).Cert.SerialNumber.String()
		}(i)
	}
	wg.Wait()
	seen := map[string]bool{}
	for _, s := range serials {
		if seen[s] {
			t.Fatalf("serial %s issued twice", s)
		}
		seen[s] = true
	}
}
