//go:build linux || darwin

package secure_memory

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/awnumar/memguard"
)

// These tests run at the limit of the locked memory (ulimit -l). The limit is of
// the whole process, and memguard can wait for ever there, so each case runs in
// a process of its own: the test binary again, with limitCaseEnv set.

const (
	limitCaseEnv  = "DXLIB_SECURE_MEMORY_LIMIT_CASE"
	limitTimeout  = 3 * time.Second
	limitRefusal  = "SECURE_MEMORY_NOT_ENOUGH_LOCKED_MEMORY"
	limitReplaced = "the-new-secret"
)

// rlimitMemlock is RLIMIT_MEMLOCK, which the package syscall does not have.
var rlimitMemlock = map[string]int{"linux": 8, "darwin": 6}[runtime.GOOS]

var limitTwoPages = bytes.Repeat([]byte{'s'}, os.Getpagesize()+1)

// limitCalls are the calls of a case. pages is the locked memory that the call
// needs: the pages of the data, and 4 for the key of memguard.
var limitCalls = map[string]struct {
	pages int
	key   string
	call  func(sv *SecureValue) error
}{
	"Get": {5, "enclave", func(*SecureValue) error { _, err := Manager.Get("enclave"); return err }},
	"Get of two pages": {6, "two-pages", func(*SecureValue) error {
		_, err := Manager.Get("two-pages")
		return err
	}},
	"Use": {5, "enclave", func(*SecureValue) error {
		return Manager.Use("enclave", func([]byte) error { return nil })
	}},
	"Use of a buffer": {1, "buffer", func(*SecureValue) error {
		return Manager.Use("buffer", func([]byte) error { return nil })
	}},
	"Resolve": {5, "cfg_s_", func(sv *SecureValue) error { _, err := sv.Resolve(); return err }},
	"StoreEnclave": {4, "enclave", func(*SecureValue) error {
		data := []byte(limitReplaced)
		err := Manager.StoreEnclave("enclave", data)
		if err != nil && string(data) != limitReplaced {
			return fmt.Errorf("the data of the caller is gone: %w", err)
		}
		return err
	}},
	"StoreEnclave of nothing": {0, "nothing", func(*SecureValue) error {
		return Manager.StoreEnclave("nothing", nil)
	}},
	// The memory of the old secret is enough for the new one, so 0.
	"Store of a new value": {0, "buffer", func(*SecureValue) error {
		return Manager.Store("buffer", []byte(limitReplaced))
	}},
	"Secure": {4, "cfg_s_", func(*SecureValue) error { Secure("another"); return nil }},
}

// startThreads makes the threads that a case can need, and leaves them idle. On
// macOS each thread takes one or two pages of the limit of the locked memory. A
// thread that the Go runtime starts after limitTo has counted the pages would
// leave fewer of them than the case asked for (BUG-232). The runtime starts no
// thread while it has an idle one.
func startThreads() {
	// One for each goroutine that runs, and some for the ones in a system call.
	n := runtime.GOMAXPROCS(0) + 16
	var up, down sync.WaitGroup
	up.Add(n)
	release := make(chan struct{})
	for range n {
		down.Go(func() {
			runtime.LockOSThread()
			up.Done()
			<-release
			runtime.UnlockOSThread() // a goroutine that ends locked ends its thread
		})
	}
	up.Wait()
	close(release)
	down.Wait()
}

// limitTo leaves free pages of memory that the process can still lock, and
// returns a function that ends this. It ends the case when the system lets the
// process lock more than its limit, as it does for root.
func limitTo(free int) (lift func()) {
	const pages = 256
	startThreads()
	size := os.Getpagesize()
	must := func(err error) {
		if err != nil {
			panic(err)
		}
	}
	var old syscall.Rlimit
	must(syscall.Getrlimit(rlimitMemlock, &old))
	low := old
	// One page less than the filler, so that the filler alone reaches the limit.
	low.Cur = uint64((pages - 1) * size)
	must(syscall.Setrlimit(rlimitMemlock, &low))
	filler, err := syscall.Mmap(-1, 0, pages*size, syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_PRIVATE|syscall.MAP_ANON)
	must(err)
	locked := 0
	for locked < pages && syscall.Mlock(filler[locked*size:(locked+1)*size]) == nil {
		locked++
	}
	if locked == pages {
		fmt.Println("CASE SKIPPED")
		os.Exit(0)
	}
	if free > 0 {
		must(syscall.Munlock(filler[(locked-free)*size : locked*size]))
	}
	return func() {
		must(syscall.Setrlimit(rlimitMemlock, &old))
		must(syscall.Munmap(filler))
	}
}

// returns reports whether f returns within d, and its error or panic.
func returns(d time.Duration, f func() error) (bool, error) {
	done := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				done <- fmt.Errorf("panic: %v", r)
			}
		}()
		done <- f()
	}()
	select {
	case err := <-done:
		return true, err
	case <-time.After(d):
		return false, nil
	}
}

func destroyAll() error {
	Manager.DestroyAll()
	if n := Manager.Count(); n != 0 {
		return fmt.Errorf("%d secrets are left", n)
	}
	return nil
}

// TestMain runs a case when this process is one, and the tests otherwise.
func TestMain(m *testing.M) {
	name := os.Getenv(limitCaseEnv)
	if name == "" {
		os.Exit(m.Run())
	}
	var problems []string
	switch name {
	case "a call that waits":
		problems = whileACallWaits()
	case "a store that waits":
		problems = whileAStoreWaits()
	case "many calls":
		problems = manyCallsAtTheLimit()
	case "more threads":
		problems = moreThreadsAtTheLimit()
	default:
		call, rest, _ := strings.Cut(name, "/")
		var state string
		var free int
		if _, err := fmt.Sscanf(rest, "key_%s %d", &state, &free); err != nil {
			panic(err)
		}
		problems = atTheLimit(call, state == "purged", free)
	}
	for _, p := range problems {
		fmt.Println("PROBLEM: " + p)
	}
	fmt.Println("CASE DONE")
	os.Exit(0)
}

// runLimitCase runs a case in a process of its own and returns its output.
func runLimitCase(t *testing.T, name string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c := exec.CommandContext(ctx, os.Args[0])
	// Without the second one, a process under the race detector sleeps 1 s at its end.
	c.Env = append(os.Environ(), limitCaseEnv+"="+name, "GORACE="+os.Getenv("GORACE")+" atexit_sleep_ms=0")
	out, err := c.CombinedOutput()
	if strings.Contains(string(out), "CASE SKIPPED") {
		t.Skip("the system does not limit the locked memory of this process (root or CAP_IPC_LOCK)")
	}
	for line := range strings.Lines(string(out)) {
		if p, ok := strings.CutPrefix(line, "PROBLEM: "); ok {
			t.Error(strings.TrimSpace(p))
		}
	}
	if strings.Contains(string(out), "WARNING: DATA RACE") {
		t.Errorf("a data race:\n%s", out)
	}
	if ctx.Err() != nil {
		t.Errorf("the process of the case did not end: %v", err)
	}
	return string(out)
}

func atTheLimit(name string, purged bool, free int) (problems []string) {
	problem := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	sv := Secure(useSecret)
	for _, err := range []error{
		Manager.StoreEnclave("enclave", []byte(useSecret)),
		Manager.StoreEnclave("two-pages", bytes.Clone(limitTwoPages)),
		Manager.Store("buffer", []byte(useSecret)),
	} {
		if err != nil {
			panic(err)
		}
	}
	if purged {
		memguard.Purge()
	}
	c := limitCalls[name]
	refused := free < c.pages && !(purged && name == "Use of a buffer")

	lift := limitTo(free)
	returned, err := returns(limitTimeout, func() error { return c.call(sv) })
	lift()
	switch {
	case !returned:
		problem("%s did not return in %v", name, limitTimeout)
	case refused:
		if err == nil || !strings.Contains(err.Error(), limitRefusal+":"+c.key) {
			problem("%s: got error %v, want %s:%s", name, err, limitRefusal, c.key)
		} else if !strings.Contains(err.Error(), "limit reached?") {
			problem("%s: the error does not have the cause: %v", name, err)
		}
	case err != nil && !purged:
		problem("%s: %v", name, err)
	case err != nil && strings.Contains(err.Error(), limitRefusal):
		problem("%s: refused with %d free pages: %v", name, free, err)
	}

	// A refusal destroys nothing: with a higher limit each secret is there.
	if returned && !purged {
		want := map[string]string{
			"enclave": useSecret, "two-pages": string(limitTwoPages), "buffer": useSecret, sv.Key: useSecret,
		}
		if c := map[string]string{"StoreEnclave": "enclave", "Store of a new value": "buffer"}[name]; c != "" && !refused {
			want[c] = limitReplaced
		}
		for key, secret := range want {
			var got []byte
			ok, err := returns(limitTimeout, func() (err error) { got, err = Manager.Get(key); return err })
			if !ok || err != nil || string(got) != secret {
				problem("after %s, Get of %s: returned %v, %d bytes, error %v", name, key, ok, len(got), err)
			}
		}
	}
	if ok, err := returns(limitTimeout, destroyAll); !ok || err != nil {
		problem("after %s, DestroyAll: returned %v, error %v", name, ok, err)
	}
	return problems
}

// At the limit memguard waits for a lock that it holds itself. No call may
// reach that: with too little memory it returns an error, and the secrets stay
// (BUG-171).
func TestAtTheLimitOfTheLockedMemory(t *testing.T) {
	for name, c := range limitCalls {
		for _, state := range []string{"alive", "purged"} {
			for free := range 8 {
				id := fmt.Sprintf("%s/key_%s %d", name, state, free)
				t.Run(id, func(t *testing.T) {
					t.Parallel()
					out := runLimitCase(t, id)
					// Secure cannot return an error: it logs it and ends the process.
					ended := name == "Secure" && free < c.pages
					if done := strings.Contains(out, "CASE DONE"); done == ended {
						t.Errorf("the case went to its end: %v, want %v; its output:\n%s", done, !ended, out)
					}
					if ended && !strings.Contains(out, limitRefusal+":cfg_s_") {
						t.Errorf("the output does not have %s:\n%s", limitRefusal, out)
					}
				})
			}
		}
	}
}

// moreThreadsAtTheLimit uses more threads after limitTo, and checks that the
// pages it left are still free.
func moreThreadsAtTheLimit() (problems []string) {
	lift := limitTo(keyPages)
	defer lift()
	release := make(chan struct{})
	defer close(release)
	for range 8 {
		up := make(chan struct{})
		go func() {
			runtime.LockOSThread()
			close(up)
			<-release
		}()
		<-up
	}
	if err := checkLockedMemory("threads", 0, keyPages); err != nil {
		problems = append(problems, err.Error())
	}
	return problems
}

// A thread that starts during a case takes none of the memory that the case has
// (BUG-232).
func TestThreadsTakeNoneOfTheLimitOfACase(t *testing.T) {
	if out := runLimitCase(t, "more threads"); !strings.Contains(out, "CASE DONE") {
		t.Errorf("the case did not go to its end:\n%s", out)
	}
}

// manyCallsAtTheLimit calls from many goroutines, with memory for one or two of
// them. A call that takes the memory which another call has just checked would
// make memguard wait or purge.
func manyCallsAtTheLimit() (problems []string) {
	for _, err := range []error{
		Manager.StoreEnclave("enclave", []byte(useSecret)),
		Manager.Store("buffer", []byte(useSecret)),
	} {
		if err != nil {
			panic(err)
		}
	}
	check := func(plain []byte) error {
		if string(plain) != useSecret {
			return fmt.Errorf("got %q", plain)
		}
		return nil
	}
	calls := []func() error{
		func() error {
			got, err := Manager.Get("enclave")
			if err != nil {
				return err
			}
			return check(got)
		},
		func() error { return Manager.Use("enclave", check) },
		func() error { return Manager.Use("buffer", check) },
		func() error { return Manager.StoreEnclave("enclave", []byte(useSecret)) },
	}
	lift := limitTo(6)
	results := make(chan error)
	for i := range 12 {
		go func() {
			ok, err := returns(5*limitTimeout, func() error {
				for range 200 {
					if err := calls[i%len(calls)](); err != nil && !strings.Contains(err.Error(), limitRefusal) {
						return err
					}
				}
				return nil
			})
			if !ok {
				err = fmt.Errorf("call %d waits", i%len(calls))
			}
			results <- err
		}()
	}
	for range 12 {
		if err := <-results; err != nil {
			problems = append(problems, err.Error())
		}
	}
	lift()
	for _, key := range []string{"enclave", "buffer"} {
		var got []byte
		ok, err := returns(limitTimeout, func() (err error) { got, err = Manager.Get(key); return err })
		if !ok || err != nil || string(got) != useSecret {
			problems = append(problems, fmt.Sprintf("Get of %s after it: returned %v, %q, error %v", key, ok, got, err))
		}
	}
	return problems
}

// Calls that run at the same time do not take the memory of one another.
func TestManyCallsAtTheLimitOfTheLockedMemory(t *testing.T) {
	if out := runLimitCase(t, "many calls"); !strings.Contains(out, "CASE DONE") {
		t.Errorf("the case did not go to its end:\n%s", out)
	}
}

// memguardWaits stores three secrets and makes memguard wait for ever, with a
// call from outside this package, which no check here can prevent. The limit
// stays low until lift is called.
func memguardWaits() (lift func(), problem string) {
	for _, err := range []error{
		Manager.StoreEnclave("enclave", []byte(useSecret)),
		Manager.Store("buffer", []byte(useSecret)),
		Manager.Store("other", []byte(useSecret)),
	} {
		if err != nil {
			panic(err)
		}
	}
	enclave := Manager.Memories["enclave"].Enclave
	lift = limitTo(1)
	if ok, err := returns(limitTimeout, func() error { _, err := enclave.Open(); return err }); ok {
		return lift, fmt.Sprintf("memguard did not wait, so the case tests nothing: error %v", err)
	}
	return lift, ""
}

// whileACallWaits checks that the calls that need memguard may wait too, but not
// the ones that a program needs to go on and to stop.
func whileACallWaits() (problems []string) {
	lift, problem := memguardWaits()
	if problem != "" {
		return []string{problem}
	}
	lift()
	nothing := func([]byte) error { return nil }
	for name, call := range map[string]func() error{
		"Get":             func() error { _, err := Manager.Get("enclave"); return err },
		"Use":             func() error { return Manager.Use("enclave", nothing) },
		"Use of a buffer": func() error { return Manager.Use("buffer", nothing) },
		"StoreEnclave":    func() error { return Manager.StoreEnclave("enclave", []byte("new")) },
		"Store":           func() error { return Manager.Store("other", []byte("new")) },
	} {
		if ok, err := returns(limitTimeout/10, call); ok && err != nil {
			problems = append(problems, fmt.Sprintf("%s: %v", name, err))
		}
	}
	return append(problems, callsThatReturn()...)
}

// whileAStoreWaits checks the same when Store waits too: the limit is still low,
// so it gets no memory, and its purge waits behind the call from outside. Store
// is the only call of this package before the checks, so no other one can hold
// it up before it calls memguard.
func whileAStoreWaits() (problems []string) {
	lift, problem := memguardWaits()
	if problem != "" {
		return []string{problem}
	}
	if ok, err := returns(limitTimeout, func() error { return Manager.Store("new", []byte("new")) }); ok {
		return []string{fmt.Sprintf("Store did not wait, so the case tests nothing: error %v", err)}
	}
	problems = callsThatReturn()
	lift()
	if ok, err := returns(limitTimeout, destroyAll); !ok || err != nil {
		problems = append(problems, fmt.Sprintf("DestroyAll with a higher limit: returned %v, error %v", ok, err))
	}
	return problems
}

// callsThatReturn makes the calls that return also while memguard waits.
func callsThatReturn() (problems []string) {
	for _, c := range []struct {
		name string
		call func() error
	}{
		{"Get of a buffer", func() error {
			got, err := Manager.Get("buffer")
			if err == nil && string(got) != useSecret {
				err = fmt.Errorf("got %q", got)
			}
			return err
		}},
		{"Exists", func() error { Manager.Exists("enclave"); return nil }},
		{"Delete", func() error { Manager.Delete("other"); return nil }},
		{"DestroyAll", destroyAll},
	} {
		if ok, err := returns(limitTimeout, c.call); !ok || err != nil {
			problems = append(problems, fmt.Sprintf("%s: returned %v, error %v", c.name, ok, err))
		}
	}
	return problems
}

// app.Stop calls DestroyAll, so a program can stop also when a call of memguard
// waits for ever (BUG-171).
func TestDestroyAllWhileACallWaits(t *testing.T) {
	for _, name := range []string{"a call that waits", "a store that waits"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if out := runLimitCase(t, name); !strings.Contains(out, "CASE DONE") {
				t.Errorf("the case did not go to its end:\n%s", out)
			}
		})
	}
}
