package fcm

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"firebase.google.com/go/v4/messaging"
	"github.com/donnyhardyanto/dxlib/utils"
	"google.golang.org/api/option"
)

// fakeFCM answers the OAuth token request a service account makes (at its
// token_uri) and the FCM v1 send, and records which project each send named.
type fakeFCM struct {
	srv   *httptest.Server
	mu    sync.Mutex
	sends []string // request paths of the sends
	auth  []string // Authorization headers of the sends
}

func newFakeFCM(t *testing.T) *fakeFCM {
	t.Helper()
	f := &fakeFCM{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/token":
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "test-access-token", "token_type": "Bearer", "expires_in": 3600})
		case strings.HasSuffix(r.URL.Path, "/messages:send"):
			f.mu.Lock()
			f.sends = append(f.sends, r.URL.Path)
			f.auth = append(f.auth, r.Header.Get("Authorization"))
			f.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "projects/x/messages/1"})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

// serviceAccount is a service account JSON with a key made for the test and
// its token_uri on the fake server.
func serviceAccount(t *testing.T, f *fakeFCM, projectID string) utils.JSON {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return utils.JSON{
		"type":           "service_account",
		"project_id":     projectID,
		"private_key_id": "test-key-id",
		"private_key":    string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
		"client_email":   "sender@" + projectID + ".example.invalid",
		"client_id":      "1",
		"token_uri":      f.srv.URL + "/token",
	}
}

func send(t *testing.T, sa *FirebaseServiceAccount) {
	t.Helper()
	if _, err := sa.Client.Send(context.Background(), &messaging.Message{Token: "device-token", Notification: &messaging.Notification{Title: "t", Body: "b"}}); err != nil {
		t.Fatalf("Send: %v", err)
	}
}

func TestStoreApplicationVersionEndpointAndReplaceOnNewVersion(t *testing.T) {
	f := newFakeFCM(t)
	fam := NewFirebaseAppManager()
	ctx := context.Background()
	endpoint := option.WithEndpoint(f.srv.URL + "/v1")

	v1, err := fam.StoreApplicationVersion(ctx, 7, "1", serviceAccount(t, f, "project-one"), endpoint)
	if err != nil {
		t.Fatalf("version 1: %v", err)
	}
	send(t, v1)

	again, err := fam.StoreApplicationVersion(ctx, 7, "1", serviceAccount(t, f, "project-ignored"), endpoint)
	if err != nil {
		t.Fatal(err)
	}
	if again != v1 {
		t.Fatal("the same version built a new client instead of returning the cached one")
	}

	v2, err := fam.StoreApplicationVersion(ctx, 7, "2", serviceAccount(t, f, "project-two"), endpoint)
	if err != nil {
		t.Fatalf("version 2: %v", err)
	}
	if v2 == v1 || v2.CredentialVersion != "2" {
		t.Fatalf("version 2 did not replace the cached client (same=%v, version=%q)", v2 == v1, v2.CredentialVersion)
	}
	if cached, _ := fam.GetServiceAccount(7); cached != v2 {
		t.Fatal("GetServiceAccount does not return the replacing client")
	}
	send(t, v2)
	// The client handed out before still works.
	send(t, v1)

	f.mu.Lock()
	defer f.mu.Unlock()
	want := []string{
		"/v1/projects/project-one/messages:send",
		"/v1/projects/project-two/messages:send",
		"/v1/projects/project-one/messages:send",
	}
	if strings.Join(f.sends, ",") != strings.Join(want, ",") {
		t.Fatalf("sends went to %v, want %v", f.sends, want)
	}
	for _, a := range f.auth {
		if a != "Bearer test-access-token" {
			t.Fatalf("a send carried %q, not the token from the service account's token_uri", a)
		}
	}
}

func TestStoreApplicationKeepsTheCachedClient(t *testing.T) {
	f := newFakeFCM(t)
	fam := NewFirebaseAppManager()
	ctx := context.Background()
	a, err := fam.StoreApplication(ctx, 9, serviceAccount(t, f, "project-a"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := fam.StoreApplication(ctx, 9, serviceAccount(t, f, "project-b"))
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatal("StoreApplication replaced the cached client; it keeps it, as before")
	}
}

func TestStoreApplicationVersionConcurrentSameVersionBuildsOne(t *testing.T) {
	f := newFakeFCM(t)
	fam := NewFirebaseAppManager()
	sa := serviceAccount(t, f, "project-c")
	var wg sync.WaitGroup
	got := make([]*FirebaseServiceAccount, 8)
	for i := range got {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c, err := fam.StoreApplicationVersion(context.Background(), 3, "5", sa)
			if err != nil {
				t.Error(err)
			}
			got[i] = c
		}(i)
	}
	wg.Wait()
	for _, c := range got[1:] {
		if c != got[0] {
			t.Fatal("concurrent callers with the same version got different clients")
		}
	}
}
