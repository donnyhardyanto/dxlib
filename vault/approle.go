package vault

import (
	"context"
	"crypto/tls"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/hashicorp/go-cleanhttp"
	vault "github.com/hashicorp/vault/api"
)

// AppRoleConfig configures a DXAppRoleClient: a client for HashiCorp Vault or
// OpenBao that logs in with AppRole, keeps its token alive and reads and
// writes KV version 2 secrets by path and version.
type AppRoleConfig struct {
	// Address is the server's URL, for example https://vault.example:8200.
	Address string
	// CAFile is a PEM file of the CA (or CAs) that signed the server's
	// certificate. Empty: the system roots.
	CAFile string
	// RoleIDFile and SecretIDFile hold the AppRole role_id and secret_id.
	// Both files are read again at every login, never cached, so a secret_id
	// rotated on disk is used at the next login without a restart.
	RoleIDFile   string
	SecretIDFile string
	// AppRoleMount is the mount of the AppRole auth method. Default "approle".
	AppRoleMount string
	// Timeout of each request. Default 30 s.
	Timeout time.Duration
	// OnAuthError, when set, is called from the renewal goroutine whenever a
	// renewal or a login fails, with an error that names the operation and
	// the server, never a credential. A service turns it into its warning.
	OnAuthError func(err error)
	// OnLogin, when set, is called from the renewal goroutine after a login
	// that followed a failed renewal or a failed login succeeded.
	OnLogin func()
}

// DXAppRoleClient is safe for concurrent use. Start logs in and starts the
// renewal goroutine; Stop ends it.
//
// Renewal: the token is renewed when two thirds of its TTL have passed. When
// the renewal fails, the token is not renewable, or what is left of it after
// a renewal is under a third of the TTL it had at login (it is near its
// max TTL), the client logs in again. A failed login is retried with a
// backoff of 1 s doubling to 1 min, each failure reported to OnAuthError.
type DXAppRoleClient struct {
	cfg    AppRoleConfig
	client *vault.Client

	mu        sync.Mutex
	loginTTL  time.Duration
	ttl       time.Duration
	renewable bool
	started   bool
	stopped   bool

	stopOnce sync.Once
	stop     chan struct{}
	done     chan struct{}
	// stopCtx is cancelled by Stop, so a renewal or login the loop has in
	// flight ends at once instead of after cfg.Timeout (BUG-112).
	stopCtx    context.Context
	stopCancel context.CancelFunc

	// after is time.After; tests replace it to drive the renewal loop.
	after func(time.Duration) <-chan time.Time
}

// KVSecret is one version of a KV v2 secret.
type KVSecret struct {
	Data        map[string]any
	Version     int
	CreatedTime time.Time
	// Deleted is true for a version that was deleted (soft) or destroyed;
	// Data is nil then.
	Deleted bool
}

// KVMetadata is the metadata of a KV v2 path.
type KVMetadata struct {
	CurrentVersion int
	OldestVersion  int
	MaxVersions    int
	UpdatedTime    time.Time
}

// NewAppRoleClient builds the client. It reads no file and makes no request;
// Login or Start does.
//
// The client is configured from AppRoleConfig alone. The VAULT_* environment
// variables the Vault API client reads by itself are ignored: VAULT_ADDR,
// VAULT_AGENT_ADDR, VAULT_TOKEN, VAULT_NAMESPACE, VAULT_HEADERS,
// VAULT_CACERT, VAULT_CACERT_BYTES, VAULT_CAPATH, VAULT_CLIENT_CERT,
// VAULT_CLIENT_KEY, VAULT_SKIP_VERIFY, VAULT_TLS_SERVER_NAME,
// VAULT_CLIENT_TIMEOUT, VAULT_MAX_RETRIES, VAULT_RATE_LIMIT,
// VAULT_SRV_LOOKUP, VAULT_DISABLE_REDIRECTS, VAULT_HTTP_PROXY,
// VAULT_PROXY_ADDR and VAULT_WRAP_TTL. So the requests go to Address only,
// the server's certificate is always verified against CAFile (or the system
// roots), no answer is response-wrapped, and the client holds no token until
// its first login. The transport is a new one of its own, never
// http.DefaultTransport, so nothing set on that reaches the client. A malformed value in one
// of those variables (VAULT_SKIP_VERIFY=maybe) still fails NewAppRoleClient,
// since the API client parses them before anything can override them. The
// standard HTTPS_PROXY, HTTP_PROXY and NO_PROXY variables apply, as for any
// Go HTTP client.
func NewAppRoleClient(cfg AppRoleConfig) (*DXAppRoleClient, error) {
	if cfg.Address == "" {
		return nil, errors.New("vault approle client: Address is empty")
	}
	if cfg.RoleIDFile == "" || cfg.SecretIDFile == "" {
		return nil, errors.Errorf("vault approle client for %s: RoleIDFile and SecretIDFile must both be set", cfg.Address)
	}
	if cfg.AppRoleMount == "" {
		cfg.AppRoleMount = "approle"
	}
	cfg.AppRoleMount = strings.Trim(cfg.AppRoleMount, "/")
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	config, err := appRoleAPIConfig(cfg)
	if err != nil {
		return nil, err
	}
	c, err := vault.NewClient(config)
	if err != nil {
		return nil, errors.Wrapf(err, "vault approle client for %s: client creation", cfg.Address)
	}
	// NewClient takes VAULT_TOKEN, VAULT_NAMESPACE and VAULT_HEADERS from the
	// environment: drop them, keeping only the header the API client sends
	// on every request.
	c.ClearToken()
	c.ClearNamespace()
	c.SetHeaders(http.Header{vault.RequestHeaderName: []string{"true"}})
	c.SetWrappingLookupFunc(noWrapping)
	stopCtx, stopCancel := context.WithCancel(context.Background())
	return &DXAppRoleClient{
		cfg:        cfg,
		client:     c,
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
		stopCtx:    stopCtx,
		stopCancel: stopCancel,
		after:      time.After,
	}, nil
}

// noWrapping asks for no response wrapping on any request. Without it the
// API client falls back to DefaultWrappingLookupFunc, which wraps every
// answer for VAULT_WRAP_TTL when that is set: a login would return a
// wrapping token instead of the client token, and a KV read a wrapped answer.
func noWrapping(_, _ string) string { return "" }

// appRoleAPIConfig is the API configuration of cfg, with everything
// DefaultConfig took from the environment reset to what cfg says or to the
// API client's defaults.
func appRoleAPIConfig(cfg AppRoleConfig) (*vault.Config, error) {
	config := vault.DefaultConfig()
	if config.Error != nil {
		return nil, errors.Wrapf(config.Error, "vault approle client for %s: default configuration", cfg.Address)
	}
	config.Address = cfg.Address
	config.AgentAddress = ""
	config.Timeout = cfg.Timeout
	config.MaxRetries = 2
	config.Limiter = nil
	config.SRVLookup = false
	config.DisableRedirects = false
	// A new transport: the one DefaultConfig built carries the environment's
	// TLS settings (InsecureSkipVerify, CAs, client certificate, server name)
	// and proxy, and ConfigureTLS can add to them but never clear them. Built
	// by cleanhttp, not cloned from http.DefaultTransport: a process may have
	// replaced that with another RoundTripper, or changed its settings.
	transport := cleanhttp.DefaultPooledTransport()
	transport.Proxy = http.ProxyFromEnvironment
	transport.TLSHandshakeTimeout = 10 * time.Second
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	config.HttpClient.Transport = transport
	if err := config.ConfigureTLS(&vault.TLSConfig{CACert: cfg.CAFile}); err != nil {
		return nil, errors.Wrapf(err, "vault approle client for %s: CA file %s", cfg.Address, cfg.CAFile)
	}
	return config, nil
}

// Client is the underlying API client, for calls this type does not wrap.
func (c *DXAppRoleClient) Client() *vault.Client { return c.client }

// Address is the configured server address.
func (c *DXAppRoleClient) Address() string { return c.cfg.Address }

func readTrimmedFile(what, path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", errors.Wrapf(err, "read %s file %s", what, path)
	}
	s := strings.TrimSpace(string(b))
	if s == "" {
		return "", errors.Errorf("%s file %s is empty", what, path)
	}
	return s, nil
}

// Login reads the role_id and secret_id files and logs in. The new token
// replaces the old one at once.
func (c *DXAppRoleClient) Login(ctx context.Context) error {
	roleID, err := readTrimmedFile("role_id", c.cfg.RoleIDFile)
	if err != nil {
		return errors.Wrapf(err, "vault approle login at %s", c.cfg.Address)
	}
	secretID, err := readTrimmedFile("secret_id", c.cfg.SecretIDFile)
	if err != nil {
		return errors.Wrapf(err, "vault approle login at %s", c.cfg.Address)
	}
	loginPath := "auth/" + c.cfg.AppRoleMount + "/login"
	// The login request must not carry the previous token: a revoked token
	// on the request makes some servers refuse the login. CloneWithHeaders,
	// not Clone: a clone builds a new API client, which takes VAULT_TOKEN,
	// VAULT_NAMESPACE and VAULT_HEADERS from the environment again; copying
	// this client's headers over replaces the last two, and ClearToken the
	// first.
	lc, err := c.client.CloneWithHeaders()
	if err != nil {
		return errors.Wrapf(err, "vault approle login at %s: clone client", c.cfg.Address)
	}
	lc.ClearToken()
	// A clone does not copy the wrapping lookup function: set it again.
	lc.SetWrappingLookupFunc(noWrapping)
	secret, err := lc.Logical().WriteWithContext(ctx, loginPath, map[string]any{
		"role_id":   roleID,
		"secret_id": secretID,
	})
	if err != nil {
		return errors.Wrapf(err, "vault approle login at %s (%s)", c.cfg.Address, loginPath)
	}
	if secret == nil || secret.Auth == nil || secret.Auth.ClientToken == "" {
		return errors.Errorf("vault approle login at %s (%s): the answer holds no token", c.cfg.Address, loginPath)
	}
	ttl := time.Duration(secret.Auth.LeaseDuration) * time.Second
	c.client.SetToken(secret.Auth.ClientToken)
	c.mu.Lock()
	c.loginTTL = ttl
	c.ttl = ttl
	c.renewable = secret.Auth.Renewable
	c.mu.Unlock()
	return nil
}

// TokenTTL is the TTL of the current token as of its last login or renewal,
// and whether it is renewable.
func (c *DXAppRoleClient) TokenTTL() (time.Duration, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ttl, c.renewable
}

// Renew renews the current token once.
func (c *DXAppRoleClient) Renew(ctx context.Context) error {
	secret, err := c.client.Auth().Token().RenewSelfWithContext(ctx, 0)
	if err != nil {
		return errors.Wrapf(err, "vault token renewal at %s", c.cfg.Address)
	}
	if secret == nil || secret.Auth == nil {
		return errors.Errorf("vault token renewal at %s: the answer holds no auth block", c.cfg.Address)
	}
	c.mu.Lock()
	c.ttl = time.Duration(secret.Auth.LeaseDuration) * time.Second
	c.renewable = secret.Auth.Renewable
	c.mu.Unlock()
	return nil
}

// Start logs in and starts the renewal goroutine. A failed first login is
// returned and starts nothing. Start on a running client logs in again and
// returns. A stopped client cannot be started again: Start after Stop
// returns an error; build a new client instead.
func (c *DXAppRoleClient) Start(ctx context.Context) error {
	c.mu.Lock()
	stopped := c.stopped
	c.mu.Unlock()
	if stopped {
		return errors.Errorf("vault approle client for %s: Start after Stop; a stopped client cannot be started again, build a new one", c.cfg.Address)
	}
	if err := c.Login(ctx); err != nil {
		return err
	}
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return errors.Errorf("vault approle client for %s: stopped while Start was logging in", c.cfg.Address)
	}
	if c.started {
		c.mu.Unlock()
		return nil
	}
	c.started = true
	c.mu.Unlock()
	go c.renewLoop()
	return nil
}

// Stop ends the renewal goroutine and waits for it. The token is kept; it
// runs out on its own. The client cannot be started again afterwards.
func (c *DXAppRoleClient) Stop() {
	c.mu.Lock()
	c.stopped = true
	started := c.started
	c.mu.Unlock()
	c.stopOnce.Do(func() {
		close(c.stop)
		if c.stopCancel != nil {
			c.stopCancel()
		}
	})
	if started {
		<-c.done
	}
}

// requestContext is the context of one request of the renewal loop: it ends
// after cfg.Timeout or when Stop is called.
func (c *DXAppRoleClient) requestContext() (context.Context, context.CancelFunc) {
	parent := c.stopCtx
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(parent, c.cfg.Timeout)
}

// stopping reports whether Stop has been called.
func (c *DXAppRoleClient) stopping() bool {
	select {
	case <-c.stop:
		return true
	default:
		return false
	}
}

func (c *DXAppRoleClient) report(err error) {
	if c.cfg.OnAuthError != nil {
		c.cfg.OnAuthError(err)
	}
}

// nextAction says how long to wait and whether a login (not a renewal) is due
// after the wait. ok is false when the token never expires: nothing to do.
func (c *DXAppRoleClient) nextAction() (wait time.Duration, relogin bool, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ttl <= 0 {
		return 0, false, false
	}
	wait = c.ttl * 2 / 3
	relogin = !c.renewable || c.ttl < c.loginTTL/3
	return wait, relogin, true
}

func (c *DXAppRoleClient) renewLoop() {
	defer close(c.done)
	for {
		wait, relogin, ok := c.nextAction()
		if !ok {
			return
		}
		select {
		case <-c.stop:
			return
		case <-c.after(wait):
		}
		ctx, cancel := c.requestContext()
		var err error
		if !relogin {
			err = c.Renew(ctx)
			if err != nil {
				if c.stopping() {
					cancel()
					return
				}
				c.report(err)
			}
		}
		cancel()
		if relogin || err != nil {
			if !c.loginWithBackoff() {
				return
			}
		}
	}
}

// loginWithBackoff logs in until it succeeds or Stop is called (false).
func (c *DXAppRoleClient) loginWithBackoff() bool {
	backoff := time.Second
	failed := false
	for {
		ctx, cancel := c.requestContext()
		err := c.Login(ctx)
		cancel()
		if err != nil && c.stopping() {
			return false
		}
		if err == nil {
			if failed && c.cfg.OnLogin != nil {
				c.cfg.OnLogin()
			}
			return true
		}
		failed = true
		c.report(err)
		select {
		case <-c.stop:
			return false
		case <-c.after(backoff):
		}
		backoff *= 2
		if backoff > time.Minute {
			backoff = time.Minute
		}
	}
}

func kvWhere(mount, path string) string {
	return strings.Trim(mount, "/") + "/" + strings.TrimLeft(path, "/")
}

func toKVSecret(s *vault.KVSecret) *KVSecret {
	r := &KVSecret{Data: s.Data}
	if s.VersionMetadata != nil {
		r.Version = s.VersionMetadata.Version
		r.CreatedTime = s.VersionMetadata.CreatedTime
		r.Deleted = !s.VersionMetadata.DeletionTime.IsZero() || s.VersionMetadata.Destroyed
	}
	return r
}

// KVRead reads the latest version of a KV v2 secret at mount/path. Errors name
// the path, never a value.
func (c *DXAppRoleClient) KVRead(ctx context.Context, mount, path string) (*KVSecret, error) {
	s, err := c.client.KVv2(mount).Get(ctx, path)
	if err != nil {
		return nil, errors.Wrapf(err, "vault kv read %s (latest) at %s", kvWhere(mount, path), c.cfg.Address)
	}
	return toKVSecret(s), nil
}

// KVReadVersion reads one version of a KV v2 secret. Version 0 is the latest.
func (c *DXAppRoleClient) KVReadVersion(ctx context.Context, mount, path string, version int) (*KVSecret, error) {
	if version == 0 {
		return c.KVRead(ctx, mount, path)
	}
	s, err := c.client.KVv2(mount).GetVersion(ctx, path, version)
	if err != nil {
		return nil, errors.Wrapf(err, "vault kv read %s version %d at %s", kvWhere(mount, path), version, c.cfg.Address)
	}
	return toKVSecret(s), nil
}

// KVMetadata reads the metadata of a KV v2 path, its current version
// included, without reading any value.
func (c *DXAppRoleClient) KVMetadata(ctx context.Context, mount, path string) (*KVMetadata, error) {
	m, err := c.client.KVv2(mount).GetMetadata(ctx, path)
	if err != nil {
		return nil, errors.Wrapf(err, "vault kv metadata %s at %s", kvWhere(mount, path), c.cfg.Address)
	}
	return &KVMetadata{
		CurrentVersion: m.CurrentVersion,
		OldestVersion:  m.OldestVersion,
		MaxVersions:    m.MaxVersions,
		UpdatedTime:    m.UpdatedTime,
	}, nil
}

// KVCurrentVersion is KVMetadata's CurrentVersion.
func (c *DXAppRoleClient) KVCurrentVersion(ctx context.Context, mount, path string) (int, error) {
	m, err := c.KVMetadata(ctx, mount, path)
	if err != nil {
		return 0, err
	}
	return m.CurrentVersion, nil
}

// KVWrite writes data as a new version of mount/path and returns that version.
func (c *DXAppRoleClient) KVWrite(ctx context.Context, mount, path string, data map[string]any) (int, error) {
	s, err := c.client.KVv2(mount).Put(ctx, path, data)
	if err != nil {
		return 0, errors.Wrapf(err, "vault kv write %s at %s", kvWhere(mount, path), c.cfg.Address)
	}
	if s == nil || s.VersionMetadata == nil {
		return 0, errors.Errorf("vault kv write %s at %s: the answer holds no version", kvWhere(mount, path), c.cfg.Address)
	}
	return s.VersionMetadata.Version, nil
}

// KVDeleteVersions soft-deletes the given versions of mount/path (they can be
// undeleted on the server; the metadata and the other versions stay).
func (c *DXAppRoleClient) KVDeleteVersions(ctx context.Context, mount, path string, versions ...int) error {
	if len(versions) == 0 {
		return errors.Errorf("vault kv delete versions %s at %s: no version given", kvWhere(mount, path), c.cfg.Address)
	}
	if err := c.client.KVv2(mount).DeleteVersions(ctx, path, versions); err != nil {
		return errors.Wrapf(err, "vault kv delete versions %v of %s at %s", versions, kvWhere(mount, path), c.cfg.Address)
	}
	return nil
}
