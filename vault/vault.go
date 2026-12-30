package vault

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/donnyhardyanto/dxlib/core"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/internal/spanreason"
	"github.com/donnyhardyanto/dxlib/log"
	dxlibOtel "github.com/donnyhardyanto/dxlib/otel"
	"github.com/donnyhardyanto/dxlib/utils"
	vault "github.com/hashicorp/vault/api"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

/*
	type DXVaultInterface interface {
		Start() (err error)
		GetStringOrDefault(v string, d string) string
		GetIntOrDefault(v string, d int) int
		GetInt64OrDefault(v string, d int64) int64
		GetBoolOrDefault(v string, d bool) bool
	}
*/
type DXVault struct {
	Vendor  string
	Address string
	Token   string
	Prefix  string
	Path    string
}

type Prefix map[string]*DXVault

func NewVaultVendor(vendor string, address string, token string, prefix string, path string) *DXVault {
	return &DXVault{
		Vendor:  vendor,
		Address: address,
		Token:   token,
		Prefix:  prefix,
		Path:    path,
	}
}

type DXHashicorpVault struct {
	DXVault
	Client *vault.Client
}

/*
func NewHashiCorpVault(address string, token string, prefix string, path string) *DXHashicorpVault {
	v := &DXHashicorpVault{
		DXVault: DXVault{
			Vendor:  "HASHICORP-VAULT",
			Address: address,
			Token:   token,
			Prefix:  prefix,
			Path:    path,
		},
	}
	return v
}*/

func NewHashiCorpVault(address string, token string, prefix string, path string) *DXHashicorpVault {
	v := &DXHashicorpVault{
		DXVault: *NewVaultVendor(
			"HASHICORP-VAULT",
			address,
			token,
			prefix,
			path,
		),
	}
	return v
}

func (hv *DXHashicorpVault) Start() (err error) {
	config := vault.DefaultConfig()
	config.Address = hv.Address
	hv.Client, err = vault.NewClient(config)
	if err != nil {
		return errors.Wrap(err, "ERROR_IN_HASHICORP_VAULT_CLIENT_CREATION")
	}
	hv.Client.SetToken(hv.Token)
	return nil
}

// spanErrorText is the status text of the span of a failed call: the operation
// and the reason. The text of a Vault error has the URL and what the server
// wrote, so the reason is the HTTP status, a text of spanreason, or the Go type
// of the error. The caller still gets the whole error.
func spanErrorText(opName string, err error) string {
	prefix := "vault " + opName + ": "
	var respErr *vault.ResponseError
	if errors.As(err, &respErr) {
		return fmt.Sprintf("%sHTTP %d (the text of the server is left out)", prefix, respErr.StatusCode)
	}
	if reason, ok := spanreason.Of(err); ok {
		return prefix + reason
	}
	return fmt.Sprintf("%serror of type %T; its text is left out, it can hold a private value", prefix, errors.Cause(err))
}

func (hv *DXHashicorpVault) vaultOtelStart(ctx context.Context, opName string) (context.Context, func(err error)) {
	if !core.IsOtelEnabled {
		return ctx, func(error) { /* no-op: OTel disabled */ }
	}
	ctx, s := otel.Tracer("dxlib.vault").Start(ctx, "vault."+opName,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("peer.service", "vault"),
			attribute.String("vault.operation", opName),
			attribute.String("vault.path", hv.Path),
			attribute.String("server.address", hv.Address),
		),
	)
	start := time.Now()
	attrs := metric.WithAttributes(
		attribute.String("peer.service", "vault"),
		attribute.String("vault.operation", opName),
	)
	return ctx, func(err error) {
		dxlibOtel.HTTPClientDuration.Record(ctx, time.Since(start).Seconds(), attrs)
		dxlibOtel.HTTPClientCount.Add(ctx, 1, attrs)
		if err != nil {
			s.SetStatus(codes.Error, spanErrorText(opName, err))
		}
		s.End()
	}
}

/*func (hv *DXHashicorpVault) ResolveAsInt64(v string) (int64, error) {
	s, err := hv.VaultMapString(&log.Log, v)
	if err != nil {
		return 0, err
	}
	if s != "" {
		parsedValue, parseErr := strconv.ParseInt(s, 10, 64)
		if parseErr != nil {
			return 0, errors.Wrapf(parseErr, "failed to parse int64 from vault value: %s", v)
		}
		return parsedValue, nil
	}
	return 0, nil
}

func (hv *DXHashicorpVault) ResolveAsInt(v string) (int, error) {
	s, err := hv.VaultMapString(&log.Log, v)
	if err != nil {
		return 0, err
	}
	if s != "" {
		parsedValue, parseErr := strconv.ParseInt(s, 10, 32)
		if parseErr != nil {
			return 0, errors.Wrapf(parseErr, "failed to parse int from vault value: %s", v)
		}
		return int(parsedValue), nil
	}
	return 0, nil
}

func (hv *DXHashicorpVault) ResolveAsBool(v string) (bool, error) {
	s, err := hv.VaultMapString(&log.Log, v)
	if err != nil {
		return false, err
	}
	if s == "" {
		return false, nil
	}
	s = strings.TrimSpace(s)
	s = strings.ToLower(s)
	if slices.Contains([]string{"true", "yes", "on", "1"}, s) {
		return true, nil
	}
	if slices.Contains([]string{"false", "no", "off", "0"}, s) {
		return false, nil
	}
	parsedValue, parseErr := strconv.ParseInt(s, 10, 32)
	if parseErr != nil {
		return false, errors.Wrapf(parseErr, "failed to parse bool from vault value: %s", v)
	}
	return parsedValue > 0, nil
}

func (hv *DXHashicorpVault) ResolveAsString(v string) (string, error) {
	return hv.VaultMapString(&log.Log, v)
}
*/

func (hv *DXHashicorpVault) GetString(ctx context.Context, key string) (string, error) {
	data, err := hv.VaultGetData(ctx, &log.Log)
	if err != nil {
		return "", err
	}

	// Use utils.GetStringFromKV for safe type conversion
	dvv, err := utils.GetStringFromKV(data, key)
	if err != nil {
		return "", err
	}
	return dvv, nil
}

// envOrDefault is the FALLBACK used after a Vault miss: return os.Getenv(key) when set
// (non-empty), else the literal default d. Precedence is VAULT-FIRST, env-fallback —
// a key present in Vault always wins; the process env (docker run.env/key.env) only
// fills what Vault lacks. The Vault key name IS the env var name (e.g. DB_POSTGRES_ADDRESS),
// so infra connection config can live with the deploy while secrets stay in Vault.
// Config-source labels for the startup log. The Get*OrEnvOrDefault family reports WHICH TIER
// supplied each value, because that is the only thing that makes a key-name mismatch visible.
//
// Why this exists: a reader looked up INNER_BOOTSTRAP_PQC_ENABLED while every setter
// wrote INNER_BOOTSTRAP_PQC. Nothing set the name the code read, so the value silently came from the
// compiled default — which happened to equal the intended value, so behaviour was correct and the
// defect was invisible. A line saying "source=DEFAULT" while run.env plainly sets that key IS the
// bug, stated out loud.
//
// The key NAME and the TIER are logged, never the VALUE. The tier is what diagnoses the fault; the
// value would add credential-leak risk and no diagnostic power. This is deliberately stricter than
// the Get*OrDefault family, which prints a masked default.
const (
	cfgSrcVault           = "VAULT"
	cfgSrcEnv             = "ENV"
	cfgSrcDefault         = "DEFAULT"
	cfgSrcDefaultUnparsed = "DEFAULT (env var set but unparseable)"
)

func envOrDefault(key, d string) (string, string) {
	if e := os.Getenv(key); e != "" {
		return e, cfgSrcEnv
	}
	return d, cfgSrcDefault
}

func envIntOrDefault(key string, d int) (int, string) {
	if e := os.Getenv(key); e != "" {
		if n, err := strconv.Atoi(e); err == nil {
			return n, cfgSrcEnv
		}
		return d, cfgSrcDefaultUnparsed
	}
	return d, cfgSrcDefault
}

func envInt64OrDefault(key string, d int64) (int64, string) {
	if e := os.Getenv(key); e != "" {
		if n, err := strconv.ParseInt(e, 10, 64); err == nil {
			return n, cfgSrcEnv
		}
		return d, cfgSrcDefaultUnparsed
	}
	return d, cfgSrcDefault
}

func envBoolOrDefault(key string, d bool) (bool, string) {
	if e := os.Getenv(key); e != "" {
		if b, err := strconv.ParseBool(e); err == nil {
			return b, cfgSrcEnv
		}
		return d, cfgSrcDefaultUnparsed
	}
	return d, cfgSrcDefault
}

// ── Get*OrDefault: PURE Vault → literal default (no env). Unchanged semantics. ──

func (hv *DXHashicorpVault) GetStringOrDefault(ctx context.Context, v string, d string) string {
	data, err := hv.VaultGetData(ctx, &log.Log)
	if err == nil {
		if dvv, err2 := utils.GetStringFromKV(data, v); err2 == nil {
			return dvv
		}
	}
	maskedDefault := d
	if utils.IsSensitiveField(v) && d != "" {
		maskedDefault = utils.MaskRedactedMarker
	} else if d == "" {
		maskedDefault = "(empty)"
	}
	log.Log.Infof("Vault key not found: %s, using default: %s", v, maskedDefault)
	return d
}

func (hv *DXHashicorpVault) GetIntOrDefault(ctx context.Context, v string, d int) int {
	data, err := hv.VaultGetData(ctx, &log.Log)
	if err == nil {
		if dvv, err2 := utils.ConvertIntFromKV(data, v); err2 == nil {
			return dvv
		}
	}
	log.Log.Infof("Vault key not found: %s, using default: %d", v, d)
	return d
}

func (hv *DXHashicorpVault) GetInt64OrDefault(ctx context.Context, v string, d int64) int64 {
	data, err := hv.VaultGetData(ctx, &log.Log)
	if err == nil {
		if dvv, err2 := utils.ConvertInt64FromKV(data, v); err2 == nil {
			return dvv
		}
	}
	log.Log.Infof("Vault key not found: %s, using default: %d", v, d)
	return d
}

func (hv *DXHashicorpVault) GetBoolOrDefault(ctx context.Context, v string, d bool) bool {
	data, err := hv.VaultGetData(ctx, &log.Log)
	if err == nil {
		if dvv, err2 := utils.ConvertToBoolFromKV(data, v); err2 == nil {
			return dvv
		}
	}
	log.Log.Infof("Vault key not found: %s, using default: %t", v, d)
	return d
}

// ── Get*OrEnvOrDefault: Vault → env (os.Getenv, key name == env var) → literal default. ──
// Use these for INFRA connection config (DB/Redis addresses) that may be sourced from the
// deploy env (run.env/key.env) instead of Vault. A key present in Vault still wins; env only
// fills what Vault lacks. Do NOT use for secrets — keep those on the pure Get*OrDefault path.

func (hv *DXHashicorpVault) GetStringOrEnvOrDefault(ctx context.Context, v string, d string) string {
	data, err := hv.VaultGetData(ctx, &log.Log)
	if err == nil {
		if dvv, err2 := utils.GetStringFromKV(data, v); err2 == nil {
			log.Log.Infof("Config %s resolved from %s", v, cfgSrcVault)
			return dvv // Vault wins
		}
	}
	r, src := envOrDefault(v, d) // else env, else default
	log.Log.Infof("Config %s resolved from %s", v, src)
	return r
}

func (hv *DXHashicorpVault) GetIntOrEnvOrDefault(ctx context.Context, v string, d int) int {
	data, err := hv.VaultGetData(ctx, &log.Log)
	if err == nil {
		if dvv, err2 := utils.ConvertIntFromKV(data, v); err2 == nil {
			log.Log.Infof("Config %s resolved from %s", v, cfgSrcVault)
			return dvv
		}
	}
	r, src := envIntOrDefault(v, d)
	log.Log.Infof("Config %s resolved from %s", v, src)
	return r
}

func (hv *DXHashicorpVault) GetInt64OrEnvOrDefault(ctx context.Context, v string, d int64) int64 {
	data, err := hv.VaultGetData(ctx, &log.Log)
	if err == nil {
		if dvv, err2 := utils.ConvertInt64FromKV(data, v); err2 == nil {
			log.Log.Infof("Config %s resolved from %s", v, cfgSrcVault)
			return dvv
		}
	}
	r, src := envInt64OrDefault(v, d)
	log.Log.Infof("Config %s resolved from %s", v, src)
	return r
}

func (hv *DXHashicorpVault) GetBoolOrEnvOrDefault(ctx context.Context, v string, d bool) bool {
	data, err := hv.VaultGetData(ctx, &log.Log)
	if err == nil {
		if dvv, err2 := utils.ConvertToBoolFromKV(data, v); err2 == nil {
			log.Log.Infof("Config %s resolved from %s", v, cfgSrcVault)
			return dvv
		}
	}
	r, src := envBoolOrDefault(v, d)
	log.Log.Infof("Config %s resolved from %s", v, src)
	return r
}

func (hv *DXHashicorpVault) VaultMapping(ctx context.Context, log *log.DXLog, texts ...string) (r []string, err error) {
	check := false
	for _, text := range texts {
		if strings.Contains(text, hv.Prefix) {
			check = true
			break
		}
	}
	if check {
		data, err := hv.readData(ctx)
		if err != nil {
			log.Errorf(err, "Unable to read credentials from Vault path %s", hv.SafePath())
			return nil, err
		}
		var results []string
		for _, text := range texts {
			if strings.Contains(text, hv.Prefix) {
				key := strings.TrimPrefix(text, hv.Prefix)
				// Use utils.GetStringFromKV for safe type conversion
				value, err := utils.GetStringFromKV(data, key)
				if err != nil {
					return nil, errors.Wrapf(err, "vault key %s not found or not a string", key)
				}
				results = append(results, value)
			} else {
				results = append(results, text)
			}
		}
		return results, nil
	}
	return texts, nil
}

// VaultMapString replaces every Prefix+key in text with that key's value.
// Where one placeholder starts another (VAULT:DB and VAULT:DB_PASS), the
// longest one is replaced, and a replaced value is never scanned again, so a
// secret holding a placeholder stays as it is (BUG-102).
//
// A name after Prefix that is no key gives an error, also when a key only
// starts it: with DB and no DB_PASS, VAULT:DB_PASS is refused (BUG-187). A name
// is letters, digits and underscores; Prefix with no name after it stays.
//
// A missing key with another character in its name, such as '-' or '.', is not
// always found: with DB and no DB-MAIN, VAULT:DB-MAIN gives the value of DB with
// "-MAIN" behind it and no error, since the text can also mean VAULT:DB with
// "-MAIN" after it. Check such names by hand.
func (hv *DXHashicorpVault) VaultMapString(ctx context.Context, log *log.DXLog, text string) (string, error) {
	if strings.Contains(text, hv.Prefix) {
		data, err := hv.readData(ctx)
		if err != nil {
			return "", errors.Wrapf(err, "unable to read credentials from Vault")
		}
		keys := make([]string, 0, len(data))
		for key, value := range data {
			// Safe type assertion
			if _, ok := value.(string); !ok {
				return "", errors.Errorf("vault value for key %s at path %s is not a string (%T)", key, hv.SafePath(), value)
			}
			keys = append(keys, key)
		}
		sort.Slice(keys, func(a, b int) bool {
			if len(keys[a]) != len(keys[b]) {
				return len(keys[a]) > len(keys[b])
			}
			return keys[a] < keys[b]
		})
		if hv.Prefix == "" {
			// Nothing marks a placeholder: each key is replaced where it stands.
			pairs := make([]string, 0, 2*len(keys))
			for _, key := range keys {
				pairs = append(pairs, key, data[key].(string))
			}
			return strings.NewReplacer(pairs...).Replace(text), nil
		}
		var out strings.Builder
		for {
			before, rest, found := strings.Cut(text, hv.Prefix)
			out.WriteString(before)
			if !found {
				return out.String(), nil
			}
			text = rest
			key := ""
			for _, k := range keys { // the longest first
				if strings.HasPrefix(rest, k) {
					key = k
					break
				}
			}
			after := rest[len(key):]
			// Another placeholder can stand directly behind a key.
			another := key != "" && strings.HasPrefix(after, hv.Prefix)
			switch more := leadingKeyName(after); {
			case more != "" && !another:
				return "", errors.Errorf("vault key %s not found at path %s", key+more, hv.SafePath())
			case key != "":
				out.WriteString(data[key].(string))
				text = after
			default:
				out.WriteString(hv.Prefix)
			}
		}
	}
	return text, nil
}

// leadingKeyName is the letters, digits and underscores that s starts with.
func leadingKeyName(s string) string {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c != '_' && (c < '0' || c > '9') && (c < 'A' || c > 'Z') && (c < 'a' || c > 'z') {
			return s[:i]
		}
	}
	return s
}

// readData reads the configured path with ctx and returns its `data` map. It
// fails, never panics: on a client that was not started, on a path that does
// not exist (the Vault API returns no secret and no error for it) and on a
// secret without a `data` map. Its errors name the path, never a value.
func (hv *DXHashicorpVault) readData(ctx context.Context) (map[string]any, error) {
	if hv == nil || hv.Client == nil {
		return nil, errors.Errorf("vault client not initialized (Start not called or failed) for path:%s", hv.SafePath())
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, endOtel := hv.vaultOtelStart(ctx, "READ")
	secret, err := hv.Client.Logical().ReadWithContext(ctx, hv.Path)
	endOtel(err)
	if err != nil {
		return nil, errors.Wrapf(err, "unable to read from Vault path %s", hv.SafePath())
	}
	if secret == nil {
		return nil, errors.Errorf("vault path not found or empty:%s", hv.SafePath())
	}
	data, ok := secret.Data["data"].(map[string]any)
	if !ok {
		return nil, errors.Errorf("unable to read path from Vault:%s", hv.SafePath())
	}
	return data, nil
}

// VaultGetData reads the configured path and returns its `data` map.
//
// It must FAIL, never ABORT. Every caller reaches this through the
// Get*OrEnvOrDefault helpers, whose whole contract is "Vault -> env -> default":
// a returned error simply moves on to the env/default branch, while a panic here
// takes the entire service down at startup and makes that fallback unreachable.
// Two nil dereferences used to do exactly that (fixed 2026-08-03):
//
//   - hv.Client is nil until Start() has been called and succeeded, so
//     hv.Client.Logical() panicked when a service reached config resolution
//     without a working Vault client.
//   - the Vault API returns (nil, nil) for a path that DOES NOT EXIST - a
//     missing secret is not an error there - so `secret.Data` dereferenced nil.
//     This is what crashed a service on a Kubernetes development
//     cluster: SIGSEGV at this line, with the whole process gone, because one
//     Vault path had not been populated yet.
func (hv *DXHashicorpVault) VaultGetData(ctx context.Context, log *log.DXLog) (r utils.JSON, err error) {
	// NOT Fatalf on a failure: this returns, so the caller falls back to
	// env/default.
	data, err := hv.readData(ctx)
	if err != nil {
		log.Errorf(err, "unable to read from Vault path %s", hv.SafePath())
		return nil, err
	}
	return data, nil
}

// SafePath is the configured path, for use in error and log messages.
//
// A Vault path is not a credential, but it is the one identifier worth printing
// when a lookup fails - the crash this replaced gave operators a stack trace and
// no path at all, so "which path is missing" took a code read to answer.
func (hv *DXHashicorpVault) SafePath() string {
	if hv == nil {
		return "<nil vault>"
	}
	if hv.Path == "" {
		return "<empty path>"
	}
	return hv.Path
}
