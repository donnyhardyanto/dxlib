package oidc

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"runtime"
	"time"
)

// NativeOptions shape SignInNative.
type NativeOptions struct {
	// OpenBrowser opens the authorization URL in the system browser.
	// DefaultBrowserOpener when nil. A test, or an app with its own way to
	// open a URL, passes its own.
	OpenBrowser func(ctx context.Context, authURL string) error
	// Timeout for the whole sign-in, from opening the browser to the
	// callback. Default five minutes.
	Timeout time.Duration
	// CallbackPath on the loopback listener. Default "/callback".
	CallbackPath string
	// SuccessPage and FailurePage are the HTML the browser is shown after
	// the callback. Defaults are a short plain page each.
	SuccessPage, FailurePage string
	// AuthOptions are added to the authorization request.
	AuthOptions []AuthOption
}

// SignInNative signs a user in from a native app through the system
// browser (RFC 8252): it listens on 127.0.0.1 at a port the system picks,
// sends the browser to the issuer with that loopback address as the
// redirect URI, and waits for the callback. A request to the listener whose
// state does not match is answered 400, reported through OnFailure and
// ignored, so a stray local request cannot end the sign-in; only the
// timeout or ctx does. The issuer must accept a loopback redirect URI with
// any port for this client (RFC 8252, section 7.3).
func (c *Client) SignInNative(ctx context.Context, opts NativeOptions) (*Tokens, error) {
	if opts.Timeout <= 0 {
		opts.Timeout = 5 * time.Minute
	}
	if opts.CallbackPath == "" {
		opts.CallbackPath = "/callback"
	}
	if opts.OpenBrowser == nil {
		opts.OpenBrowser = DefaultBrowserOpener
	}
	if opts.SuccessPage == "" {
		opts.SuccessPage = "<!doctype html><title>Signed in</title><p>Signed in. You can close this window.</p>"
	}
	if opts.FailurePage == "" {
		opts.FailurePage = "<!doctype html><title>Sign-in failed</title><p>Sign-in failed. Go back to the app for the reason.</p>"
	}
	ctx, cancel := context.WithTimeout(ctx, opts.Timeout)
	defer cancel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, c.fail(ctx, StageNative, ReasonListenFailed, fmt.Errorf("listening on 127.0.0.1: %v", err))
	}
	redirectURL := fmt.Sprintf("http://%s%s", ln.Addr().String(), opts.CallbackPath)
	ar, err := c.newAuthRequest(ctx, redirectURL, opts.AuthOptions...)
	if err != nil {
		_ = ln.Close()
		return nil, err
	}

	type result struct {
		tokens *Tokens
		err    error
	}
	done := make(chan result, 1)
	mux := http.NewServeMux()
	mux.HandleFunc(opts.CallbackPath, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		q := r.URL.Query()
		if q.Get("state") == "" || !stateMatches(q.Get("state"), ar.State) {
			// handleCallback reports it; this request does not end the wait.
			_, _ = c.handleCallback(ctx, StageNative, q, ar)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(opts.FailurePage))
			return
		}
		t, err := c.handleCallback(ctx, StageNative, q, ar)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(opts.FailurePage))
		} else {
			_, _ = w.Write([]byte(opts.SuccessPage))
		}
		select {
		case done <- result{t, err}:
		default:
		}
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	defer func() {
		shutdownCtx, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		_ = srv.Shutdown(shutdownCtx)
	}()

	if err := opts.OpenBrowser(ctx, ar.URL); err != nil {
		return nil, c.fail(ctx, StageNative, ReasonBrowserFailed, fmt.Errorf("opening the system browser: %v", err))
	}
	select {
	case r := <-done:
		return r.tokens, r.err
	case <-ctx.Done():
		return nil, c.fail(context.WithoutCancel(ctx), StageNative, ReasonTimeout,
			fmt.Errorf("no callback within %s on %s: %v", opts.Timeout, withoutQuery(redirectURL), ctx.Err()))
	}
}

func stateMatches(got, want string) bool {
	return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

// DefaultBrowserOpener opens an https URL in the system browser: open on
// macOS, xdg-open on Linux and the BSDs, rundll32 on Windows. The URL is
// passed as one argument, never through a shell; any other scheme is
// refused.
func DefaultBrowserOpener(ctx context.Context, authURL string) error {
	u, err := url.Parse(authURL)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return errors.New("refusing to open a URL that is not absolute https")
	}
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		cmd = exec.CommandContext(ctx, "open", u.String())
	case "windows":
		cmd = exec.CommandContext(ctx, "rundll32", "url.dll,FileProtocolHandler", u.String())
	default:
		cmd = exec.CommandContext(ctx, "xdg-open", u.String())
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("starting %s: %v", cmd.Path, err)
	}
	go func() { _ = cmd.Wait() }()
	return nil
}
