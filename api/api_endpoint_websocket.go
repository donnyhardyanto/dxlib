package api

import (
	"net/http"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/donnyhardyanto/dxlib/errors"
	utilsHttp "github.com/donnyhardyanto/dxlib/utils/http"
	websocket "github.com/donnyhardyanto/dxlib/websocket/gorillaws"
	"github.com/google/uuid"
)

// DXAPIEndPointWebSocketClient represents one connected WebSocket client.
type DXAPIEndPointWebSocketClient struct {
	Id   string
	Conn *websocket.Conn
	Send chan []byte
}

// wsUpgrader accepts every origin, because it does not know the API's list:
// handleWebSocket has checked the origin before it gets here.
var wsUpgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// webSocketOriginAllowed reports whether the caller may open a WebSocket. A
// browser names the website of the page in Origin, and a page cannot change it:
//
//   - without a list of allowed websites, every caller may;
//   - a caller without the header is a program, not a page, and may;
//   - a page of the host the call is for may;
//   - a page of a website in the list may;
//   - no other page may, nor a call with an empty Origin or with two.
//
// The comparison is exact: scheme, host and port. For a page of the same host
// the scheme is compared only when this listener has TLS of its own. Without
// it a proxy in front may have ended the TLS, so both schemes are accepted.
func (a *DXAPI) webSocketOriginAllowed(r *http.Request) bool {
	if a.allowedOrigins == nil {
		return true
	}
	origins := r.Header.Values("Origin")
	if len(origins) == 0 {
		return true
	}
	origin := origins[0]
	if len(origins) > 1 || origin == "" {
		return false
	}
	if a.allowedOrigins[origin] {
		return true
	}
	// A browser leaves the scheme's own port out of Origin; a proxy may write
	// it in Host.
	host := strings.ToLower(r.Host)
	if origin == "https://"+strings.TrimSuffix(host, ":443") {
		return true
	}
	return r.TLS == nil && origin == "http://"+strings.TrimSuffix(host, ":80")
}

// refuseWebSocketOrigin answers a plain 403 without the reason. The reason is
// a warning in the log. The caller writes Origin and Host, so they are quoted
// and cut short there.
func (a *DXAPI) refuseWebSocketOrigin(r *http.Request, aepr *DXAPIEndPointRequest) {
	const maxLogged = 200
	aepr.Log.Warnf("WEBSOCKET_ORIGIN_REFUSED:API=%s:ENDPOINT=%s %s:ORIGIN=%.*q:HOST=%.*q: a page of this website asked to open the WebSocket and got 403; if it is a website of this service, add it to cors-allowed-origins and start the service again",
		a.NameId, aepr.EndPoint.Method, aepr.EndPoint.Uri,
		maxLogged, strings.Join(r.Header.Values("Origin"), ", "), maxLogged, r.Host)
	aepr.WriteResponseAsString(http.StatusForbidden, nil, "Forbidden")
}

// warnWebSocketOriginNotChecked says once, at the start, that a page of any
// website can open the API's WebSocket endpoints, when it has any.
func (a *DXAPI) warnWebSocketOriginNotChecked() {
	if a.allowedOrigins != nil {
		return
	}
	for _, p := range a.EndPoints {
		if p.EndPointType == EndPointTypeWS {
			a.Log.Warnf("WEBSOCKET_ORIGIN_NOT_CHECKED:API=%s: cors-allowed-origins is empty or *, so a page of any website can open the WebSocket endpoints of this API; set it to the websites of this service", a.NameId)
			return
		}
	}
}

// handleWebSocket checks which website asks, upgrades the HTTP connection to
// WebSocket and delegates to the endpoint's OnWSLoop. Called from routeHandler
// when EndPointType == EndPointTypeWS. The error it returns is logged and
// answered already; it is for the trace of the route.
func (a *DXAPI) handleWebSocket(w http.ResponseWriter, r *http.Request, aepr *DXAPIEndPointRequest) error {
	p := aepr.EndPoint

	// First of all, so a strange page never reaches the sign-in.
	if !a.webSocketOriginAllowed(r) {
		a.refuseWebSocketOrigin(r, aepr)
		return nil
	}

	// A middleware reads the headers here, as it does for an HTTP endpoint.
	if aepr.EffectiveRequestHeader == nil {
		aepr.EffectiveRequestHeader = utilsHttp.HeaderToMapStringString(r.Header)
	}

	// Run middlewares (auth, rate limit, etc.) before upgrading
	for i, mw := range p.Middlewares {
		if err := mw(aepr); err != nil {
			aepr.answerMiddlewareError(i, len(p.Middlewares), err)
			return err
		}
		if aepr.ResponseHeaderSent {
			return nil
		}
	}

	// Optional pre-upgrade hook — useful for token validation before upgrading
	if p.OnExecute != nil {
		if err := p.OnExecute(aepr); err != nil {
			var domainErr DXAPIDomainError
			if errors.As(err, &domainErr) {
				aepr.WriteResponseAsDomainError(domainErr)
				return nil
			}
			aepr.WriteResponseAsInternalServerError("EXECUTE_ERROR", err)
			return err
		}
		if aepr.ResponseHeaderSent {
			return nil
		}
	}

	// Upgrade HTTP → WebSocket
	upgrader := wsUpgrader
	upgrader.Error = func(w http.ResponseWriter, _ *http.Request, status int, _ error) {
		// The answer of the upgrader itself, with its status recorded.
		aepr.ResponseHeaderSent = true
		aepr.ResponseStatusCode = status
		w.Header().Set("Sec-Websocket-Version", "13")
		http.Error(w, http.StatusText(status), status)
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		aepr.Log.Errorf(err, "WS_UPGRADE_FAILED")
		return err
	}
	aepr.ResponseHeaderSent = true // prevent further HTTP writes
	aepr.ResponseStatusCode = http.StatusSwitchingProtocols

	client := &DXAPIEndPointWebSocketClient{
		Id:   uuid.New().String(),
		Conn: conn,
		Send: make(chan []byte, 256),
	}
	aepr.WSClient = client

	p.wsRegister(client)
	defer p.wsUnregister(client)
	// Deferred, so a panic in a handler closes it too: the server gave the
	// connection away with the upgrade and does not close it.
	defer func() { _ = conn.Close() }()

	switch {
	case p.OnWSLoop != nil:
		// An endpoint that wants the whole lifecycle to itself still can.
		if err := p.OnWSLoop(aepr); err != nil {
			aepr.Log.Errorf(err, "WS_LOOP_ERROR")
		}
	case p.OnWSMessage != nil:
		p.runWSLoop(aepr)
	default:
		aepr.Log.Warn("WS_ENDPOINT_WITHOUT_HANDLER")
	}
	return nil
}

// runWSLoop is the lifecycle every WebSocket endpoint would otherwise write for
// itself: open, a write pump draining Send alongside a periodic tick, a read
// loop, and close on the way out however it ends.
func (p *DXAPIEndPoint) runWSLoop(aepr *DXAPIEndPointRequest) {
	client := aepr.WSClient

	if p.OnWSOpen != nil {
		if err := p.OnWSOpen(aepr); err != nil {
			aepr.Log.Errorf(err, "WS_OPEN_ERROR")
			return
		}
	}
	if p.OnWSClose != nil {
		defer p.OnWSClose(aepr)
	}

	writerDone := make(chan struct{})
	// writerExited is closed when the pump stops for any reason. When it stops
	// on its own (a failed write, OnWSPeriodic failing, a panic) it also closes
	// the connection, so ReadMessage below returns instead of reading from a
	// connection nobody answers any more, and a reply waiting on a full Send
	// is dropped instead of blocking the loop for ever.
	writerExited := make(chan struct{})
	go func() {
		stoppedByReader := false
		defer close(writerExited)
		defer func() {
			if !stoppedByReader {
				_ = client.Conn.Close()
			}
		}()
		defer func() {
			if r := recover(); r != nil {
				aepr.Log.Errorf(errors.Errorf("%v", r), "WS_WRITE_PUMP_PANIC: %s", string(debug.Stack()))
			}
		}()
		interval := p.WSPeriodicInterval
		if interval <= 0 {
			interval = 30 * time.Second
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case message, ok := <-client.Send:
				if !ok {
					return
				}
				if err := client.Conn.WriteMessage(websocket.TextMessage, message); err != nil {
					return
				}
			case <-ticker.C:
				// Runs on this goroutine, so a hook that writes the connection
				// itself is still serialised against the sends above.
				if p.OnWSPeriodic != nil {
					if err := p.OnWSPeriodic(aepr); err != nil {
						return
					}
				} else if err := client.Conn.WriteMessage(websocket.PingMessage, nil); err != nil {
					// With nothing of its own to send, a ping is what keeps an
					// idle connection from being reaped by whatever sits between.
					return
				}
			case <-writerDone:
				// The read loop ended and the deferred OnWSClose may still
				// write a closing frame: leave the connection to it.
				stoppedByReader = true
				return
			case <-aepr.Context.Done():
				return
			}
		}
	}()
	defer close(writerDone)

	for {
		_, message, err := client.Conn.ReadMessage()
		if err != nil {
			return
		}
		response, err := p.OnWSMessage(aepr, message)
		if err != nil {
			aepr.Log.Errorf(err, "WS_MESSAGE_ERROR")
			continue
		}
		if len(response) > 0 {
			// Through Send, never straight to the connection: gorilla allows one
			// writer and the pump is it. Writing here would be a second.
			select {
			case client.Send <- response:
			case <-writerExited:
				return
			case <-aepr.Context.Done():
				return
			}
		}
	}
}

// wsClientSet is the endpoint's connected clients. It is reached through a
// pointer so copies of an endpoint share one set and no lock is ever copied.
type wsClientSet struct {
	mu      sync.RWMutex
	clients map[*DXAPIEndPointWebSocketClient]bool
}

var wsClientSetMu sync.Mutex

func (p *DXAPIEndPoint) wsClientSetEnsure() *wsClientSet {
	wsClientSetMu.Lock()
	defer wsClientSetMu.Unlock()
	if p.wsClients == nil {
		p.wsClients = &wsClientSet{clients: map[*DXAPIEndPointWebSocketClient]bool{}}
	}
	return p.wsClients
}

func (p *DXAPIEndPoint) wsRegister(client *DXAPIEndPointWebSocketClient) {
	set := p.wsClientSetEnsure()
	set.mu.Lock()
	defer set.mu.Unlock()
	set.clients[client] = true
}

func (p *DXAPIEndPoint) wsUnregister(client *DXAPIEndPointWebSocketClient) {
	set := p.wsClientSetEnsure()
	set.mu.Lock()
	defer set.mu.Unlock()
	delete(set.clients, client)
	close(client.Send)
}

// WSClients returns the endpoint's currently connected clients.
func (p *DXAPIEndPoint) WSClients() []*DXAPIEndPointWebSocketClient {
	set := p.wsClientSetEnsure()
	set.mu.RLock()
	defer set.mu.RUnlock()
	clients := make([]*DXAPIEndPointWebSocketClient, 0, len(set.clients))
	for client := range set.clients {
		clients = append(clients, client)
	}
	return clients
}

// WSBroadcast queues a message for every connected client, skipping any whose
// buffer is already full rather than blocking the caller on a slow reader.
//
// The read lock is held across the sends. wsUnregister closes Send under the
// write lock, and a closed channel is ready rather than blocked, so a send
// racing an unregister would take the default arm on a live client and panic on
// a closed one. Holding the lock is what keeps the channel open for the send.
func (p *DXAPIEndPoint) WSBroadcast(message []byte) (delivered int) {
	set := p.wsClientSetEnsure()
	set.mu.RLock()
	defer set.mu.RUnlock()
	for client := range set.clients {
		select {
		case client.Send <- message:
			delivered++
		default:
		}
	}
	return delivered
}
