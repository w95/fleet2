package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var (
	proxyDomain   string
	browserApp    string
	flycastAddr   string
	backendURL    string
	internalToken string
)

// internalTokenHeader carries the shared secret that unlocks the direct
// machine-ID route. Must match INTERNAL_TOKEN_HEADER in the control plane's
// session_service.py.
const internalTokenHeader = "X-Fleet-Internal-Token"

// idPattern is the shape of a routable subdomain: a session ID or, on the
// internal route, a machine ID. Anything else is rejected before it can be
// interpolated into a backend URL.
var idPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

// --- Negative session cache ---
//
// Only final "session ended" answers are cached. A session -> machine mapping
// is never cached: machines go back to the pool on release and are handed to
// the next session, so a cached mapping would let the previous session's URL
// reach the next customer's browser. Every routed request is therefore
// validated against the control plane.

type cacheEntry struct {
	errMsg     string
	errStatus  int
	resolvedAt time.Time
}

const negativeTTL = 30 * time.Second

// maxCacheEntries bounds memory: session IDs come from the Host header, so
// the key space is attacker-controlled.
var maxCacheEntries = 10000

var (
	cacheMu sync.RWMutex
	cache   = make(map[string]*cacheEntry)
)

func getCached(sessionID string) (*cacheEntry, bool) {
	cacheMu.RLock()
	defer cacheMu.RUnlock()
	entry, ok := cache[sessionID]
	if !ok || time.Since(entry.resolvedAt) > negativeTTL {
		return nil, false
	}
	return entry, true
}

func setCache(sessionID string, entry *cacheEntry) {
	cacheMu.Lock()
	defer cacheMu.Unlock()
	if _, exists := cache[sessionID]; !exists && len(cache) >= maxCacheEntries {
		sweepLocked()
		if len(cache) >= maxCacheEntries {
			return // full of fresh entries; skip caching rather than grow
		}
	}
	cache[sessionID] = entry
}

// sweepLocked drops expired entries. Caller must hold cacheMu.
func sweepLocked() {
	for id, entry := range cache {
		if time.Since(entry.resolvedAt) > negativeTTL {
			delete(cache, id)
		}
	}
}

func sweepCacheLoop() {
	for range time.Tick(negativeTTL) {
		cacheMu.Lock()
		sweepLocked()
		cacheMu.Unlock()
	}
}

// --- Backend resolve ---

type resolveResponse struct {
	MachineID string `json:"machine_id"`
	Status    string `json:"status"`
}

type resolveErrorDetail struct {
	Error  string `json:"error"`
	Status string `json:"status,omitempty"`
}

type resolveErrorResponse struct {
	Detail resolveErrorDetail `json:"detail"`
}

var resolveClient = &http.Client{Timeout: 5 * time.Second}

// Shared transport for proxied connections — reused across requests for
// connection pooling and to avoid per-request TCP/TLS handshake overhead.
// main replaces it with one built from the configured limits.
var proxyTransport = newProxyTransport(defaultUpstreamHeaderTimeout)

// newProxyTransport builds the upstream transport. responseHeaderTimeout
// bounds the wait for the browser machine's response headers, counted from
// the end of the request write, so a machine that accepts the connection
// and never answers no longer holds the client for ever. It covers only the
// headers: a response body is not limited by it, and neither is a WebSocket
// once its 101 has arrived (the 101 is the final response; from then on the
// connection belongs to the upgrade copy loop, which has no deadline).
func newProxyTransport(responseHeaderTimeout time.Duration) *http.Transport {
	return &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   20,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: responseHeaderTimeout,
	}
}

// --- Server limits ---
//
// Defaults for the listening server and the upstream transport. Each can be
// overridden by the environment variable named in loadLimits, within the
// bounds given there.
const (
	// A client gets this long, from the start of a request, to send its
	// request line and all of its headers. Stops slow-header (slowloris)
	// clients from holding a connection and a goroutine indefinitely.
	defaultReadHeaderTimeout = 10 * time.Second
	// An idle keep-alive connection is closed after this long. Meant to be
	// longer than the idle timeout of the proxy in front (Fly's), so that
	// side normally closes first.
	defaultIdleTimeout = 120 * time.Second
	// Request line plus headers. Far above any real request (CDP and the
	// viewer send a few hundred bytes; cookies stay within a few KiB).
	// Larger requests get 431.
	defaultMaxHeaderBytes = 64 << 10
	// Longest silence in a request body being proxied: each read that
	// brings data pushes the deadline forward, so a slow but steady upload
	// is never cut, while one that stops sending is.
	defaultBodyIdleTimeout = 30 * time.Second
	// Wait for a browser machine's response headers. Generous because
	// Steel's own endpoints can be slow on first use.
	defaultUpstreamHeaderTimeout = 60 * time.Second
	// Drain on SIGINT/SIGTERM. Must stay under the kill timeout.
	defaultShutdownTimeout = 4 * time.Second
	// Fly's kill_timeout: how long after the signal Fly sends SIGKILL.
	// proxy/fly.toml does not set it, so this is Fly's default.
	defaultKillTimeout = 5 * time.Second
)

// limits holds the server and transport limits in effect.
type limits struct {
	ReadHeaderTimeout     time.Duration
	IdleTimeout           time.Duration
	MaxHeaderBytes        int
	BodyIdleTimeout       time.Duration
	UpstreamHeaderTimeout time.Duration
	ShutdownTimeout       time.Duration
	KillTimeout           time.Duration
}

func defaultLimits() limits {
	return limits{
		ReadHeaderTimeout:     defaultReadHeaderTimeout,
		IdleTimeout:           defaultIdleTimeout,
		MaxHeaderBytes:        defaultMaxHeaderBytes,
		BodyIdleTimeout:       defaultBodyIdleTimeout,
		UpstreamHeaderTimeout: defaultUpstreamHeaderTimeout,
		ShutdownTimeout:       defaultShutdownTimeout,
		KillTimeout:           defaultKillTimeout,
	}
}

// loadLimits reads the overrides from the environment. An unset or empty
// variable keeps its default; a value that does not parse or is out of
// bounds is an error naming the variable, and the proxy refuses to start.
func loadLimits(getenv func(string) string) (limits, error) {
	l := defaultLimits()
	var errs []error
	// duration reports whether the variable is usable (unset counts).
	duration := func(name string, dst *time.Duration, min, max time.Duration) bool {
		raw := strings.TrimSpace(getenv(name))
		if raw == "" {
			return true
		}
		d, err := time.ParseDuration(raw)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s=%q is not a duration (give a unit, e.g. 30s or 2m)", name, raw))
			return false
		}
		if d < min || d > max {
			errs = append(errs, fmt.Errorf("%s=%s is out of range (must be between %s and %s)", name, raw, min, max))
			return false
		}
		*dst = d
		return true
	}
	byteCount := func(name string, dst *int, min, max int) {
		raw := strings.TrimSpace(getenv(name))
		if raw == "" {
			return
		}
		n, err := strconv.Atoi(raw)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s=%q is not a whole number of bytes", name, raw))
			return
		}
		if n < min || n > max {
			errs = append(errs, fmt.Errorf("%s=%d is out of range (must be between %d and %d bytes)", name, n, min, max))
			return
		}
		*dst = n
	}

	duration("PROXY_READ_HEADER_TIMEOUT", &l.ReadHeaderTimeout, time.Second, 2*time.Minute)
	duration("PROXY_IDLE_TIMEOUT", &l.IdleTimeout, time.Second, time.Hour)
	byteCount("PROXY_MAX_HEADER_BYTES", &l.MaxHeaderBytes, 4<<10, 1<<20)
	duration("PROXY_BODY_IDLE_TIMEOUT", &l.BodyIdleTimeout, time.Second, 10*time.Minute)
	duration("PROXY_UPSTREAM_HEADER_TIMEOUT", &l.UpstreamHeaderTimeout, time.Second, 10*time.Minute)
	drainOK := duration("PROXY_SHUTDOWN_TIMEOUT", &l.ShutdownTimeout, 0, 5*time.Minute)
	killOK := duration("PROXY_KILL_TIMEOUT", &l.KillTimeout, time.Second, 5*time.Minute)
	if drainOK && killOK && l.ShutdownTimeout >= l.KillTimeout {
		errs = append(errs, fmt.Errorf("PROXY_SHUTDOWN_TIMEOUT=%s must be shorter than PROXY_KILL_TIMEOUT=%s, "+
			"since Fly sends SIGKILL when kill_timeout runs out. To drain for longer, raise kill_timeout in "+
			"proxy/fly.toml and set PROXY_KILL_TIMEOUT to the same value", l.ShutdownTimeout, l.KillTimeout))
	}

	return l, errors.Join(errs...)
}

// newServer builds the listening server.
//
// There is deliberately no ReadTimeout and no WriteTimeout. They are
// deadlines on a whole request, not on inactivity: a ReadTimeout cuts any
// request body still arriving after that long, and a WriteTimeout any
// response still streaming after that long. Traffic here lasts as long as
// the session (up to an hour) and ends when the machine stops or the client
// leaves. WebSockets (CDP, the browser viewer) escape both today only
// because net/http clears a connection's deadlines when the reverse proxy
// hijacks it for the upgrade; nothing here should depend on that.
//
// Slow clients are bounded instead by ReadHeaderTimeout (request line and
// headers), by the body idle timeout the handler arms on a proxied request
// body (net/http clears the read deadline once the headers are read, so
// nothing else bounds a body), and by IdleTimeout between requests. Answers
// the proxy gives itself to a request with a body close the connection
// rather than wait for the body. A response being written has no deadline.
func newServer(addr string, h http.Handler, l limits) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: l.ReadHeaderTimeout,
		IdleTimeout:       l.IdleTimeout,
		MaxHeaderBytes:    l.MaxHeaderBytes,
	}
}

// shuttingDown is set when the drain has run out and the remaining
// connections are being closed, so that requests cut off that way are not
// logged as clients hanging up.
var shuttingDown atomic.Bool

// serve runs srv on ln until ctx is done, then drains: the listener closes,
// idle connections close, and requests in flight get up to drain to finish
// before every remaining connection is closed. Hijacked connections
// (WebSockets) are not drained; they end when the process exits.
func serve(ctx context.Context, srv *http.Server, ln net.Listener, drain time.Duration) error {
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}

	log.Printf("Shutting down: draining requests in flight for up to %s", drain)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), drain)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("Drain did not finish within %s (%v); closing the remaining connections", drain, err)
		shuttingDown.Store(true)
		srv.Close()
	}
	if err := <-errc; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// untilSignal returns a context canceled when the first signal arrives on
// sigs. onFirst runs once, before the cancel; main passes signal.Stop, which
// restores the default behaviour so that a second signal kills the process
// at once.
func untilSignal(sigs <-chan os.Signal, onFirst func()) context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		sig := <-sigs
		log.Printf("Received %s", sig)
		onFirst()
		cancel()
	}()
	return ctx
}

// --- Request body idle timeout ---

// bodyIdleTimeout bounds silence in a proxied request body. main sets it
// from the limits.
var bodyIdleTimeout = defaultBodyIdleTimeout

// idleBody wraps a request body being proxied. It arms a read deadline on
// the client connection and pushes it forward after every read that brings
// data, so the body may be slow but may not stop. At EOF the deadline is
// dropped: net/http then starts its own background read on the connection,
// and a deadline left on that read would cancel the request mid-response.
type idleBody struct {
	io.ReadCloser
	rc   *http.ResponseController
	idle time.Duration

	mu       sync.Mutex
	deadline time.Time // zero when no deadline is armed
	released bool      // the handler has returned; the connection is not ours
}

// newIdleBody arms the deadline and returns the wrapper, or nil when the
// connection does not support read deadlines.
func newIdleBody(w http.ResponseWriter, body io.ReadCloser, idle time.Duration) *idleBody {
	b := &idleBody{ReadCloser: body, rc: http.NewResponseController(w), idle: idle}
	if err := b.setDeadline(time.Now().Add(idle)); err != nil {
		return nil
	}
	return b
}

func (b *idleBody) setDeadline(d time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.released {
		return nil
	}
	if err := b.rc.SetReadDeadline(d); err != nil {
		return err
	}
	b.deadline = d
	return nil
}

func (b *idleBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	switch {
	case err == nil && n > 0:
		b.setDeadline(time.Now().Add(b.idle))
	case err == io.EOF:
		b.setDeadline(time.Time{})
	}
	return n, err
}

// timedOut reports whether the body stalled: its deadline has passed. A
// stalled read also cancels the request's context inside net/http, so
// this, not the error seen, tells a stalled body from a client that left.
func (b *idleBody) timedOut() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return !b.deadline.IsZero() && !time.Now().Before(b.deadline)
}

// release stops the wrapper from touching the connection. The transport
// may still read the body from its own goroutine after the handler has
// returned, when the connection may already serve the next request.
func (b *idleBody) release() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.released = true
}

// resolveResult is the outcome of one backend lookup.
type resolveResult struct {
	machineID string // set only when the session is live and bound to this machine
	errMsg    string
	errStatus int
	final     bool // the session can never become routable again; safe to cache
}

func backendError(msg string) resolveResult {
	return resolveResult{errMsg: msg, errStatus: http.StatusBadGateway}
}

// resolveSession asks the control plane whether a session is live and which
// machine currently serves it.
func resolveSession(sessionID string) resolveResult {
	reqURL := fmt.Sprintf("%s/internal/resolve/%s", backendURL, url.PathEscape(sessionID))

	req, err := http.NewRequest(http.MethodGet, reqURL, nil)
	if err != nil {
		log.Printf("Backend resolve request error for %s: %v", sessionID, err)
		return backendError("backend unreachable")
	}
	req.Header.Set("Authorization", "Bearer "+internalToken)

	resp, err := resolveClient.Do(req)
	if err != nil {
		log.Printf("Backend resolve error for %s: %v", sessionID, err)
		return backendError("backend unreachable")
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))

	switch resp.StatusCode {
	case http.StatusOK:
		var result resolveResponse
		if err := json.Unmarshal(body, &result); err != nil || !idPattern.MatchString(result.MachineID) {
			log.Printf("Invalid resolve response for %s: %v", sessionID, err)
			return backendError("invalid backend response")
		}
		return resolveResult{machineID: result.MachineID}

	case http.StatusNotFound:
		// FastAPI HTTPException format: {"detail": {"error": "...", "status": "..."}}
		var errResp resolveErrorResponse
		json.Unmarshal(body, &errResp)

		switch errResp.Detail.Error {
		case "session_not_found":
			// Not cached: an ID that is unknown now may be created later.
			return resolveResult{errMsg: "session not found", errStatus: http.StatusNotFound}
		case "session_not_active":
			return resolveResult{
				errMsg:    fmt.Sprintf("session ended (status: %s)", errResp.Detail.Status),
				errStatus: http.StatusGone,
				final:     true,
			}
		case "session_machine_unbound":
			return resolveResult{errMsg: "session is not attached to a machine", errStatus: http.StatusGone}
		}
		// A 404 that is not one of ours (wrong BACKEND_URL, route missing).
		log.Printf("Unexpected resolve 404 for %s: %.200s", sessionID, body)
		return backendError("invalid backend response")

	default:
		// Includes 401/403/503 from a missing or mismatched INTERNAL_API_TOKEN.
		// Never treat these as "session ended", and never cache them.
		log.Printf("Backend resolve for %s returned HTTP %d", sessionID, resp.StatusCode)
		return backendError("backend error")
	}
}

// --- Handler ---

func handler(w http.ResponseWriter, r *http.Request) {
	host := strings.ToLower(r.Host)
	if idx := strings.LastIndex(host, ":"); idx != -1 {
		host = host[:idx]
	}

	// The answers the proxy gives itself below are written while a request
	// body may still be arriving. Before answering, net/http would read and
	// discard up to 256 KiB of unread body, with no deadline, unless the
	// connection is to close; so close it. Removed again before proxying.
	hasBody := r.Body != nil && r.Body != http.NoBody
	if hasBody {
		w.Header().Set("Connection", "close")
	}

	// Health check: requests not matching *.{proxyDomain}
	if !strings.HasSuffix(host, "."+proxyDomain) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		w.Write([]byte(`{"status":"ok"}`))
		return
	}

	// Extract subdomain
	subdomain := strings.TrimSuffix(host, "."+proxyDomain)
	if !idPattern.MatchString(subdomain) {
		writeErrorJSON(w, "session not found", http.StatusNotFound)
		return
	}

	var machineID string
	var route string // who the request was for, for log lines only
	if token := r.Header.Get(internalTokenHeader); token != "" {
		// Direct machine-ID route, for control-plane-to-machine calls only.
		// A machine ID is not a secret (the API returns it), so this route
		// must never be reachable without the internal token.
		if subtle.ConstantTimeCompare([]byte(token), []byte(internalToken)) != 1 {
			writeErrorJSON(w, "invalid internal token", http.StatusForbidden)
			return
		}
		machineID = subdomain
		route = "internal route, machine " + machineID
	} else {
		// Public route: the subdomain must be a live session.
		if entry, ok := getCached(subdomain); ok {
			writeErrorJSON(w, entry.errMsg, entry.errStatus)
			return
		}
		result := resolveSession(subdomain)
		if result.machineID == "" {
			if result.final {
				setCache(subdomain, &cacheEntry{
					errMsg:     result.errMsg,
					errStatus:  result.errStatus,
					resolvedAt: time.Now(),
				})
			}
			writeErrorJSON(w, result.errMsg, result.errStatus)
			return
		}
		machineID = result.machineID
		route = "session " + subdomain + ", machine " + machineID
	}

	var body *idleBody
	if hasBody {
		w.Header().Del("Connection")
		if body = newIdleBody(w, r.Body, bodyIdleTimeout); body != nil {
			defer body.release()
			r.Body = body
		}
	}

	// Route via Flycast
	target, _ := url.Parse("http://" + flycastAddr)
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = proxyTransport
	proxy.FlushInterval = -1 // flush immediately — critical for WebSocket and streaming

	originalDirector := proxy.Director
	proxy.Director = func(req *http.Request) {
		originalDirector(req)
		req.Host = browserApp + ".fly.dev"
		req.Header.Set("fly-force-instance-id", machineID)
		// Never hand the control-plane secret to a browser machine.
		req.Header.Del(internalTokenHeader)
		// Tell Steel the session-based hostname so it generates correct URLs
		// instead of using FLY_MACHINE_ID + domain from X-Forwarded-Host
		// req.Header.Set("X-Forwarded-Host", subdomain+"."+proxyDomain)
	}

	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		// The client stopped sending its request body. Checked first: the
		// stalled read also cancels the request's context.
		if body != nil && body.timedOut() {
			log.Printf("Request body stalled for %s: nothing for %s (%v)", route, bodyIdleTimeout, err)
			w.Header().Set("Connection", "close")
			writeErrorCodeJSON(w, "request_timeout", "request body timed out", http.StatusRequestTimeout)
			return
		}
		if errors.Is(err, context.Canceled) || r.Context().Err() != nil {
			// The drain ran out and the server closed the connection.
			if shuttingDown.Load() {
				log.Printf("Request cut off by shutdown before the machine answered (%s)", route)
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			// The client went away before the machine answered. Not an
			// upstream failure: no 502, one short line. 499 (nginx's
			// "client closed request") is for anything that records the
			// status; the client never sees it.
			log.Printf("Client closed the request before the machine answered (%s)", route)
			w.WriteHeader(statusClientClosedRequest)
			return
		}
		// A timeout (no response headers within the upstream header
		// timeout, or no connection within the dial timeout) is 504;
		// anything else is 502. The client gets a fixed message only: the
		// error text names internal addresses (Flycast, the machine), so it
		// goes to the log alone.
		status, message := http.StatusBadGateway, "browser unreachable"
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			status, message = http.StatusGatewayTimeout, "browser timed out"
		}
		log.Printf("Proxy error for %s (%d): %v", route, status, err)
		writeErrorCodeJSON(w, "upstream_error", message, status)
	}

	// TODO: re-enable URL rewriting once verified
	// When routing via session ID, rewrite machine_id URLs in JSON responses
	// so Steel API pass-through shows session-based URLs.
	// if machineID != subdomain {
	// 	oldHost := machineID + "." + proxyDomain
	// 	newHost := subdomain + "." + proxyDomain
	// 	proxy.ModifyResponse = func(resp *http.Response) error {
	// 		ct := resp.Header.Get("Content-Type")
	// 		if !strings.Contains(ct, "json") {
	// 			return nil
	// 		}
	// 		body, err := io.ReadAll(resp.Body)
	// 		resp.Body.Close()
	// 		if err != nil {
	// 			return err
	// 		}
	// 		body = bytes.ReplaceAll(body, []byte(oldHost), []byte(newHost))
	// 		resp.Body = io.NopCloser(bytes.NewReader(body))
	// 		resp.ContentLength = int64(len(body))
	// 		resp.Header.Set("Content-Length", strconv.Itoa(len(body)))
	// 		return nil
	// 	}
	// }

	proxy.ServeHTTP(w, r)
}

// statusClientClosedRequest records a request whose client went away before
// it was answered. Not a standard status; the code nginx uses.
const statusClientClosedRequest = 499

func writeErrorJSON(w http.ResponseWriter, message string, status int) {
	writeErrorCodeJSON(w, "session_error", message, status)
}

// writeErrorCodeJSON writes the proxy's error shape. message must be a fixed
// text, never an error's text: errors carry internal addresses.
func writeErrorCodeJSON(w http.ResponseWriter, code, message string, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{
		"error":   code,
		"message": message,
	})
}

func main() {
	proxyDomain = os.Getenv("PROXY_DOMAIN")
	browserApp = os.Getenv("FLY_BROWSER_APP")
	flycastAddr = os.Getenv("FLYCAST_ADDR")
	backendURL = os.Getenv("BACKEND_URL")
	internalToken = os.Getenv("INTERNAL_API_TOKEN")
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	if proxyDomain == "" {
		log.Fatal("PROXY_DOMAIN is required")
	}
	if browserApp == "" {
		log.Fatal("FLY_BROWSER_APP is required")
	}
	if flycastAddr == "" {
		log.Fatal("FLYCAST_ADDR is required (e.g. [fdaa:49:9990:0:1::3]:80)")
	}
	if backendURL == "" {
		log.Fatal("BACKEND_URL is required (e.g. http://fleet-control.internal:8080)")
	}

	if internalToken == "" {
		log.Fatal("INTERNAL_API_TOKEN is required (must match the control plane's INTERNAL_API_TOKEN)")
	}

	lim, err := loadLimits(os.Getenv)
	if err != nil {
		log.Fatalf("Invalid proxy limits: %v", err)
	}
	proxyTransport = newProxyTransport(lim.UpstreamHeaderTimeout)
	bodyIdleTimeout = lim.BodyIdleTimeout

	go sweepCacheLoop()

	// Fly sends SIGINT (its default kill_signal) or SIGTERM on deploy and
	// stop. After the first one the default behaviour is restored, so a
	// second signal kills the process at once.
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	ctx := untilSignal(sigs, func() { signal.Stop(sigs) })

	srv := newServer(":"+port, http.HandlerFunc(handler), lim)
	ln, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("Fleet proxy starting on :%s — routing *.%s via Flycast (%s), backend=%s",
		port, proxyDomain, flycastAddr, backendURL)
	log.Printf("Limits: read header %s, idle %s, max header %d bytes, body idle %s, upstream response header %s, "+
		"shutdown drain %s (kill timeout %s)",
		lim.ReadHeaderTimeout, lim.IdleTimeout, lim.MaxHeaderBytes, lim.BodyIdleTimeout, lim.UpstreamHeaderTimeout,
		lim.ShutdownTimeout, lim.KillTimeout)
	if err := serve(ctx, srv, ln, lim.ShutdownTimeout); err != nil {
		log.Fatal(err)
	}
	log.Printf("Fleet proxy stopped")
}
