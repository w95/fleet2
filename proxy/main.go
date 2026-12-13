package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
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

// upstreamHost is the Host header sent to browser machines. Steel hands a
// WebSocket upgrade on to Chromium's DevTools endpoint with the request's
// Host unchanged, and Chromium refuses any Host that is not an IP address
// or localhost ("Host header is specified and is not an IP address or
// localhost", answered as a 500). Flycast routes by the app's private
// address and the fly-force-instance-id header, not by Host, so any value
// reaches the machine. Found on real Fly: with "<app>.fly.dev" here, plain
// HTTP worked and every CDP WebSocket failed its handshake.
const upstreamHost = "localhost"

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

// resolveClient asks the control plane. Its own transport keeps enough idle
// connections to the one backend host that the re-checks of many open
// connections reuse them instead of dialling (the default keeps 2).
var resolveClient = &http.Client{
	Timeout: 5 * time.Second,
	Transport: &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     90 * time.Second,
	},
}

// --- Rate-limited log lines ---

// logThrottlePeriod is the most often a throttled kind of line is written.
const logThrottlePeriod = 10 * time.Second

// throttledLog writes at most one line per period; the lines it drops
// meanwhile are counted and reported with the next one it writes. For lines
// that every open connection can produce at once during an outage of the
// control plane.
type throttledLog struct {
	mu      sync.Mutex
	period  time.Duration
	last    time.Time
	dropped int
}

func (l *throttledLog) Printf(format string, args ...any) {
	l.mu.Lock()
	now := time.Now()
	if !l.last.IsZero() && now.Sub(l.last) < l.period {
		l.dropped++
		l.mu.Unlock()
		return
	}
	dropped, prev := l.dropped, l.last
	l.last, l.dropped = now, 0
	l.mu.Unlock()
	msg := fmt.Sprintf(format, args...)
	if dropped > 0 {
		msg += fmt.Sprintf(" (and %d more like it in the last %s)", dropped, now.Sub(prev).Round(time.Second))
	}
	log.Print(msg)
}

// reset forgets the period and the count (tests).
func (l *throttledLog) reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.last, l.dropped = time.Time{}, 0
}

var (
	// A resolve that got no usable answer: unreachable, timed out, 5xx,
	// 401/403, not the control plane's answer.
	resolveFailureLog = &throttledLog{period: logThrottlePeriod}
	// A re-check that got no definite answer and kept its connection open.
	recheckNoAnswerLog = &throttledLog{period: logThrottlePeriod}
)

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
	// Longest a read of a request body being proxied may wait on the
	// client. Armed afresh for every read, so a slow but steady upload is
	// never cut, while one that stops sending is; time spent on the
	// machine's side does not count.
	defaultBodyIdleTimeout = 30 * time.Second
	// Wait for a browser machine's response headers. Generous because
	// Steel's own endpoints can be slow on first use.
	defaultUpstreamHeaderTimeout = 60 * time.Second
	// Drain on SIGINT/SIGTERM. Must stay under the kill timeout.
	defaultShutdownTimeout = 4 * time.Second
	// Fly's kill_timeout: how long after the signal Fly sends SIGKILL.
	// proxy/fly.toml does not set it, so this is Fly's default.
	defaultKillTimeout = 5 * time.Second
	// How often a request that stays open (a WebSocket, a streamed
	// response) has its session resolved again. See watchSession.
	defaultSessionRecheckInterval = 30 * time.Second
)

// limits holds the server and transport limits in effect.
type limits struct {
	ReadHeaderTimeout      time.Duration
	IdleTimeout            time.Duration
	MaxHeaderBytes         int
	BodyIdleTimeout        time.Duration
	UpstreamHeaderTimeout  time.Duration
	ShutdownTimeout        time.Duration
	KillTimeout            time.Duration
	SessionRecheckInterval time.Duration
}

func defaultLimits() limits {
	return limits{
		ReadHeaderTimeout:      defaultReadHeaderTimeout,
		IdleTimeout:            defaultIdleTimeout,
		MaxHeaderBytes:         defaultMaxHeaderBytes,
		BodyIdleTimeout:        defaultBodyIdleTimeout,
		UpstreamHeaderTimeout:  defaultUpstreamHeaderTimeout,
		ShutdownTimeout:        defaultShutdownTimeout,
		KillTimeout:            defaultKillTimeout,
		SessionRecheckInterval: defaultSessionRecheckInterval,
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
	duration("PROXY_SESSION_RECHECK_INTERVAL", &l.SessionRecheckInterval, time.Second, 10*time.Minute)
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

// idleBody wraps a request body being proxied. Just before each read of the
// body it arms a read deadline on the client connection, idle from now, so
// the client may send slowly but may not stop. The clock runs only while a
// read is waiting on the client: time spent dialling the machine, or
// writing to a machine that reads slowly, never counts against the client.
type idleBody struct {
	io.ReadCloser
	rc   *http.ResponseController
	idle time.Duration

	mu       sync.Mutex
	reading  bool      // a read of the body is waiting on the client
	deadline time.Time // the deadline armed for that read
	stalled  bool      // a read failed on its deadline: the client stopped sending
	eof      bool      // the body has been read to the end
	released bool      // the handler has returned; the connection is not ours
}

// newIdleBody returns the wrapper, or nil when the connection does not
// support read deadlines. No deadline is armed until the first read.
func newIdleBody(w http.ResponseWriter, body io.ReadCloser, idle time.Duration) *idleBody {
	rc := http.NewResponseController(w)
	if err := rc.SetReadDeadline(time.Time{}); err != nil {
		return nil
	}
	return &idleBody{ReadCloser: body, rc: rc, idle: idle}
}

func (b *idleBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	if b.eof {
		// Read to the end already: answer EOF without touching the body.
		// The transport reads once more after a Content-Length body to
		// check for extra data; by then net/http may have closed the body
		// (the machine answered first), and a read of the closed body
		// fails and aborts the response mid-stream.
		b.mu.Unlock()
		return 0, io.EOF
	}
	if !b.released {
		d := time.Now().Add(b.idle)
		if b.rc.SetReadDeadline(d) == nil {
			b.reading, b.deadline = true, d
		}
	}
	b.mu.Unlock()

	n, err := b.ReadCloser.Read(p)

	b.mu.Lock()
	defer b.mu.Unlock()
	b.reading = false
	var netErr net.Error
	switch {
	case err == io.EOF:
		b.eof = true
		// net/http has already cleared the deadline: when the body hits
		// EOF it starts its own background read on the connection and
		// clears the deadline first. Clearing it here too is only a safety
		// measure; a deadline left on that background read would cancel
		// the request mid-response.
		if !b.released {
			b.rc.SetReadDeadline(time.Time{})
		}
	case errors.As(err, &netErr) && netErr.Timeout():
		b.stalled = true
	}
	return n, err
}

// timedOut reports whether the client stopped sending its body: a read
// failed on its deadline, or a read is still waiting past it. The second
// case is needed because a read failing on its deadline cancels the
// request's context inside net/http before the read returns, so the error
// handler can run before the flag is set.
func (b *idleBody) timedOut() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stalled || (b.reading && !time.Now().Before(b.deadline))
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
	// The control plane gave one of its own answers: the session is live on
	// machineID, or it is not live (not found, ended, not attached). False
	// for a network error, a timeout, a 5xx (503 session_busy included), a
	// 401/403 or an answer that is not the control plane's: those say
	// nothing about the session.
	definite bool
}

func backendError(msg string) resolveResult {
	return resolveResult{errMsg: msg, errStatus: http.StatusBadGateway}
}

// resolveSession asks the control plane whether a session is live and which
// machine currently serves it.
func resolveSession(sessionID string) resolveResult {
	return resolveSessionCtx(context.Background(), sessionID)
}

// resolveSessionCtx is resolveSession, abandoned when ctx is done (then
// quietly: the request it was for has ended).
func resolveSessionCtx(ctx context.Context, sessionID string) resolveResult {
	reqURL := fmt.Sprintf("%s/internal/resolve/%s", backendURL, url.PathEscape(sessionID))

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		resolveFailureLog.Printf("Backend resolve request error for %s: %v", sessionID, err)
		return backendError("backend unreachable")
	}
	req.Header.Set("Authorization", "Bearer "+internalToken)

	resp, err := resolveClient.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			resolveFailureLog.Printf("Backend resolve error for %s: %v", sessionID, err)
		}
		return backendError("backend unreachable")
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))

	switch resp.StatusCode {
	case http.StatusOK:
		var result resolveResponse
		if err := json.Unmarshal(body, &result); err != nil || !idPattern.MatchString(result.MachineID) {
			resolveFailureLog.Printf("Invalid resolve response for %s: %v", sessionID, err)
			return backendError("invalid backend response")
		}
		return resolveResult{machineID: result.MachineID, definite: true}

	case http.StatusNotFound:
		// FastAPI HTTPException format: {"detail": {"error": "...", "status": "..."}}
		var errResp resolveErrorResponse
		json.Unmarshal(body, &errResp)

		switch errResp.Detail.Error {
		case "session_not_found":
			// Not cached: an ID that is unknown now may be created later.
			return resolveResult{errMsg: "session not found", errStatus: http.StatusNotFound, definite: true}
		case "session_not_active":
			return resolveResult{
				errMsg:    fmt.Sprintf("session ended (status: %s)", errResp.Detail.Status),
				errStatus: http.StatusGone,
				final:     true,
				definite:  true,
			}
		case "session_machine_unbound":
			return resolveResult{errMsg: "session is not attached to a machine", errStatus: http.StatusGone, definite: true}
		}
		// A 404 that is not one of ours (wrong BACKEND_URL, route missing).
		resolveFailureLog.Printf("Unexpected resolve 404 for %s: %.200s", sessionID, body)
		return backendError("invalid backend response")

	default:
		// Includes 401/403/503 from a missing or mismatched INTERNAL_API_TOKEN.
		// Never treat these as "session ended", and never cache them.
		resolveFailureLog.Printf("Backend resolve for %s returned HTTP %d", sessionID, resp.StatusCode)
		return backendError("backend error")
	}
}

// --- Session re-check ---
//
// A session is resolved when a request for it arrives, and a request that
// stays open (a WebSocket, a streamed response) would otherwise outlive the
// session: only the machine's stop closes it, and a stop that keeps failing
// is resent by the dead watcher about 90 seconds after the release. So
// while a public request is open, its session is resolved again every
// sessionRecheckInterval, and the request is cancelled when a definite
// answer says the session is no longer live, or no longer on the machine the
// request went to. Cancelling the request's context closes both sides:
// httputil.ReverseProxy closes the machine's connection when the context of
// an upgraded request is done and then the client's (Go 1.22,
// handleUpgradeResponse), and a streamed response's body read fails, which
// aborts the response.
//
// Only a definite answer closes a connection (resolveResult.definite): a
// control plane that cannot be reached, answers 5xx (503 session_busy
// included) or answers something that is not its own leaves it open, so an
// outage of the control plane never cuts live sessions.
//
// Each re-check asks the control plane: there is no positive cache to bypass,
// and the negative cache is not consulted. Load: one resolve per open public
// request per interval. The first comes after a random delay of half to one
// interval, so requests that began together do not re-check together; each
// later one an interval after the previous answer.

// sessionRecheckInterval is how often an open public request re-resolves its
// session. main sets it from the limits.
var sessionRecheckInterval = defaultSessionRecheckInterval

// rechecks counts the watchers running, so tests can wait for them to stop.
var rechecks sync.WaitGroup

// firstRecheckDelay is uniform in [interval/2, interval].
func firstRecheckDelay(interval time.Duration) time.Duration {
	half := interval / 2
	return half + time.Duration(rand.Int63n(int64(interval-half)+1))
}

// recheckVerdict says whether a re-check's answer closes a connection to
// machineID, and why.
func recheckVerdict(res resolveResult, machineID string) (closeIt bool, why string) {
	switch {
	case !res.definite:
		return false, ""
	case res.machineID == "":
		return true, res.errMsg
	case res.machineID != machineID:
		return true, "session is now on machine " + res.machineID
	}
	return false, ""
}

// watchSession re-resolves sessionID until ctx is done, and calls cut (once,
// then returns) when an answer closes the connection to machineID.
func watchSession(ctx context.Context, sessionID, machineID string, interval time.Duration, cut func(why string)) {
	timer := time.NewTimer(firstRecheckDelay(interval))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		res := resolveSessionCtx(ctx, sessionID)
		if ctx.Err() != nil {
			return
		}
		if closeIt, why := recheckVerdict(res, machineID); closeIt {
			cut(why)
			return
		}
		if !res.definite {
			recheckNoAnswerLog.Printf("Re-check of session %s, machine %s got no answer (%s); the connection stays open",
				sessionID, machineID, res.errMsg)
		}
		timer.Reset(interval)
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
	var sessionID string // set on the public route only
	var route string     // who the request was for, for log lines only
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
		sessionID = subdomain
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
		req.Host = upstreamHost
		req.Header.Set("fly-force-instance-id", machineID)
		// Never hand the control-plane secret to a browser machine.
		req.Header.Del(internalTokenHeader)
		// Tell Steel the session-based hostname so it generates correct URLs
		// instead of using FLY_MACHINE_ID + domain from X-Forwarded-Host
		// req.Header.Set("X-Forwarded-Host", subdomain+"."+proxyDomain)
	}

	// On the public route, re-check the session while the request is open
	// (see watchSession). The watcher has stopped by the time the handler
	// returns.
	var recheckCut atomic.Bool
	if sessionID != "" {
		ctx, cancel := context.WithCancel(r.Context())
		watched := make(chan struct{})
		rechecks.Add(1)
		go func() {
			defer rechecks.Done()
			defer close(watched)
			watchSession(ctx, sessionID, machineID, sessionRecheckInterval, func(why string) {
				recheckCut.Store(true)
				log.Printf("Closing the connection for session %s, machine %s: %s", sessionID, machineID, why)
				cancel()
			})
		}()
		defer func() {
			cancel()
			<-watched
		}()
		r = r.WithContext(ctx)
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
		// A re-check found the session over before the machine answered.
		if recheckCut.Load() {
			writeErrorJSON(w, "session ended", http.StatusGone)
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
	sessionRecheckInterval = lim.SessionRecheckInterval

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
		"shutdown drain %s (kill timeout %s), session re-check every %s",
		lim.ReadHeaderTimeout, lim.IdleTimeout, lim.MaxHeaderBytes, lim.BodyIdleTimeout, lim.UpstreamHeaderTimeout,
		lim.ShutdownTimeout, lim.KillTimeout, lim.SessionRecheckInterval)
	if err := serve(ctx, srv, ln, lim.ShutdownTimeout); err != nil {
		log.Fatal(err)
	}
	log.Printf("Fleet proxy stopped")
}
