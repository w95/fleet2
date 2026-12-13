package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const (
	testDomain = "proxy.test"
	testToken  = "internal-secret"
)

// fakeBackend stands in for the control plane's /internal/resolve endpoint.
type fakeBackend struct {
	mu       sync.Mutex
	sessions map[string]backendReply
	hits     int
	lastAuth string
}

type backendReply struct {
	status int
	body   string
}

func live(machineID string) backendReply {
	return backendReply{200, fmt.Sprintf(`{"machine_id":%q,"status":"live"}`, machineID)}
}

var (
	ended   = backendReply{404, `{"detail":{"error":"session_not_active","status":"released"}}`}
	unbound = backendReply{404, `{"detail":{"error":"session_machine_unbound"}}`}
	unknown = backendReply{404, `{"detail":{"error":"session_not_found"}}`}
)

func (b *fakeBackend) set(sessionID string, reply backendReply) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sessions[sessionID] = reply
}

func (b *fakeBackend) hitCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.hits
}

// dropConnection is a reply that closes the connection without answering:
// a network error for the proxy.
var dropConnection = backendReply{status: -1}

func (b *fakeBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.hits++
	b.lastAuth = r.Header.Get("Authorization")

	reply, ok := b.sessions[strings.TrimPrefix(r.URL.Path, "/internal/resolve/")]
	if !ok {
		reply = unknown
	}
	if reply.status < 0 {
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			conn.Close()
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(reply.status)
	w.Write([]byte(reply.body))
}

// fakeMachines stands in for Flycast + the browser machines.
type fakeMachines struct {
	mu       sync.Mutex
	requests []http.Header
	hosts    []string
}

func (m *fakeMachines) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests = append(m.requests, r.Header.Clone())
	m.hosts = append(m.hosts, r.Host)
	w.Write([]byte("browser:" + r.Header.Get("fly-force-instance-id")))
}

func (m *fakeMachines) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.requests)
}

func (m *fakeMachines) last() http.Header {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.requests[len(m.requests)-1]
}

func setup(t *testing.T) (*fakeBackend, *fakeMachines) {
	t.Helper()
	backend := &fakeBackend{sessions: map[string]backendReply{}}
	machines := &fakeMachines{}
	backendSrv := httptest.NewServer(backend)
	machinesSrv := httptest.NewServer(machines)
	t.Cleanup(backendSrv.Close)
	t.Cleanup(machinesSrv.Close)

	proxyDomain = testDomain
	browserApp = "fleet-browsers"
	flycastAddr = strings.TrimPrefix(machinesSrv.URL, "http://")
	backendURL = backendSrv.URL
	internalToken = testToken

	cacheMu.Lock()
	cache = make(map[string]*cacheEntry)
	cacheMu.Unlock()
	shuttingDown.Store(false)
	resolveFailureLog.reset()
	recheckNoAnswerLog.reset()

	return backend, machines
}

func get(subdomain string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/json/version", nil)
	req.Host = subdomain + "." + testDomain
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	handler(rec, req)
	return rec
}

func TestLiveSessionRoutesToItsMachine(t *testing.T) {
	backend, machines := setup(t)
	backend.set("s1", live("m1"))

	rec := get("s1", nil)

	if rec.Code != 200 || rec.Body.String() != "browser:m1" {
		t.Fatalf("got %d %q, want 200 browser:m1", rec.Code, rec.Body.String())
	}
	// Chromium's DevTools endpoint, behind Steel, refuses any Host that is
	// not an IP address or localhost.
	if got := machines.hosts[0]; got != "localhost" || !devtoolsAcceptsHost(got) {
		t.Errorf("upstream Host = %q, want localhost", got)
	}
	if backend.lastAuth != "Bearer "+testToken {
		t.Errorf("resolve Authorization = %q, want the internal token", backend.lastAuth)
	}
}

// A machine ID is public (the API returns it). It must not work as a hostname.
func TestUnknownSubdomainIsNotRoutedAsMachineID(t *testing.T) {
	_, machines := setup(t)

	rec := get("m1", nil)

	if rec.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404", rec.Code)
	}
	if machines.count() != 0 {
		t.Fatalf("request for a non-session subdomain reached a machine")
	}
}

// Machines are reused. Once a session is released its URL must stop routing
// on the very next request, even though the machine now serves someone else.
func TestReleasedSessionDoesNotReachMachinesNextSession(t *testing.T) {
	backend, machines := setup(t)
	backend.set("s1", live("m1"))

	if rec := get("s1", nil); rec.Code != 200 {
		t.Fatalf("live session: status = %d", rec.Code)
	}

	// s1 is released; m1 is handed to s2.
	backend.set("s1", ended)
	backend.set("s2", live("m1"))

	if rec := get("s1", nil); rec.Code != http.StatusGone {
		t.Errorf("released session: status = %d, want 410", rec.Code)
	}
	if machines.count() != 1 {
		t.Fatalf("released session still reached a machine (%d upstream requests)", machines.count())
	}
	if rec := get("s2", nil); rec.Code != 200 || rec.Body.String() != "browser:m1" {
		t.Errorf("new session: got %d %q", rec.Code, rec.Body.String())
	}
}

func TestEveryRoutedRequestIsRevalidated(t *testing.T) {
	backend, _ := setup(t)
	backend.set("s1", live("m1"))

	get("s1", nil)
	get("s1", nil)

	if backend.hitCount() != 2 {
		t.Errorf("backend lookups = %d, want 2 (live mappings must not be cached)", backend.hitCount())
	}
}

func TestEndedSessionIsNegativeCached(t *testing.T) {
	backend, machines := setup(t)
	backend.set("s1", ended)

	for i := 0; i < 3; i++ {
		if rec := get("s1", nil); rec.Code != http.StatusGone {
			t.Fatalf("status = %d, want 410", rec.Code)
		}
	}

	if backend.hitCount() != 1 {
		t.Errorf("backend lookups = %d, want 1", backend.hitCount())
	}
	if machines.count() != 0 {
		t.Errorf("ended session reached a machine")
	}
}

func TestNonFinalAnswersAreNotCached(t *testing.T) {
	cases := map[string]struct {
		reply backendReply
		want  int
	}{
		"backend 500":     {backendReply{500, "boom"}, http.StatusBadGateway},
		"backend 403":     {backendReply{403, `{"detail":"Invalid internal token"}`}, http.StatusBadGateway},
		"backend 503":     {backendReply{503, `{"detail":"Internal API token not configured"}`}, http.StatusBadGateway},
		"resolve busy":    {backendReply{503, `{"detail":{"error":"session_busy"}}`}, http.StatusBadGateway},
		"foreign 404":     {backendReply{404, `{"detail":"Not Found"}`}, http.StatusBadGateway},
		"machine unbound": {unbound, http.StatusGone},
		"unknown session": {unknown, http.StatusNotFound},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			backend, machines := setup(t)
			backend.set("s1", tc.reply)

			if rec := get("s1", nil); rec.Code != tc.want {
				t.Errorf("status = %d, want %d", rec.Code, tc.want)
			}
			if machines.count() != 0 {
				t.Fatalf("request reached a machine")
			}

			// The condition clears; the session must work immediately.
			backend.set("s1", live("m1"))
			if rec := get("s1", nil); rec.Code != 200 {
				t.Errorf("after recovery: status = %d, want 200", rec.Code)
			}
		})
	}
}

func TestBackendUnreachableIsBadGatewayAndNotCached(t *testing.T) {
	backend, machines := setup(t)
	backend.set("s1", live("m1"))
	goodURL := backendURL
	backendURL = "http://127.0.0.1:1" // nothing listens here

	if rec := get("s1", nil); rec.Code != http.StatusBadGateway {
		t.Errorf("status = %d, want 502", rec.Code)
	}
	if machines.count() != 0 {
		t.Fatalf("request reached a machine without validation")
	}

	backendURL = goodURL
	if rec := get("s1", nil); rec.Code != 200 {
		t.Errorf("after recovery: status = %d, want 200", rec.Code)
	}
}

func TestDirectMachineRouteRequiresInternalToken(t *testing.T) {
	backend, machines := setup(t)

	rec := get("m1", map[string]string{internalTokenHeader: "wrong"})
	if rec.Code != http.StatusForbidden {
		t.Errorf("wrong token: status = %d, want 403", rec.Code)
	}
	if machines.count() != 0 {
		t.Fatalf("wrong token reached a machine")
	}

	rec = get("m1", map[string]string{internalTokenHeader: testToken})
	if rec.Code != 200 || rec.Body.String() != "browser:m1" {
		t.Fatalf("valid token: got %d %q, want 200 browser:m1", rec.Code, rec.Body.String())
	}
	if backend.hitCount() != 0 {
		t.Errorf("direct route should not consult the backend")
	}
	if leaked := machines.last().Get(internalTokenHeader); leaked != "" {
		t.Errorf("internal token was forwarded to the machine")
	}
}

func TestClientCannotPickMachineWithHeader(t *testing.T) {
	backend, machines := setup(t)
	backend.set("s1", live("m1"))

	get("s1", map[string]string{"fly-force-instance-id": "m-victim"})

	if got := machines.last().Get("fly-force-instance-id"); got != "m1" {
		t.Errorf("fly-force-instance-id = %q, want m1", got)
	}
}

func TestMalformedSubdomainNeverReachesBackend(t *testing.T) {
	for _, sub := range []string{"a.b", "s1%2f..%2fadmin", "-s1", "s1?x=1", strings.Repeat("a", 64)} {
		backend, machines := setup(t)

		rec := get(sub, nil)

		if rec.Code != http.StatusNotFound {
			t.Errorf("%q: status = %d, want 404", sub, rec.Code)
		}
		if backend.hitCount() != 0 || machines.count() != 0 {
			t.Errorf("%q: malformed subdomain was looked up or routed", sub)
		}
	}
}

func TestHostnameIsCaseInsensitive(t *testing.T) {
	backend, _ := setup(t)
	backend.set("abc123", live("m1"))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Host = "ABC123.Proxy.Test:443"
	rec := httptest.NewRecorder()
	handler(rec, req)

	if rec.Code != 200 {
		t.Errorf("status = %d, want 200", rec.Code)
	}
}

func TestNegativeCacheIsBoundedAndExpires(t *testing.T) {
	setup(t)
	oldMax := maxCacheEntries
	maxCacheEntries = 3
	t.Cleanup(func() { maxCacheEntries = oldMax })

	fresh := func() *cacheEntry {
		return &cacheEntry{errMsg: "ended", errStatus: 410, resolvedAt: time.Now()}
	}
	for i := 0; i < 10; i++ {
		setCache(fmt.Sprintf("s%d", i), fresh())
	}
	if len(cache) != 3 {
		t.Fatalf("cache size = %d, want cap of 3", len(cache))
	}

	// Expired entries are not served and make room for new ones.
	for _, entry := range cache {
		entry.resolvedAt = time.Now().Add(-2 * negativeTTL)
	}
	if _, ok := getCached("s0"); ok {
		t.Errorf("expired entry was served")
	}
	setCache("new", fresh())
	if _, ok := getCached("new"); !ok || len(cache) != 1 {
		t.Errorf("expired entries were not evicted (size %d)", len(cache))
	}
}

func TestOtherHostsGetHealthResponse(t *testing.T) {
	_, machines := setup(t)

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	req.Host = "fleet-proxy.internal:8080"
	rec := httptest.NewRecorder()
	handler(rec, req)

	if rec.Code != 200 || machines.count() != 0 {
		t.Errorf("health: status = %d, upstream requests = %d", rec.Code, machines.count())
	}
}

// --- Server and upstream limits ---
//
// These tests run the real server (newServer) on a real listener and talk to
// it over TCP, with short limits so they finish quickly.

// shortLimits are the limits the end-to-end tests start from: every timeout
// is short, so a test that outlives them proves they did not fire.
func shortLimits() limits {
	return limits{
		ReadHeaderTimeout:     200 * time.Millisecond,
		IdleTimeout:           200 * time.Millisecond,
		MaxHeaderBytes:        8 << 10,
		BodyIdleTimeout:       200 * time.Millisecond,
		UpstreamHeaderTimeout: 200 * time.Millisecond,
		ShutdownTimeout:       time.Second,
		KillTimeout:           5 * time.Second,
	}
}

// useTransport swaps in the per-request limits from l for the test: the
// proxy transport and the body idle timeout.
func useTransport(t *testing.T, l limits) {
	t.Helper()
	prev, prevBodyIdle := proxyTransport, bodyIdleTimeout
	proxyTransport = newProxyTransport(l.UpstreamHeaderTimeout)
	bodyIdleTimeout = l.BodyIdleTimeout
	t.Cleanup(func() {
		proxyTransport.CloseIdleConnections()
		proxyTransport, bodyIdleTimeout = prev, prevBodyIdle
	})
}

// waitForLog waits up to 5s for want to appear in the captured log.
func waitForLog(logs *syncBuffer, want string) bool {
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if strings.Contains(logs.String(), want) {
			return true
		}
	}
	return false
}

// arrivals returns a channel that receives once per request reaching an
// upstream handler, and the function the handler calls.
func arrivals() (chan struct{}, func()) {
	ch := make(chan struct{}, 16)
	return ch, func() {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func awaitArrival(t *testing.T, ch chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("the request never reached the machine")
	}
}

// startProxy runs the proxy's server with limits l on a loopback listener
// and returns its address.
func startProxy(t *testing.T, l limits) string {
	t.Helper()
	useTransport(t, l)
	return serveProxy(t, l)
}

// serveProxy runs the proxy's server with limits l, using the transport
// already in place.
func serveProxy(t *testing.T, l limits) string {
	t.Helper()
	srv := newServer("127.0.0.1:0", http.HandlerFunc(handler), l)
	ln, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	return ln.Addr().String()
}

func dial(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	// A safety net so a broken test fails instead of hanging.
	conn.SetDeadline(time.Now().Add(10 * time.Second))
	return conn
}

// waitForClose reads until the server closes the connection and returns how
// long that took. Data before the close fails the test.
func waitForClose(t *testing.T, conn net.Conn) time.Duration {
	t.Helper()
	start := time.Now()
	buf := make([]byte, 512)
	n, err := conn.Read(buf)
	elapsed := time.Since(start)
	if n > 0 {
		t.Fatalf("expected the server to close the connection, got %q", buf[:n])
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("the server did not close the connection")
	}
	return elapsed
}

// syncBuffer is a log destination that tests can read while the proxy writes.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureLog(t *testing.T) *syncBuffer {
	t.Helper()
	buf := &syncBuffer{}
	prev := log.Writer()
	log.SetOutput(buf)
	t.Cleanup(func() { log.SetOutput(prev) })
	return buf
}

const healthRequest = "GET /health HTTP/1.1\r\nHost: fleet-proxy.internal\r\n\r\n"

func TestDefaultLimits(t *testing.T) {
	l, err := loadLimits(func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	if l != defaultLimits() {
		t.Errorf("limits with no overrides = %+v, want the defaults", l)
	}
	// The values the README documents and the reasons in main.go rely on.
	if l.ReadHeaderTimeout != 10*time.Second || l.IdleTimeout != 120*time.Second ||
		l.MaxHeaderBytes != 64<<10 || l.BodyIdleTimeout != 30*time.Second ||
		l.UpstreamHeaderTimeout != 60*time.Second || l.ShutdownTimeout != 4*time.Second ||
		l.KillTimeout != 5*time.Second || l.SessionRecheckInterval != 30*time.Second {
		t.Errorf("defaults changed: %+v", l)
	}
	if sessionRecheckInterval != defaultSessionRecheckInterval {
		t.Errorf("default session re-check interval = %s", sessionRecheckInterval)
	}
	// Fly's default kill_timeout is 5s; the drain must end before SIGKILL.
	if l.ShutdownTimeout >= l.KillTimeout {
		t.Errorf("default drain %s is not under the kill timeout %s", l.ShutdownTimeout, l.KillTimeout)
	}
	if bodyIdleTimeout != defaultBodyIdleTimeout {
		t.Errorf("default body idle timeout = %s", bodyIdleTimeout)
	}

	srv := newServer(":0", http.HandlerFunc(handler), l)
	if srv.ReadTimeout != 0 || srv.WriteTimeout != 0 {
		t.Errorf("ReadTimeout/WriteTimeout are set; they would cut WebSockets")
	}
	if proxyTransport.ResponseHeaderTimeout != defaultUpstreamHeaderTimeout {
		t.Errorf("default transport ResponseHeaderTimeout = %s", proxyTransport.ResponseHeaderTimeout)
	}
}

func TestLimitsFromEnvironment(t *testing.T) {
	env := map[string]string{
		"PROXY_READ_HEADER_TIMEOUT":      "5s",
		"PROXY_IDLE_TIMEOUT":             "2m30s",
		"PROXY_MAX_HEADER_BYTES":         "32768",
		"PROXY_BODY_IDLE_TIMEOUT":        "45s",
		"PROXY_UPSTREAM_HEADER_TIMEOUT":  " 90s ",
		"PROXY_SHUTDOWN_TIMEOUT":         "0", // the one bare number accepted: no drain
		"PROXY_KILL_TIMEOUT":             "30s",
		"PROXY_SESSION_RECHECK_INTERVAL": "1m",
	}
	l, err := loadLimits(func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	want := limits{
		ReadHeaderTimeout:      5 * time.Second,
		IdleTimeout:            150 * time.Second,
		MaxHeaderBytes:         32768,
		BodyIdleTimeout:        45 * time.Second,
		UpstreamHeaderTimeout:  90 * time.Second,
		ShutdownTimeout:        0,
		KillTimeout:            30 * time.Second,
		SessionRecheckInterval: time.Minute,
	}
	if l != want {
		t.Errorf("limits = %+v, want %+v", l, want)
	}

	// A longer drain is accepted once the kill timeout is raised with it.
	env = map[string]string{"PROXY_SHUTDOWN_TIMEOUT": "25s", "PROXY_KILL_TIMEOUT": "30s"}
	if l, err := loadLimits(func(k string) string { return env[k] }); err != nil || l.ShutdownTimeout != 25*time.Second {
		t.Errorf("drain 25s with kill timeout 30s: %+v, %v", l, err)
	}
}

// The drain must end before Fly's SIGKILL.
func TestDrainMustBeShorterThanKillTimeout(t *testing.T) {
	cases := []map[string]string{
		{"PROXY_SHUTDOWN_TIMEOUT": "5s"},  // equal to the default kill timeout
		{"PROXY_SHUTDOWN_TIMEOUT": "10s"}, // above it
		{"PROXY_SHUTDOWN_TIMEOUT": "20s", "PROXY_KILL_TIMEOUT": "20s"},
		{"PROXY_KILL_TIMEOUT": "3s"}, // below the default drain
	}
	for _, env := range cases {
		_, err := loadLimits(func(k string) string { return env[k] })
		if err == nil {
			t.Errorf("%v was accepted", env)
			continue
		}
		for _, want := range []string{"PROXY_SHUTDOWN_TIMEOUT", "PROXY_KILL_TIMEOUT", "kill_timeout in proxy/fly.toml"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%v: error %q does not mention %s", env, err, want)
			}
		}
	}
}

func TestInvalidLimitsAreRejected(t *testing.T) {
	cases := map[string]struct{ name, value, want string }{
		"no unit":          {"PROXY_READ_HEADER_TIMEOUT", "10", "is not a duration"},
		"garbage":          {"PROXY_IDLE_TIMEOUT", "soon", "is not a duration"},
		"negative":         {"PROXY_SHUTDOWN_TIMEOUT", "-1s", "out of range"},
		"too short":        {"PROXY_READ_HEADER_TIMEOUT", "500ms", "out of range"},
		"too long":         {"PROXY_UPSTREAM_HEADER_TIMEOUT", "1h", "out of range"},
		"idle too long":    {"PROXY_IDLE_TIMEOUT", "2h", "out of range"},
		"bytes not number": {"PROXY_MAX_HEADER_BYTES", "64KiB", "not a whole number"},
		"bytes too small":  {"PROXY_MAX_HEADER_BYTES", "100", "out of range"},
		"bytes too large":  {"PROXY_MAX_HEADER_BYTES", "10485760", "out of range"},
		"body idle zero":   {"PROXY_BODY_IDLE_TIMEOUT", "0", "out of range"},
		"body idle long":   {"PROXY_BODY_IDLE_TIMEOUT", "11m", "out of range"},
		"kill no unit":     {"PROXY_KILL_TIMEOUT", "5", "is not a duration"},
		"kill too long":    {"PROXY_KILL_TIMEOUT", "6m", "out of range"},
		"recheck no unit":  {"PROXY_SESSION_RECHECK_INTERVAL", "30", "is not a duration"},
		"recheck zero":     {"PROXY_SESSION_RECHECK_INTERVAL", "0", "out of range"},
		"recheck short":    {"PROXY_SESSION_RECHECK_INTERVAL", "500ms", "out of range"},
		"recheck long":     {"PROXY_SESSION_RECHECK_INTERVAL", "11m", "out of range"},
	}
	for label, tc := range cases {
		t.Run(label, func(t *testing.T) {
			_, err := loadLimits(func(k string) string {
				if k == tc.name {
					return tc.value
				}
				return ""
			})
			if err == nil {
				t.Fatalf("%s=%s was accepted", tc.name, tc.value)
			}
			if !strings.Contains(err.Error(), tc.name) || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q should name %s and say %q", err, tc.name, tc.want)
			}
		})
	}

	// Every bad variable is reported at once, not one per restart.
	_, err := loadLimits(func(k string) string { return "nope" })
	for _, name := range []string{"PROXY_READ_HEADER_TIMEOUT", "PROXY_IDLE_TIMEOUT", "PROXY_MAX_HEADER_BYTES",
		"PROXY_BODY_IDLE_TIMEOUT", "PROXY_UPSTREAM_HEADER_TIMEOUT", "PROXY_SHUTDOWN_TIMEOUT", "PROXY_KILL_TIMEOUT",
		"PROXY_SESSION_RECHECK_INTERVAL"} {
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("error %v does not report %s", err, name)
		}
	}
}

// A client that starts a request and never finishes its headers is
// disconnected after the header timeout, whether it stalls or trickles.
func TestSlowHeadersAreDisconnected(t *testing.T) {
	setup(t)
	l := shortLimits()
	l.IdleTimeout = 10 * time.Second // only the header timeout may fire
	addr := startProxy(t, l)

	t.Run("stalled", func(t *testing.T) {
		conn := dial(t, addr)
		io.WriteString(conn, "GET /health HTTP/1.1\r\nHost: fleet-proxy.internal\r\nX-Slow: ")

		elapsed := waitForClose(t, conn)
		if elapsed > l.ReadHeaderTimeout+2*time.Second {
			t.Errorf("closed after %s, want about %s", elapsed, l.ReadHeaderTimeout)
		}
	})

	t.Run("trickling", func(t *testing.T) {
		conn := dial(t, addr)
		io.WriteString(conn, "GET /health HTTP/1.1\r\nHost: fleet-proxy.internal\r\nX-Slow: ")
		stop := make(chan struct{})
		defer close(stop)
		go func() {
			// One byte of a header value every 20ms: each read succeeds,
			// but the deadline covers all the headers, so it still runs
			// out.
			for {
				select {
				case <-stop:
					return
				case <-time.After(20 * time.Millisecond):
				}
				if _, err := io.WriteString(conn, "a"); err != nil {
					return
				}
			}
		}()

		elapsed := waitForClose(t, conn)
		if elapsed > l.ReadHeaderTimeout+2*time.Second {
			t.Errorf("closed after %s, want about %s", elapsed, l.ReadHeaderTimeout)
		}
	})
}

func TestIdleKeepAliveConnectionIsClosed(t *testing.T) {
	setup(t)
	l := shortLimits()
	l.ReadHeaderTimeout = 10 * time.Second // only the idle timeout may fire
	addr := startProxy(t, l)

	conn := dial(t, addr)
	br := bufio.NewReader(conn)
	// Two requests on one connection: keep-alive works while it is in use.
	for i := 0; i < 2; i++ {
		io.WriteString(conn, healthRequest)
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 || resp.Close {
			t.Fatalf("request %d: status %d, close %v", i, resp.StatusCode, resp.Close)
		}
	}

	start := time.Now()
	_, err := br.ReadByte()
	elapsed := time.Since(start)
	if err != io.EOF {
		t.Fatalf("idle connection: read error %v, want EOF", err)
	}
	if elapsed > l.IdleTimeout+2*time.Second {
		t.Errorf("idle connection closed after %s, want about %s", elapsed, l.IdleTimeout)
	}
}

func TestOversizedHeaderGets431(t *testing.T) {
	_, machines := setup(t)
	l := shortLimits()
	l.ReadHeaderTimeout = 10 * time.Second
	l.MaxHeaderBytes = 8 << 10
	addr := startProxy(t, l)

	send := func(headerSize int) *http.Response {
		t.Helper()
		conn := dial(t, addr)
		req := "GET /health HTTP/1.1\r\nHost: fleet-proxy.internal\r\nCookie: " +
			strings.Repeat("a", headerSize) + "\r\n\r\n"
		// Write in the background: the server may answer and stop reading
		// before the whole request is sent.
		go io.WriteString(conn, req)
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp
	}

	if resp := send(4 << 10); resp.StatusCode != 200 {
		t.Errorf("4 KiB header: status %d, want 200", resp.StatusCode)
	}
	if resp := send(64 << 10); resp.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		t.Errorf("64 KiB header: status %d, want 431", resp.StatusCode)
	}
	if machines.count() != 0 {
		t.Errorf("a health request reached a machine")
	}
}

// A browser machine that accepts the request and never answers: the client
// gets 504 after the upstream header timeout, and the proxy logs it.
func TestSlowUpstreamTimesOut(t *testing.T) {
	backend, _ := setup(t)
	backend.set("s1", live("m1"))

	release := make(chan struct{})
	silent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select { // never send headers
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(silent.Close)
	t.Cleanup(func() { close(release) }) // runs first: unblocks the handler
	flycastAddr = strings.TrimPrefix(silent.URL, "http://")

	logs := captureLog(t)
	l := shortLimits()
	l.ReadHeaderTimeout = 10 * time.Second
	l.IdleTimeout = 10 * time.Second
	addr := startProxy(t, l)

	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{}}
	t.Cleanup(client.CloseIdleConnections)
	req, _ := http.NewRequest(http.MethodGet, "http://"+addr+"/json/version", nil)
	req.Host = "s1." + testDomain

	start := time.Now()
	resp, err := client.Do(req)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Errorf("status = %d, want 504", resp.StatusCode)
	}
	if want := `{"error":"upstream_error","message":"browser timed out"}`; strings.TrimSpace(string(body)) != want {
		t.Errorf("body = %q, want %s", body, want)
	}
	if elapsed > l.UpstreamHeaderTimeout+2*time.Second {
		t.Errorf("answered after %s, want about %s", elapsed, l.UpstreamHeaderTimeout)
	}
	if got := logs.String(); !strings.Contains(got, "session s1, machine m1 (504)") || !strings.Contains(got, "timeout awaiting response headers") {
		t.Errorf("log does not record the upstream timeout: %q", got)
	}
}

// Minimal WebSocket framing (RFC 6455), enough for short text messages.

const wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

func wsAccept(key string) string {
	sum := sha1.Sum([]byte(key + wsGUID))
	return base64.StdEncoding.EncodeToString(sum[:])
}

func wsWriteFrame(w io.Writer, opcode byte, payload []byte, mask bool) error {
	if len(payload) > 125 {
		return errors.New("payload too long for this test helper")
	}
	frame := []byte{0x80 | opcode, byte(len(payload))}
	if mask { // client-to-server frames must be masked
		key := [4]byte{0x12, 0x34, 0x56, 0x78}
		frame[1] |= 0x80
		frame = append(frame, key[:]...)
		for i, c := range payload {
			frame = append(frame, c^key[i%4])
		}
	} else {
		frame = append(frame, payload...)
	}
	_, err := w.Write(frame)
	return err
}

func wsReadFrame(r io.Reader) (byte, []byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := int(hdr[1] & 0x7f)
	if n > 125 {
		return 0, nil, errors.New("long frames not supported by this test helper")
	}
	var key [4]byte
	masked := hdr[1]&0x80 != 0
	if masked {
		if _, err := io.ReadFull(r, key[:]); err != nil {
			return 0, nil, err
		}
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= key[i%4]
		}
	}
	return hdr[0] & 0x0f, payload, nil
}

// wsEchoServer is a browser machine that accepts a WebSocket upgrade and
// echoes every message until the client closes.
// devtoolsAcceptsHost reports whether Chromium's DevTools endpoint would
// accept a request with this Host header: only an IP address or localhost,
// with or without a port.
func devtoolsAcceptsHost(hostport string) bool {
	host := hostport
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	return host == "localhost" || net.ParseIP(host) != nil
}

// wsEchoServer stands in for Steel in front of Chromium: it echoes WebSocket
// frames, and like Chromium it refuses an upgrade whose Host is not an IP
// address or localhost, with the 500 real Fly showed.
func wsEchoServer(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			http.Error(w, "websocket only", http.StatusBadRequest)
			return
		}
		if !devtoolsAcceptsHost(r.Host) {
			http.Error(w, "Host header is specified and is not an IP address or localhost.", http.StatusInternalServerError)
			return
		}
		conn, brw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		fmt.Fprintf(brw, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n",
			wsAccept(r.Header.Get("Sec-WebSocket-Key")))
		brw.Flush()
		for {
			op, payload, err := wsReadFrame(brw)
			if err != nil {
				return
			}
			wsWriteFrame(conn, op, payload, false)
			if op == 0x8 { // close
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// A WebSocket through the proxy outlives every timeout: it stays open and
// passes messages, with silences longer than each timeout between them.
func TestWebSocketOutlivesEveryTimeout(t *testing.T) {
	backend, _ := setup(t)
	backend.set("s1", live("m1"))
	flycastAddr = strings.TrimPrefix(wsEchoServer(t).URL, "http://")

	l := shortLimits() // every timeout is 200ms
	addr := startProxy(t, l)
	longest := l.ReadHeaderTimeout
	for _, d := range []time.Duration{l.IdleTimeout, l.BodyIdleTimeout, l.UpstreamHeaderTimeout} {
		if d > longest {
			longest = d
		}
	}
	gap := 2 * longest

	conn := dial(t, addr)
	conn.SetDeadline(time.Now().Add(30 * time.Second))
	key := "dGhlIHNhbXBsZSBub25jZQ=="
	fmt.Fprintf(conn, "GET /devtools/browser/abc HTTP/1.1\r\nHost: s1.%s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"+
		"Sec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n", testDomain, key)
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols || resp.Header.Get("Sec-WebSocket-Accept") != wsAccept(key) {
		t.Fatalf("upgrade: status %d, accept %q", resp.StatusCode, resp.Header.Get("Sec-WebSocket-Accept"))
	}

	start := time.Now()
	const messages = 5
	for i := 0; i < messages; i++ {
		time.Sleep(gap) // silence in both directions, longer than every timeout
		msg := fmt.Sprintf("Runtime.evaluate %d", i)
		if err := wsWriteFrame(conn, 0x1, []byte(msg), true); err != nil {
			t.Fatalf("message %d after %s: write: %v", i, time.Since(start), err)
		}
		op, got, err := wsReadFrame(br)
		if err != nil {
			t.Fatalf("message %d after %s: read: %v", i, time.Since(start), err)
		}
		if op != 0x1 || string(got) != msg {
			t.Fatalf("message %d: got opcode %d %q", i, op, got)
		}
	}
	if open := time.Since(start); open < 4*longest {
		t.Fatalf("connection was open for %s only, not well past every timeout (%s)", open, longest)
	}

	// The close handshake still goes through.
	wsWriteFrame(conn, 0x8, nil, true)
	if op, _, err := wsReadFrame(br); err != nil || op != 0x8 {
		t.Errorf("close: opcode %d, err %v", op, err)
	}
}

// On shutdown a request in flight finishes, and new connections are refused.
func TestShutdownDrainsRequestsInFlight(t *testing.T) {
	backend, _ := setup(t)
	backend.set("s1", live("m1"))
	arrived, arrive := arrivals()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrive()
		time.Sleep(300 * time.Millisecond)
		io.WriteString(w, "done")
	}))
	t.Cleanup(upstream.Close)
	flycastAddr = strings.TrimPrefix(upstream.URL, "http://")
	captureLog(t)

	l := shortLimits()
	l.UpstreamHeaderTimeout = 5 * time.Second
	useTransport(t, l)
	srv := newServer("127.0.0.1:0", http.HandlerFunc(handler), l)
	ln, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	served := make(chan error, 1)
	go func() { served <- serve(ctx, srv, ln, 2*time.Second) }()

	type result struct {
		status int
		body   string
		err    error
	}
	got := make(chan result, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodGet, "http://"+ln.Addr().String()+"/", nil)
		req.Host = "s1." + testDomain
		resp, err := (&http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{}}).Do(req)
		if err != nil {
			got <- result{err: err}
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		got <- result{status: resp.StatusCode, body: string(body)}
	}()

	awaitArrival(t, arrived) // the request is now waiting on the upstream
	cancel()

	r := <-got
	if r.err != nil || r.status != 200 || r.body != "done" {
		t.Errorf("request in flight during shutdown: %+v", r)
	}
	select {
	case err := <-served:
		if err != nil {
			t.Errorf("serve returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return after the drain")
	}
	if c, err := net.Dial("tcp", ln.Addr().String()); err == nil {
		c.Close()
		t.Errorf("the listener still accepts connections after shutdown")
	}
}

// A request that does not finish within the drain is cut off, and serve
// returns shortly after the drain.
func TestShutdownDrainIsBounded(t *testing.T) {
	backend, _ := setup(t)
	backend.set("s1", live("m1"))
	release := make(chan struct{})
	arrived, arrive := arrivals()
	stuck := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrive()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(stuck.Close)
	t.Cleanup(func() { close(release) })
	flycastAddr = strings.TrimPrefix(stuck.URL, "http://")
	logs := captureLog(t)

	l := shortLimits()
	l.UpstreamHeaderTimeout = 30 * time.Second
	useTransport(t, l)
	srv := newServer("127.0.0.1:0", http.HandlerFunc(handler), l)
	ln, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	served := make(chan error, 1)
	drain := 300 * time.Millisecond
	go func() { served <- serve(ctx, srv, ln, drain) }()

	conn := dial(t, ln.Addr().String())
	fmt.Fprintf(conn, "GET / HTTP/1.1\r\nHost: s1.%s\r\n\r\n", testDomain)
	awaitArrival(t, arrived)

	start := time.Now()
	cancel()
	select {
	case err := <-served:
		if err != nil {
			t.Errorf("serve returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return: the drain is not bounded")
	}
	if elapsed := time.Since(start); elapsed > drain+2*time.Second {
		t.Errorf("serve returned after %s, want about %s", elapsed, drain)
	}
	waitForClose(t, conn)

	// Cut off by the shutdown, not by the client: logged as such.
	if !waitForLog(logs, "Request cut off by shutdown before the machine answered (session s1, machine m1)") {
		t.Errorf("the cut-off request is not logged as cut off by shutdown: %q", logs.String())
	}
	if got := logs.String(); strings.Contains(got, "Client closed") || strings.Contains(got, "Proxy error") {
		t.Errorf("the cut-off request is logged as a client hang-up or proxy error: %q", got)
	}
}

// Long HTTP streams outlive every timeout too: a response that keeps
// streaming and an upload that keeps arriving, each with pauses longer than
// every timeout (except, for the upload, the body idle timeout, which exists
// to bound pauses in a body). A ReadTimeout or WriteTimeout on the server
// would cut them (unlike a WebSocket, whose deadlines net/http clears on
// hijack).
func TestLongStreamsOutliveEveryTimeout(t *testing.T) {
	const chunks = 5
	l := shortLimits() // every timeout is 200ms
	gap := 2 * l.ReadHeaderTimeout

	t.Run("response", func(t *testing.T) {
		backend, _ := setup(t)
		backend.set("s1", live("m1"))
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			for i := 0; i < chunks; i++ {
				fmt.Fprintf(w, "frame %d\n", i)
				w.(http.Flusher).Flush()
				time.Sleep(gap)
			}
		}))
		t.Cleanup(upstream.Close)
		flycastAddr = strings.TrimPrefix(upstream.URL, "http://")
		addr := startProxy(t, l)

		conn := dial(t, addr)
		conn.SetDeadline(time.Now().Add(30 * time.Second))
		fmt.Fprintf(conn, "GET /stream HTTP/1.1\r\nHost: s1.%s\r\n\r\n", testDomain)
		start := time.Now()
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("stream cut after %s: %v (got %q)", time.Since(start), err, body)
		}
		if n := strings.Count(string(body), "frame"); resp.StatusCode != 200 || n != chunks {
			t.Fatalf("status %d, %d of %d frames", resp.StatusCode, n, chunks)
		}
	})

	t.Run("upload", func(t *testing.T) {
		backend, _ := setup(t)
		backend.set("s1", live("m1"))
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			fmt.Fprintf(w, "received %d bytes", len(body))
		}))
		t.Cleanup(upstream.Close)
		flycastAddr = strings.TrimPrefix(upstream.URL, "http://")
		l := l
		l.BodyIdleTimeout = 4 * gap
		addr := startProxy(t, l)

		pr, pw := io.Pipe()
		go func() {
			for i := 0; i < chunks; i++ {
				time.Sleep(gap)
				if _, err := pw.Write([]byte("0123456789")); err != nil {
					return
				}
			}
			pw.Close()
		}()
		req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/upload", pr)
		req.Host = "s1." + testDomain
		client := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{}}
		t.Cleanup(client.CloseIdleConnections)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if want := fmt.Sprintf("received %d bytes", 10*chunks); resp.StatusCode != 200 || string(body) != want {
			t.Fatalf("status %d %q, want 200 %q", resp.StatusCode, body, want)
		}
	})
}

// An upstream failure's error text names the Flycast address. The client
// gets a fixed message; the log gets the full error, session and machine.
func TestUpstreamErrorDoesNotLeakInternals(t *testing.T) {
	backend, _ := setup(t)
	backend.set("s1", live("m1"))
	logs := captureLog(t)
	useTransport(t, defaultLimits())

	// Nothing listens here, so the dial fails with an error that contains
	// the address.
	flycastAddr = "127.0.0.1:1"
	rec := get("s1", nil)

	if rec.Code != http.StatusBadGateway {
		t.Errorf("status = %d, want 502", rec.Code)
	}
	body := rec.Body.String()
	if want := `{"error":"upstream_error","message":"browser unreachable"}`; strings.TrimSpace(body) != want {
		t.Errorf("body = %q, want %s", body, want)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	for _, secret := range []string{flycastAddr, "127.0.0.1", "dial tcp", "m1"} {
		if strings.Contains(body, secret) {
			t.Errorf("response body leaks %q: %q", secret, body)
		}
	}
	got := logs.String()
	for _, want := range []string{"session s1, machine m1 (502)", flycastAddr, "connection refused"} {
		if !strings.Contains(got, want) {
			t.Errorf("log does not contain %q: %q", want, got)
		}
	}
}

// A client that goes away before the machine answers is not a proxy error:
// no 502 and no "Proxy error" line, just one short line.
func TestClientDisconnectIsNotAProxyError(t *testing.T) {
	newSilentUpstream := func(t *testing.T) chan struct{} {
		t.Helper()
		arrived, arrive := arrivals()
		release := make(chan struct{})
		silent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			arrive()
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(silent.Close)
		t.Cleanup(func() { close(release) })
		flycastAddr = strings.TrimPrefix(silent.URL, "http://")
		return arrived
	}
	checkLog := func(t *testing.T, got string) {
		t.Helper()
		if strings.Contains(got, "Proxy error") || strings.Contains(got, "502") {
			t.Errorf("client disconnect logged as a proxy error: %q", got)
		}
		if n := strings.Count(got, "Client closed the request before the machine answered (session s1, machine m1)"); n != 1 {
			t.Errorf("want exactly one short line, got %d: %q", n, got)
		}
	}

	t.Run("handler", func(t *testing.T) {
		backend, _ := setup(t)
		backend.set("s1", live("m1"))
		newSilentUpstream(t)
		logs := captureLog(t)
		useTransport(t, defaultLimits())

		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(100*time.Millisecond, cancel)
		req := httptest.NewRequest(http.MethodGet, "/json/version", nil).WithContext(ctx)
		req.Host = "s1." + testDomain
		rec := httptest.NewRecorder()
		handler(rec, req)

		if rec.Code != statusClientClosedRequest {
			t.Errorf("status = %d, want %d", rec.Code, statusClientClosedRequest)
		}
		if rec.Body.Len() != 0 {
			t.Errorf("body = %q, want none", rec.Body.String())
		}
		checkLog(t, logs.String())
	})

	t.Run("real connection", func(t *testing.T) {
		backend, _ := setup(t)
		backend.set("s1", live("m1"))
		arrived := newSilentUpstream(t)
		logs := captureLog(t)
		l := defaultLimits()
		addr := startProxy(t, l)

		conn := dial(t, addr)
		fmt.Fprintf(conn, "GET /json/version HTTP/1.1\r\nHost: s1.%s\r\n\r\n", testDomain)
		awaitArrival(t, arrived) // the request is waiting on the machine
		conn.Close()

		deadline := time.Now().Add(5 * time.Second)
		for !strings.Contains(logs.String(), "Client closed the request") && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		checkLog(t, logs.String())
	})
}

// --- Request body idle timeout ---

// bodyLimits leaves only the body idle timeout short.
func bodyLimits() limits {
	l := shortLimits()
	l.ReadHeaderTimeout = 10 * time.Second
	l.IdleTimeout = 10 * time.Second
	l.UpstreamHeaderTimeout = 10 * time.Second
	l.BodyIdleTimeout = 200 * time.Millisecond
	return l
}

// A client that announces a body and stops sending it is answered 408 after
// the body idle timeout, and the connection to the machine is released.
func TestStalledBodyIsCutOff(t *testing.T) {
	backend, _ := setup(t)
	backend.set("s1", live("m1"))
	released := make(chan error, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := io.ReadAll(r.Body) // waits for the body the client never finishes
		released <- err
	}))
	t.Cleanup(upstream.Close)
	flycastAddr = strings.TrimPrefix(upstream.URL, "http://")
	logs := captureLog(t)
	l := bodyLimits()
	addr := startProxy(t, l)

	conn := dial(t, addr)
	fmt.Fprintf(conn, "POST /upload HTTP/1.1\r\nHost: s1.%s\r\nContent-Length: 100\r\n\r\nx", testDomain)
	start := time.Now()
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("no answer after %s: %v", time.Since(start), err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if elapsed := time.Since(start); elapsed > l.BodyIdleTimeout+2*time.Second {
		t.Errorf("answered after %s, want about %s", elapsed, l.BodyIdleTimeout)
	}
	if resp.StatusCode != http.StatusRequestTimeout || !resp.Close {
		t.Errorf("status %d, close %v; want 408 and the connection closed", resp.StatusCode, resp.Close)
	}
	if want := `{"error":"request_timeout","message":"request body timed out"}`; strings.TrimSpace(string(body)) != want {
		t.Errorf("body = %q, want %s", body, want)
	}

	select {
	case err := <-released:
		if err == nil {
			t.Errorf("the machine received a complete body")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the connection to the machine was not released")
	}
	waitForClose(t, conn)

	got := logs.String()
	if !strings.Contains(got, "Request body stalled for session s1, machine m1") {
		t.Errorf("stall not logged: %q", got)
	}
	if strings.Contains(got, "Client closed") || strings.Contains(got, "Proxy error") {
		t.Errorf("stall logged as a client hang-up or proxy error: %q", got)
	}
}

// Answers the proxy gives itself do not wait for a body that is still
// arriving: net/http would otherwise try to discard it first, unbounded.
func TestEarlyAnswersDoNotWaitForBody(t *testing.T) {
	cases := []struct {
		name, host, token string
		want              int
	}{
		{"health", "fleet-proxy.internal", "", 200},
		{"malformed subdomain", "-bad." + testDomain, "", 404},
		{"wrong internal token", "m1." + testDomain, "wrong", 403},
		{"ended session", "s1." + testDomain, "", 410},
		{"ended session, cached", "s1." + testDomain, "", 410},
	}
	backend, machines := setup(t)
	backend.set("s1", ended)
	l := bodyLimits()
	l.BodyIdleTimeout = 30 * time.Second // only the early close may help
	addr := startProxy(t, l)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conn := dial(t, addr)
			extra := ""
			if tc.token != "" {
				extra = internalTokenHeader + ": " + tc.token + "\r\n"
			}
			fmt.Fprintf(conn, "POST / HTTP/1.1\r\nHost: %s\r\n%sContent-Length: 100\r\n\r\nx", tc.host, extra)
			conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatalf("no prompt answer: %v", err)
			}
			resp.Body.Close()
			if resp.StatusCode != tc.want || !resp.Close {
				t.Errorf("status %d, close %v; want %d and the connection closed", resp.StatusCode, resp.Close, tc.want)
			}
		})
	}
	if machines.count() != 0 {
		t.Errorf("an early answer reached a machine")
	}

	// A request without a body keeps its connection.
	conn := dial(t, addr)
	io.WriteString(conn, healthRequest)
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.Close {
		t.Errorf("a health check without a body closed its connection")
	}
}

// The body idle timeout bounds silence, not length: an upload that keeps
// sending runs far longer than the timeout and completes.
func TestSteadySlowUploadCompletes(t *testing.T) {
	backend, _ := setup(t)
	backend.set("s1", live("m1"))
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		fmt.Fprintf(w, "received %d bytes", len(body))
	}))
	t.Cleanup(upstream.Close)
	flycastAddr = strings.TrimPrefix(upstream.URL, "http://")
	l := shortLimits()
	l.BodyIdleTimeout = 300 * time.Millisecond
	addr := startProxy(t, l)

	const chunks = 15 // one every 100ms: 1.5s in all, five times the timeout
	pr, pw := io.Pipe()
	go func() {
		for i := 0; i < chunks; i++ {
			time.Sleep(100 * time.Millisecond)
			if _, err := pw.Write([]byte("0123456789")); err != nil {
				return
			}
		}
		pw.Close()
	}()
	req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/upload", pr)
	req.Host = "s1." + testDomain
	client := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{}}
	t.Cleanup(client.CloseIdleConnections)
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if want := fmt.Sprintf("received %d bytes", 10*chunks); resp.StatusCode != 200 || string(body) != want {
		t.Fatalf("status %d %q, want 200 %q", resp.StatusCode, body, want)
	}
	if took := time.Since(start); took < 3*l.BodyIdleTimeout {
		t.Errorf("upload took %s only; it should outlast the timeout several times", took)
	}
}

// A response that streams, with pauses longer than the body idle timeout,
// after a small body has arrived is not cut: no body deadline is left on
// the connection, and the transport's extra read after a Content-Length
// body does not abort the response (it races with the machine's answer, so
// this test exercises that race without forcing it; TestIdleBodyRemembersEOF
// covers it deterministically). It does not guard the deadline clear at EOF
// in idleBody.Read, which net/http makes redundant.
func TestBodyDeadlineEndsWithTheBody(t *testing.T) {
	backend, _ := setup(t)
	backend.set("s1", live("m1"))
	l := bodyLimits()
	gap := 2 * l.BodyIdleTimeout
	const frames = 4
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		for i := 0; i < frames; i++ {
			fmt.Fprintf(w, "frame %d\n", i)
			w.(http.Flusher).Flush()
			time.Sleep(gap)
		}
	}))
	t.Cleanup(upstream.Close)
	flycastAddr = strings.TrimPrefix(upstream.URL, "http://")
	addr := startProxy(t, l)

	conn := dial(t, addr)
	conn.SetDeadline(time.Now().Add(30 * time.Second))
	fmt.Fprintf(conn, "POST /stream HTTP/1.1\r\nHost: s1.%s\r\nContent-Length: 5\r\n\r\nhello", testDomain)
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("stream cut: %v (got %q)", err, body)
	}
	if n := strings.Count(string(body), "frame"); resp.StatusCode != 200 || n != frames {
		t.Fatalf("status %d, %d of %d frames", resp.StatusCode, n, frames)
	}
}

// --- Signals ---

// The first signal starts the shutdown and restores default handling.
func TestFirstSignalStartsShutdown(t *testing.T) {
	t.Run("channel", func(t *testing.T) {
		sigs := make(chan os.Signal, 1)
		var stops atomic.Int32
		ctx := untilSignal(sigs, func() { stops.Add(1) })
		select {
		case <-ctx.Done():
			t.Fatal("shutdown started without a signal")
		case <-time.After(50 * time.Millisecond):
		}
		sigs <- syscall.SIGTERM
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("SIGTERM did not start the shutdown")
		}
		if stops.Load() != 1 {
			t.Errorf("default handling restored %d times, want once", stops.Load())
		}
	})

	t.Run("real signal", func(t *testing.T) {
		// The wiring main uses, with SIGUSR1 so that a stray signal
		// cannot stop the test binary. Only one signal is sent: after
		// signal.Stop a second would kill the process, as intended.
		sigs := make(chan os.Signal, 1)
		signal.Notify(sigs, syscall.SIGUSR1)
		ctx := untilSignal(sigs, func() { signal.Stop(sigs) })
		if err := syscall.Kill(os.Getpid(), syscall.SIGUSR1); err != nil {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("the signal did not start the shutdown")
		}
	})
}

// The body idle clock runs only while the proxy waits on the client. Time
// spent on the machine's side (dialling it, writing to it while it reads
// slowly, waiting for its answer) never turns into a 408.
func TestSlowMachineIsNotBlamedOnClient(t *testing.T) {
	l := bodyLimits() // body idle 200ms, the other timeouts 10s
	slow := 3 * l.BodyIdleTimeout

	type outcome struct {
		status int
		code   string
	}
	// post sends a request with a body of size bytes, all at once, and
	// returns the answer.
	post := func(t *testing.T, addr string, size int) outcome {
		t.Helper()
		conn := dial(t, addr)
		go func() {
			fmt.Fprintf(conn, "POST /upload HTTP/1.1\r\nHost: s1.%s\r\nContent-Length: %d\r\n\r\n", testDomain, size)
			conn.Write(bytes.Repeat([]byte("x"), size))
		}()
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body struct {
			Error string `json:"error"`
		}
		json.NewDecoder(resp.Body).Decode(&body)
		return outcome{resp.StatusCode, body.Error}
	}
	noStall := func(t *testing.T, logs *syncBuffer) {
		t.Helper()
		if strings.Contains(logs.String(), "Request body stalled") {
			t.Errorf("logged as a stalled body: %q", logs.String())
		}
	}

	t.Run("machine reads slowly", func(t *testing.T) {
		backend, _ := setup(t)
		backend.set("s1", live("m1"))
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(5 * l.BodyIdleTimeout) // not reading: the proxy's writes block
			body, _ := io.ReadAll(r.Body)
			fmt.Fprintf(w, "received %d bytes", len(body))
		}))
		t.Cleanup(upstream.Close)
		flycastAddr = strings.TrimPrefix(upstream.URL, "http://")
		logs := captureLog(t)
		addr := startProxy(t, l)

		// 4 MiB: far more than the socket buffers hold, so the proxy is
		// blocked writing to the machine while the client has sent it all.
		if got := post(t, addr, 4<<20); got.status != 200 {
			t.Errorf("got %+v, want 200", got)
		}
		noStall(t, logs)
	})

	for _, tc := range []struct {
		name string
		err  error
		want outcome
	}{
		{"slow dial refused", syscall.ECONNREFUSED, outcome{502, "upstream_error"}},
		{"slow dial timed out", os.ErrDeadlineExceeded, outcome{504, "upstream_error"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend, _ := setup(t)
			backend.set("s1", live("m1"))
			logs := captureLog(t)
			useTransport(t, l)
			// Set before the server starts, so the server sees it.
			proxyTransport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				time.Sleep(slow)
				return nil, &net.OpError{Op: "dial", Net: network, Err: tc.err}
			}
			addr := serveProxy(t, l)

			if got := post(t, addr, 5); got != tc.want {
				t.Errorf("got %+v, want %+v", got, tc.want)
			}
			noStall(t, logs)
		})
	}

	for _, tc := range []struct {
		name     string
		readBody bool
	}{
		{"machine reads the body and never answers", true},
		{"machine never reads the body or answers", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend, _ := setup(t)
			backend.set("s1", live("m1"))
			release := make(chan struct{})
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.readBody {
					io.ReadAll(r.Body)
				}
				select {
				case <-release:
				case <-r.Context().Done():
				}
			}))
			t.Cleanup(upstream.Close)
			t.Cleanup(func() { close(release) })
			flycastAddr = strings.TrimPrefix(upstream.URL, "http://")
			logs := captureLog(t)
			l := l
			l.UpstreamHeaderTimeout = slow
			addr := startProxy(t, l)

			if got := post(t, addr, 5); got != (outcome{504, "upstream_error"}) {
				t.Errorf("got %+v, want 504 upstream_error", got)
			}
			noStall(t, logs)
		})
	}
}

// eofThenClosed is a request body that returns all its data with io.EOF,
// then fails every read once closed, as net/http's body does.
type eofThenClosed struct {
	reads  int
	closed bool
}

func (b *eofThenClosed) Read(p []byte) (int, error) {
	b.reads++
	if b.closed {
		return 0, http.ErrBodyReadAfterClose
	}
	if b.reads > 1 {
		return 0, io.EOF
	}
	return copy(p, "hello"), io.EOF
}

func (b *eofThenClosed) Close() error {
	b.closed = true
	return nil
}

// After EOF the wrapper answers EOF itself. The transport reads once more
// after a Content-Length body; if net/http has closed the body by then
// (the machine answered first), that read must not fail and abort the
// response.
func TestIdleBodyRemembersEOF(t *testing.T) {
	src := &eofThenClosed{}
	b := &idleBody{ReadCloser: src, rc: http.NewResponseController(httptest.NewRecorder()), idle: time.Second}

	buf := make([]byte, 16)
	if n, err := b.Read(buf); n != 5 || err != io.EOF {
		t.Fatalf("first read: %d, %v", n, err)
	}
	src.Close() // the machine answered; net/http closes the request body
	for i := 0; i < 2; i++ {
		if n, err := b.Read(buf); n != 0 || err != io.EOF {
			t.Errorf("read after EOF: %d, %v; want 0, EOF", n, err)
		}
	}
	if src.reads != 1 {
		t.Errorf("the body was read %d times after EOF", src.reads-1)
	}
}

func TestDevtoolsHostCheckMatchesChromium(t *testing.T) {
	for host, want := range map[string]bool{
		"localhost": true, "localhost:3000": true, "127.0.0.1": true, "127.0.0.1:9222": true,
		"[::1]:9222": true, "fdaa:49:9990:0:1::3": true,
		"fleet-browsers.fly.dev": false, "fleet-browsers.flycast": false, "s1.proxy.test": false, "": false,
	} {
		if got := devtoolsAcceptsHost(host); got != want {
			t.Errorf("devtoolsAcceptsHost(%q) = %v, want %v", host, got, want)
		}
	}
	if !devtoolsAcceptsHost(upstreamHost) {
		t.Errorf("upstreamHost %q would be refused by Chromium's DevTools endpoint", upstreamHost)
	}
}
