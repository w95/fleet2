package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

func (b *fakeBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.hits++
	b.lastAuth = r.Header.Get("Authorization")

	reply, ok := b.sessions[strings.TrimPrefix(r.URL.Path, "/internal/resolve/")]
	if !ok {
		reply = unknown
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
	if got := machines.hosts[0]; got != "fleet-browsers.fly.dev" {
		t.Errorf("upstream Host = %q", got)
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
