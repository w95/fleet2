package main

import (
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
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
var proxyTransport = &http.Transport{
	DialContext: (&net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}).DialContext,
	MaxIdleConns:        100,
	MaxIdleConnsPerHost: 20,
	IdleConnTimeout:     90 * time.Second,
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
	if token := r.Header.Get(internalTokenHeader); token != "" {
		// Direct machine-ID route, for control-plane-to-machine calls only.
		// A machine ID is not a secret (the API returns it), so this route
		// must never be reachable without the internal token.
		if subtle.ConstantTimeCompare([]byte(token), []byte(internalToken)) != 1 {
			writeErrorJSON(w, "invalid internal token", http.StatusForbidden)
			return
		}
		machineID = subdomain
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
		log.Printf("Proxy error for machine %s: %v", machineID, err)
		http.Error(w, "proxy error: "+err.Error(), http.StatusBadGateway)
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

func writeErrorJSON(w http.ResponseWriter, message string, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{
		"error":   "session_error",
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

	go sweepCacheLoop()

	log.Printf("Fleet proxy starting on :%s — routing *.%s via Flycast (%s), backend=%s",
		port, proxyDomain, flycastAddr, backendURL)
	log.Fatal(http.ListenAndServe(":"+port, http.HandlerFunc(handler)))
}
