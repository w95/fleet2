package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

var (
	proxyDomain string
	browserApp  string
	flycastAddr string
	backendURL  string
)

// --- Session cache ---

type cacheEntry struct {
	machineID  string // empty means negative (session not live)
	errMsg     string
	errStatus  int
	resolvedAt time.Time
}

const (
	positiveTTL = 60 * time.Second
	negativeTTL = 30 * time.Second
)

var (
	cacheMu sync.RWMutex
	cache   = make(map[string]*cacheEntry)
)

func getCached(sessionID string) (*cacheEntry, bool) {
	cacheMu.RLock()
	defer cacheMu.RUnlock()
	entry, ok := cache[sessionID]
	if !ok {
		return nil, false
	}
	ttl := positiveTTL
	if entry.machineID == "" {
		ttl = negativeTTL
	}
	if time.Since(entry.resolvedAt) > ttl {
		return nil, false
	}
	return entry, true
}

func setCache(sessionID string, entry *cacheEntry) {
	cacheMu.Lock()
	defer cacheMu.Unlock()
	cache[sessionID] = entry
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

// resolveSession calls the backend to validate a session and get its machine_id.
func resolveSession(sessionID string) *cacheEntry {
	reqURL := fmt.Sprintf("%s/internal/resolve/%s", backendURL, sessionID)

	resp, err := resolveClient.Get(reqURL)
	if err != nil {
		log.Printf("Backend resolve error for %s: %v", sessionID, err)
		return &cacheEntry{errMsg: "backend unreachable", errStatus: http.StatusBadGateway, resolvedAt: time.Now()}
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode == 200 {
		var result resolveResponse
		if err := json.Unmarshal(body, &result); err != nil {
			log.Printf("Failed to parse resolve response for %s: %v", sessionID, err)
			return &cacheEntry{errMsg: "invalid backend response", errStatus: http.StatusBadGateway, resolvedAt: time.Now()}
		}
		return &cacheEntry{machineID: result.MachineID, resolvedAt: time.Now()}
	}

	// Parse error from FastAPI's HTTPException format: {"detail": {"error": "...", "status": "..."}}
	var errResp resolveErrorResponse
	json.Unmarshal(body, &errResp)

	if errResp.Detail.Error == "session_not_found" {
		return &cacheEntry{errMsg: "session not found", errStatus: http.StatusNotFound, resolvedAt: time.Now()}
	}

	status := errResp.Detail.Status
	if status == "" {
		status = "unknown"
	}
	return &cacheEntry{
		errMsg:     fmt.Sprintf("session ended (status: %s)", status),
		errStatus:  http.StatusGone,
		resolvedAt: time.Now(),
	}
}

// --- Handler ---

func handler(w http.ResponseWriter, r *http.Request) {
	host := r.Host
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
	if subdomain == "" {
		http.Error(w, "missing identifier in hostname", http.StatusBadRequest)
		return
	}

	// Try to resolve subdomain as a session ID via the backend.
	// On "session_not_found", fall back to direct machine_id routing
	// (used by internal backend-to-machine calls).
	entry, ok := getCached(subdomain)
	if !ok {
		entry = resolveSession(subdomain)
		setCache(subdomain, entry)
	}

	var machineID string
	if entry.machineID != "" {
		// Session resolved successfully
		machineID = entry.machineID
	} else if entry.errStatus == http.StatusNotFound {
		// Not a session — treat as direct machine_id
		machineID = subdomain
	} else {
		// Session exists but is not active, or backend error
		writeErrorJSON(w, entry.errMsg, entry.errStatus)
		return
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

	log.Printf("Fleet proxy starting on :%s — routing *.%s via Flycast (%s), backend=%s",
		port, proxyDomain, flycastAddr, backendURL)
	log.Fatal(http.ListenAndServe(":"+port, http.HandlerFunc(handler)))
}
