package main

// The session re-check: a request that stays open (a WebSocket, a streamed
// response) is closed once the control plane definitely says its session is
// over, and kept open on anything else. Intervals are short here; the
// proxy's other limits stay at their defaults unless a test says otherwise.

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const testRecheck = 200 * time.Millisecond

// closeSlack is what a close may take beyond one re-check interval: the
// resolve itself and the two closes, on a loaded CI machine with -race.
const closeSlack = 700 * time.Millisecond

// useRecheckInterval sets the re-check interval for the test. Its cleanup
// waits for every watcher to stop (they read the globals the next test's
// setup writes), so register it before dialling.
func useRecheckInterval(t *testing.T, d time.Duration) {
	t.Helper()
	prev := sessionRecheckInterval
	sessionRecheckInterval = d
	t.Cleanup(func() {
		rechecks.Wait()
		sessionRecheckInterval = prev
	})
}

// recheckLimits are the defaults, with every timeout far longer than a test.
func recheckLimits() limits {
	l := defaultLimits()
	l.ShutdownTimeout = time.Second
	return l
}

// notifyingEchoServer is wsEchoServer, and closes the returned channel when
// its side of the WebSocket has ended: the proxy closed the connection.
func notifyingEchoServer(t *testing.T) (*httptest.Server, chan struct{}) {
	ended := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, brw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer close(ended)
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
		}
	}))
	t.Cleanup(srv.Close)
	return srv, ended
}

// openWebSocket upgrades a connection to the proxy for sessionID.
func openWebSocket(t *testing.T, addr, sessionID string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn := dial(t, addr)
	conn.SetDeadline(time.Now().Add(30 * time.Second))
	key := "dGhlIHNhbXBsZSBub25jZQ=="
	fmt.Fprintf(conn, "GET /devtools/browser/abc HTTP/1.1\r\nHost: %s.%s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"+
		"Sec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n", sessionID, testDomain, key)
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade: status %d", resp.StatusCode)
	}
	return conn, br
}

// echo sends msg and reads it back.
func echo(conn net.Conn, br *bufio.Reader, msg string) error {
	if err := wsWriteFrame(conn, 0x1, []byte(msg), true); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	op, got, err := wsReadFrame(br)
	if err != nil {
		return fmt.Errorf("read: %w", err)
	}
	if op != 0x1 || string(got) != msg {
		return fmt.Errorf("got opcode %d %q", op, got)
	}
	return nil
}

// awaitClosed reads until the proxy closes the connection; data or a read
// deadline fails the test. Returns how long it took.
func awaitClosed(t *testing.T, conn net.Conn, br *bufio.Reader, within time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	conn.SetReadDeadline(start.Add(within))
	_, _, err := wsReadFrame(br)
	took := time.Since(start)
	var netErr net.Error
	switch {
	case err == nil:
		t.Fatalf("got a frame instead of a close")
	case errors.As(err, &netErr) && netErr.Timeout():
		t.Fatalf("still open %s after the session ended", within)
	}
	return took
}

// A WebSocket whose session the control plane definitely reports over is
// closed, on both sides, within one re-check interval; the close is logged
// with the session and the machine.
func TestWebSocketIsClosedWhenItsSessionIsOver(t *testing.T) {
	cases := map[string]backendReply{
		"ended":         ended,
		"unbound":       unbound,
		"unknown":       unknown,
		"other machine": live("m2"),
	}
	for name, reply := range cases {
		t.Run(name, func(t *testing.T) {
			backend, _ := setup(t)
			backend.set("s1", live("m1"))
			logs := captureLog(t)
			upstream, upstreamEnded := notifyingEchoServer(t)
			flycastAddr = strings.TrimPrefix(upstream.URL, "http://")
			useRecheckInterval(t, testRecheck)
			addr := startProxy(t, recheckLimits())

			conn, br := openWebSocket(t, addr, "s1")
			if err := echo(conn, br, "before"); err != nil {
				t.Fatal(err)
			}
			backend.set("s1", reply)
			took := awaitClosed(t, conn, br, 5*time.Second)
			if took > testRecheck+closeSlack {
				t.Errorf("closed %s after the session ended; the re-check interval is %s", took, testRecheck)
			}
			select {
			case <-upstreamEnded:
			case <-time.After(2 * time.Second):
				t.Errorf("the machine's side of the WebSocket was not closed")
			}
			if !waitForLog(logs, "Closing the connection for session s1, machine m1") {
				t.Errorf("no close logged; log: %s", logs.String())
			}
		})
	}
}

// Anything that is not a definite answer keeps the WebSocket open, however
// many re-checks get it: the control plane down, 5xx (503 session_busy
// included), a token mismatch, a 404 that is not the control plane's, or a
// garbled 200.
func TestWebSocketStaysOpenWhenTheRecheckGetsNoAnswer(t *testing.T) {
	cases := map[string]backendReply{
		"connection dropped": dropConnection,
		"session busy":       {503, `{"detail":"Could not confirm the session's expiry in time","code":"session_busy"}`},
		"server error":       {500, `{"detail":"Internal server error"}`},
		"bad gateway":        {502, `<html>bad gateway</html>`},
		"token mismatch":     {401, `{"detail":"Invalid internal token"}`},
		"foreign 404":        {404, `404 page not found`},
		"garbled 200":        {200, `{"machine_id":"../../etc"}`},
	}
	for name, reply := range cases {
		t.Run(name, func(t *testing.T) {
			backend, _ := setup(t)
			backend.set("s1", live("m1"))
			logs := captureLog(t)
			flycastAddr = strings.TrimPrefix(wsEchoServer(t).URL, "http://")
			useRecheckInterval(t, testRecheck)
			addr := startProxy(t, recheckLimits())

			conn, br := openWebSocket(t, addr, "s1")
			if err := echo(conn, br, "before"); err != nil {
				t.Fatal(err)
			}
			hits := backend.hitCount()
			backend.set("s1", reply)
			for i := 0; i < 5; i++ {
				time.Sleep(testRecheck)
				if err := echo(conn, br, fmt.Sprintf("during %d", i)); err != nil {
					t.Fatalf("closed after %d intervals of %q: %v", i+1, name, err)
				}
			}
			if got := backend.hitCount() - hits; got < 3 {
				t.Errorf("only %d re-checks in 5 intervals", got)
			}
			if strings.Contains(logs.String(), "Closing the connection") {
				t.Errorf("a close was logged: %s", logs.String())
			}
			if !strings.Contains(logs.String(), "Re-check of session s1, machine m1 got no answer") {
				t.Errorf("the unanswered re-checks were not logged: %s", logs.String())
			}

			// The first definite answer still closes it.
			backend.set("s1", ended)
			awaitClosed(t, conn, br, testRecheck+closeSlack)
		})
	}
}

// A live session's WebSocket stays open across many re-checks, each of
// which asks the control plane (no answer is cached), at about one per
// interval.
func TestLiveSessionsWebSocketStaysOpenAcrossRechecks(t *testing.T) {
	backend, _ := setup(t)
	backend.set("s1", live("m1"))
	flycastAddr = strings.TrimPrefix(wsEchoServer(t).URL, "http://")
	useRecheckInterval(t, testRecheck)
	addr := startProxy(t, recheckLimits())

	conn, br := openWebSocket(t, addr, "s1")
	start, hits := time.Now(), backend.hitCount()
	const intervals = 8
	for i := 0; i < intervals; i++ {
		time.Sleep(testRecheck)
		if err := echo(conn, br, fmt.Sprintf("message %d", i)); err != nil {
			t.Fatalf("message %d after %s: %v", i, time.Since(start), err)
		}
	}
	elapsed := time.Since(start)
	rechecked := backend.hitCount() - hits
	// The first after half to one interval, then one per interval.
	most := int(elapsed/testRecheck) + 2
	if rechecked < intervals-2 || rechecked > most {
		t.Errorf("%d re-checks in %s with a %s interval, want %d to %d", rechecked, elapsed, testRecheck, intervals-2, most)
	}
}

// A streamed response is cut once its session is over, on both sides.
func TestStreamedResponseIsCutWhenItsSessionIsOver(t *testing.T) {
	backend, _ := setup(t)
	backend.set("s1", live("m1"))
	upstreamEnded := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Ends only when the proxy's side of the request goes away: the
		// writes fail or the request's context is done.
		defer close(upstreamEnded)
		for i := 0; ; i++ {
			if _, err := fmt.Fprintf(w, "frame %d\n", i); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}))
	t.Cleanup(upstream.Close)
	flycastAddr = strings.TrimPrefix(upstream.URL, "http://")
	useRecheckInterval(t, testRecheck)
	addr := startProxy(t, recheckLimits())

	conn := dial(t, addr)
	fmt.Fprintf(conn, "GET /stream HTTP/1.1\r\nHost: s1.%s\r\n\r\n", testDomain)
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	line := make([]byte, 8)
	if _, err := io.ReadFull(resp.Body, line); err != nil {
		t.Fatalf("first frame: %v", err)
	}
	backend.set("s1", ended)
	start := time.Now()
	conn.SetReadDeadline(start.Add(5 * time.Second))
	_, err = io.Copy(io.Discard, resp.Body)
	took := time.Since(start)
	if err == nil {
		t.Fatalf("the stream ended cleanly instead of being cut")
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("the stream was still open after 5s: %v", err)
	}
	if took > testRecheck+closeSlack {
		t.Errorf("cut %s after the session ended", took)
	}
	select {
	case <-upstreamEnded:
	case <-time.After(2 * time.Second):
		t.Errorf("the machine's side of the stream was not closed")
	}
}

// During an outage of the control plane every open connection's re-check
// fails at once: the lines are rate-limited, with a count.
func TestUnansweredRechecksAreLoggedAtMostOncePerPeriod(t *testing.T) {
	logs := captureLog(t)
	l := &throttledLog{period: time.Hour}
	for i := 0; i < 100; i++ {
		l.Printf("Re-check of session s%d got no answer", i)
	}
	if n := strings.Count(logs.String(), "got no answer"); n != 1 {
		t.Fatalf("%d lines in one period, want 1: %s", n, logs.String())
	}
	l.mu.Lock()
	l.last = time.Now().Add(-2 * time.Hour) // the period has passed
	l.mu.Unlock()
	l.Printf("Re-check of session s100 got no answer")
	if !strings.Contains(logs.String(), "s100 got no answer (and 99 more like it in the last") {
		t.Errorf("the dropped lines were not counted: %s", logs.String())
	}
}

// A request still waiting for the machine's headers when its session ends
// gets 410, not a proxy error.
func TestRequestWaitingForTheMachineGets410WhenItsSessionEnds(t *testing.T) {
	backend, _ := setup(t)
	backend.set("s1", live("m1"))
	logs := captureLog(t)
	arrived, arrive := arrivals()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrive()
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second):
		}
	}))
	t.Cleanup(upstream.Close)
	flycastAddr = strings.TrimPrefix(upstream.URL, "http://")
	useRecheckInterval(t, testRecheck)
	addr := startProxy(t, recheckLimits())

	conn := dial(t, addr)
	fmt.Fprintf(conn, "GET /slow HTTP/1.1\r\nHost: s1.%s\r\n\r\n", testDomain)
	awaitArrival(t, arrived)
	backend.set("s1", ended)
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusGone || !strings.Contains(string(body), "session ended") {
		t.Errorf("status %d %s, want 410 session ended", resp.StatusCode, body)
	}
	if strings.Contains(logs.String(), "Proxy error") || strings.Contains(logs.String(), "Client closed") {
		t.Errorf("logged as a proxy error or a client hang-up: %s", logs.String())
	}
}

// The internal machine route has no session, and nothing to re-check.
func TestInternalRouteIsNotRechecked(t *testing.T) {
	backend, _ := setup(t)
	flycastAddr = strings.TrimPrefix(wsEchoServer(t).URL, "http://")
	useRecheckInterval(t, testRecheck)
	addr := startProxy(t, recheckLimits())

	conn := dial(t, addr)
	conn.SetDeadline(time.Now().Add(30 * time.Second))
	fmt.Fprintf(conn, "GET /ws HTTP/1.1\r\nHost: m1.%s\r\n%s: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"+
		"Sec-WebSocket-Key: x\r\nSec-WebSocket-Version: 13\r\n\r\n", testDomain, internalTokenHeader, testToken)
	br := bufio.NewReader(conn)
	if resp, err := http.ReadResponse(br, nil); err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade: %v %v", resp, err)
	}
	time.Sleep(3 * testRecheck)
	if err := echo(conn, br, "still here"); err != nil {
		t.Fatal(err)
	}
	if hits := backend.hitCount(); hits != 0 {
		t.Errorf("the internal route resolved %d times", hits)
	}
}

func TestFirstRecheckDelayIsHalfToOneInterval(t *testing.T) {
	for i := 0; i < 1000; i++ {
		d := firstRecheckDelay(30 * time.Second)
		if d < 15*time.Second || d > 30*time.Second {
			t.Fatalf("first re-check after %s", d)
		}
	}
}

func TestRecheckVerdict(t *testing.T) {
	cases := []struct {
		name  string
		res   resolveResult
		close bool
	}{
		{"live here", resolveResult{machineID: "m1", definite: true}, false},
		{"live elsewhere", resolveResult{machineID: "m2", definite: true}, true},
		{"ended", resolveResult{errMsg: "session ended", definite: true, final: true}, true},
		{"unbound", resolveResult{errMsg: "session is not attached to a machine", definite: true}, true},
		{"backend error", backendError("backend error"), false},
	}
	for _, tc := range cases {
		if got, _ := recheckVerdict(tc.res, "m1"); got != tc.close {
			t.Errorf("%s: close %v, want %v", tc.name, got, tc.close)
		}
	}
}
