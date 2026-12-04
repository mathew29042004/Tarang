package main

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func testServer() *server {
	return &server{
		log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		clients: map[chan sseMsg]struct{}{},
		cache:   map[string]cached{},
		comm:    &community{stations: map[string][2]float64{"osm:node/42": {13.05, 80.25}}},
	}
}

func checkin(s *server, body, remote string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/api/public-chargers/checkin", strings.NewReader(body))
	r.RemoteAddr = remote
	w := httptest.NewRecorder()
	s.chargerCheckin(w, r)
	return w
}

func TestCheckinRejectsBadInputBeforeTouchingTheRateLimit(t *testing.T) {
	s := testServer()
	cases := map[string]string{
		"not json":        `{`,
		"unknown status":  `{"station_id":"osm:node/42","status":"exploded"}`,
		"malformed id":    `{"station_id":"osm:node/42; DROP TABLE","status":"working"}`,
		"unknown station": `{"station_id":"osm:node/43","status":"working"}`,
		"bench id off":    `{"station_id":"bench:1","status":"working"}`, // only with API_BENCH=1
	}
	for name, body := range cases {
		if w := checkin(s, body, "10.0.0.1:1"); w.Code != http.StatusBadRequest {
			t.Errorf("%s: got %d, want 400", name, w.Code)
		}
	}
	// None of those used up the client's allowance for the real station: this reaches the
	// publish step (and fails there, as there is no broker in the test), not 429.
	if w := checkin(s, `{"station_id":"osm:node/42","status":"working"}`, "10.0.0.1:1"); w.Code != http.StatusBadGateway {
		t.Fatalf("got %d, want 502 from publish", w.Code)
	}
}

func TestFailedPublishDoesNotLockTheDriverOut(t *testing.T) {
	s := testServer()
	body := `{"station_id":"osm:node/42","status":"broken"}`
	for i := 0; i < 2; i++ {
		if w := checkin(s, body, "10.0.0.2:1"); w.Code != http.StatusBadGateway {
			t.Fatalf("attempt %d: got %d, want 502 (retry allowed after a broker failure)", i, w.Code)
		}
	}
}

func TestRateLimitIsPerClientAndStation(t *testing.T) {
	rl := &rateLimiter{last: map[string]time.Time{}}
	if !rl.allow("a|s1") || rl.allow("a|s1") {
		t.Fatal("second check-in within 3 minutes must be refused")
	}
	if !rl.allow("a|s2") || !rl.allow("b|s1") {
		t.Fatal("other stations and other clients are independent")
	}
	rl.forget("a|s1")
	if !rl.allow("a|s1") {
		t.Fatal("forget must allow again")
	}
}

func TestCleanStripsControlCharactersAndCapsRunes(t *testing.T) {
	if got := clean("  ok\x00\nfine  ", 100); got != "ok  fine" {
		t.Fatalf("%q", got)
	}
	if got := clean("சார்ஜர் வேலை செய்கிறது", 5); len([]rune(got)) != 5 {
		t.Fatalf("cap must count runes, not bytes: %q", got)
	}
}

func TestBenchStationsOnlyExistInBenchMode(t *testing.T) {
	c := &community{stations: map[string][2]float64{}}
	if _, ok := c.location("bench:3"); ok {
		t.Fatal("bench ids must be unknown unless API_BENCH=1")
	}
	c.bench = true
	a, _ := c.location("bench:0")
	b, ok := c.location("bench:1")
	if !ok || a[0] != b[0] || b[1]-a[1] < 0.009 || b[1]-a[1] > 0.0095 {
		t.Fatalf("bench stations ~1 km apart on one line: %v %v", a, b)
	}
}

func TestClientKeyIsStableAndDoesNotContainTheAddress(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.RemoteAddr = "203.0.113.9:5555"
	r.Header.Set("User-Agent", "phone")
	k1, k2 := clientKey(r), clientKey(r)
	if k1 != k2 || len(k1) != 16 || strings.Contains(k1, "203") {
		t.Fatalf("key %q / %q", k1, k2)
	}
	r.RemoteAddr = "203.0.113.9:6666" // same device, new source port
	if clientKey(r) != k1 {
		t.Fatal("the port must not change the key")
	}
}
