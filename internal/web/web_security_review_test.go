package web

import (
	"fmt"
	"net/http/httptest"
	"testing"
	"time"
)

// Browsers drop tab and newline from URLs, so "/\t/evil.example" is the protocol-relative "//evil.example".
func TestSafeNextRejectsControlCharacters(t *testing.T) {
	for _, n := range []string{"/\t/evil.example", "/\n/evil.example", "/\r/evil.example", "/ /evil.example", "//evil.example", "/\\evil.example"} {
		if safeNext(n) {
			t.Errorf("safeNext(%q) = true", n)
		}
	}
	for _, n := range []string{"/", "/pipelines/p1?tab=config", "/backups/jobs"} {
		if !safeNext(n) {
			t.Errorf("safeNext(%q) = false", n)
		}
	}
}

// Behind a trusted proxy the client controls the start of X-Forwarded-For; only the last entry, added by
// the proxy, identifies it.
func TestClientIPUsesProxyAppendedForwardedFor(t *testing.T) {
	e := newEnv(t, func(_ *testEnv, c *Config) { c.TrustForwardedFor = true })
	r := httptest.NewRequest("GET", "/", nil)
	r.RemoteAddr = "10.0.0.1:5555"
	r.Header.Add("X-Forwarded-For", "203.0.113.9, 198.51.100.7")
	if got := e.srv.clientIP(r); got != "198.51.100.7" {
		t.Fatalf("clientIP = %s, want the proxy-appended 198.51.100.7", got)
	}
	r.Header.Set("X-Forwarded-For", "203.0.113.9")
	r.Header.Add("X-Forwarded-For", "198.51.100.8")
	if got := e.srv.clientIP(r); got != "198.51.100.8" {
		t.Fatalf("clientIP with two headers = %s, want 198.51.100.8", got)
	}
}

// Filling the limiter with addresses must not lock out every address it does not track yet.
func TestLoginLimiterFullDoesNotLockOutNewAddresses(t *testing.T) {
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	l := NewLoginLimiter(func() time.Time { return now })
	for i := 0; i < loginLimiterMax; i++ {
		l.Fail(fmt.Sprintf("192.0.%d.%d", i/256, i%256))
	}
	if ok, _ := l.Allow("198.51.100.1"); !ok {
		t.Fatal("a new address is refused once the limiter is full")
	}
	for i := 0; i < loginMaxFailures; i++ {
		l.Fail("198.51.100.1")
	}
	if ok, _ := l.Allow("198.51.100.1"); ok {
		t.Fatal("a new address is never locked once the limiter is full")
	}
}
