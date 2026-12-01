package mcp

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHTTPHandler(t *testing.T) {
	a := &recAuditor{}
	h := HTTPHandler(func(*http.Request) HTTPServices {
		return HTTPServices{Backups: &fakeService{}, Options: []Option{WithAuditor(a), WithPipelines(&fakePipelines{})}}
	})
	do := func(method, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, "/api/mcp", strings.NewReader(body)))
		return w
	}
	if w := do("GET", ""); w.Code != 405 || w.Header().Get("Allow") != "POST" {
		t.Fatalf("GET: %d %v", w.Code, w.Header())
	}
	if w := do("POST", `{"jsonrpc":"2.0","method":"notifications/initialized"}`); w.Code != 202 || w.Body.Len() != 0 {
		t.Fatalf("notification: %d %q", w.Code, w.Body.String())
	}
	if w := do("POST", "not json"); w.Code != 200 || !strings.Contains(w.Body.String(), `"code":-32700`) {
		t.Fatalf("parse error: %d %s", w.Code, w.Body.String())
	}
	if w := do("POST", strings.Repeat("x", maxInputBytes+1)); w.Code != 413 {
		t.Fatalf("oversized body: %d", w.Code)
	}
	// No initialize needed: each request stands alone.
	w := do("POST", `{"jsonrpc":"2.0","id":"a","method":"tools/call","params":{"name":"list_pipelines","arguments":{}}}`)
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/json" || !strings.Contains(w.Body.String(), `\"orders\"`) ||
		!strings.HasPrefix(w.Body.String(), `{"jsonrpc":"2.0","id":"a"`) {
		t.Fatalf("tools/call: %d %s", w.Code, w.Body.String())
	}
	w = do("POST", `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`)
	if !strings.Contains(w.Body.String(), "list_pipelines") {
		t.Fatalf("initialize instructions: %s", w.Body.String())
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if strings.Join(a.calls, ",") != "list_pipelines:ok" {
		t.Fatalf("audit = %v", a.calls)
	}
}
