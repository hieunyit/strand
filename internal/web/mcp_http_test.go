package web

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"strand/internal/web/store"
)

// MCP used to be reachable only through `strand mcp`, a stdio server the client starts on a host that has
// the binary, the metadata database and the pipelines' sockets. The console now serves it at /api/mcp
// (Streamable HTTP): any MCP client with an API token, a viewer's included, lists the pipelines with their
// live state and reads the backup catalog, without secrets, and every call is audited under its name.
func TestMCPOverHTTP(t *testing.T) {
	e := newEnv(t, nil)
	e.sampleNow()
	ctx := context.Background()
	h, _ := HashPassword("SecurePassword123!")
	u, err := e.srv.db.st.CreateUser(ctx, store.User{Username: "mcp_viewer", PasswordHash: h, Role: store.RoleViewer})
	if err != nil {
		t.Fatal(err)
	}
	_, secret, err := IssueToken(ctx, e.srv.db.st, u, "test", TokenRequest{Name: "mcp"}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	auth := map[string]string{"Authorization": "Bearer " + secret, "Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
	anon := e.client()
	post := func(body string) (int, string) {
		t.Helper()
		resp, out := e.do(anon, "POST", "/api/mcp", body, auth)
		return resp.StatusCode, out
	}
	tool := func(name, args string) (string, bool) {
		t.Helper()
		code, out := post(`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"` + name + `","arguments":` + args + `}}`)
		if code != 200 {
			t.Fatalf("%s: HTTP %d %s", name, code, out)
		}
		var r struct {
			Result struct {
				IsError bool `json:"isError"`
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"result"`
		}
		if err := json.Unmarshal([]byte(out), &r); err != nil || len(r.Result.Content) == 0 {
			t.Fatalf("%s: %s", name, out)
		}
		return r.Result.Content[0].Text, r.Result.IsError
	}

	if resp, _ := e.do(anon, "POST", "/api/mcp", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`, map[string]string{"Content-Type": "application/json"}); resp.StatusCode != 401 {
		t.Fatalf("anonymous MCP call: %d", resp.StatusCode)
	}
	code, out := post(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`)
	if code != 200 || !strings.Contains(out, `"protocolVersion":"2025-06-18"`) || !strings.Contains(out, "list_pipelines") {
		t.Fatalf("initialize: %d %s", code, out)
	}
	if code, out := post(`{"jsonrpc":"2.0","method":"notifications/initialized"}`); code != 202 {
		t.Fatalf("notification: %d %s", code, out)
	}
	// Stateless: tools are listed and called on their own requests.
	if code, out := post(`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`); code != 200 || strings.Count(out, `"name":"`) != 7 {
		t.Fatalf("tools/list: %d %s", code, out)
	}

	txt, isErr := tool("list_pipelines", `{}`)
	var list []map[string]any
	if isErr || json.Unmarshal([]byte(txt), &list) != nil || len(list) != 1 {
		t.Fatalf("list_pipelines: %s", txt)
	}
	o := list[0]
	if o["name"] != "orders" || o["running"] != true || o["state"] == nil || o["lag_seconds"] == nil ||
		!strings.Contains(txtOf(o["source"]), "strand@10.0.0.1:3306/app") || !strings.Contains(txtOf(o["target"]), "strand@10.0.0.2:5432/app") {
		t.Errorf("orders = %v", o)
	}
	got := map[string]string{"list": txt}
	got["get"], _ = tool("get_pipeline", `{"pipeline":"orders"}`)
	got["events"], _ = tool("pipeline_events", `{"pipeline":"orders","level":"ERROR"}`)
	got["tables"], _ = tool("pipeline_tables", `{"pipeline":"orders"}`)
	if !strings.Contains(got["get"], `"checkpoint"`) || !strings.Contains(got["events"], "dial mysql://") {
		t.Errorf("get_pipeline %s\nevents %s", got["get"], got["events"])
	}
	for k, v := range got {
		for _, leak := range []string{"SuperSecretSrc", "tgtSecretPw", "LeakyPass"} {
			if strings.Contains(v, leak) {
				t.Errorf("%s leaks %s", k, leak)
			}
		}
	}
	if txt, isErr := tool("get_pipeline", `{"pipeline":"nosuch"}`); !isErr || txt != "pipeline not found" {
		t.Errorf("unknown pipeline: %q", txt)
	}
	if txt, isErr := tool("list_backups", `{"limit":5}`); isErr || txt != "[]" {
		t.Errorf("list_backups: %q", txt)
	}
	if _, isErr := tool("pause_pipeline", `{"pipeline":"orders"}`); !isErr {
		t.Error("a tool outside the read-only allowlist was accepted")
	}
	if resp, _ := e.do(anon, "GET", "/api/mcp", "", auth); resp.StatusCode != 405 {
		t.Errorf("GET /api/mcp: %d", resp.StatusCode)
	}
	// A signed-in browser session still needs its CSRF token for a POST.
	c, _ := e.loginOK()
	if resp, _ := e.do(c, "POST", "/api/mcp", `{"jsonrpc":"2.0","id":3,"method":"tools/list"}`, map[string]string{"Content-Type": "application/json"}); resp.StatusCode != 403 {
		t.Errorf("session POST without CSRF: %d", resp.StatusCode)
	}

	rows, err := e.srv.db.st.ListAudit(ctx, 200)
	if err != nil {
		t.Fatal(err)
	}
	audited := map[string]bool{}
	for _, r := range rows {
		if strings.HasPrefix(r.Action, "mcp.") && strings.Contains(string(r.Data), `"user":"mcp_viewer"`) && strings.Contains(string(r.Data), `"transport":"http"`) {
			audited[r.Action] = true
		}
	}
	for _, a := range []string{"mcp.list_pipelines", "mcp.get_pipeline", "mcp.pipeline_events", "mcp.pipeline_tables", "mcp.list_backups", "mcp.pause_pipeline"} {
		if !audited[a] {
			t.Errorf("no audit row %s for mcp_viewer over http", a)
		}
	}
}

func txtOf(v any) string { b, _ := json.Marshal(v); return string(b) }
