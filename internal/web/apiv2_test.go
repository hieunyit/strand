package web

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"strand/internal/web/store"
)

func v2JSON(t *testing.T, body string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		t.Fatalf("not JSON: %v\n%s", err, body)
	}
	return m
}

func v2Code(t *testing.T, body string) string {
	t.Helper()
	e, _ := v2JSON(t, body)["error"].(map[string]any)
	if e == nil {
		t.Fatalf("no v2 error body: %s", body)
	}
	c, _ := e["code"].(string)
	return c
}

// The OpenAPI document is generated from the route table: every route is documented, every documented
// operation is a route, and every $ref resolves.
func TestAPIv2OpenAPIMatchesRoutes(t *testing.T) {
	e := newEnv(t, nil)
	c, _ := e.loginOK()
	resp, body := e.do(c, "GET", "/api/v2/openapi.json", "", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("openapi.json: %d %s", resp.StatusCode, body)
	}
	doc := v2JSON(t, body)
	if doc["openapi"] != "3.1.0" {
		t.Fatalf("openapi version: %v", doc["openapi"])
	}
	paths := doc["paths"].(map[string]any)
	seen := map[string]bool{}
	for _, rt := range e.srv.v2Routes() {
		p := pathParamRE.ReplaceAllString(rt.Path, "{$1}")
		ops, ok := paths[p].(map[string]any)
		if !ok || ops[strings.ToLower(rt.Method)] == nil {
			t.Errorf("route %s %s is not in the OpenAPI document", rt.Method, rt.Path)
		}
		if rt.Summary == "" || rt.Tag == "" || rt.Handle == nil {
			t.Errorf("route %s %s lacks summary, tag or handler", rt.Method, rt.Path)
		}
		key := rt.Method + " " + p
		if seen[key] {
			t.Errorf("route %s declared twice", key)
		}
		seen[key] = true
	}
	n := 0
	for p, ops := range paths {
		for m := range ops.(map[string]any) {
			n++
			if !seen[strings.ToUpper(m)+" "+p] {
				t.Errorf("documented operation %s %s has no route", m, p)
			}
		}
	}
	schemas := doc["components"].(map[string]any)["schemas"].(map[string]any)
	responses := doc["components"].(map[string]any)["responses"].(map[string]any)
	var walk func(v any)
	walk = func(v any) {
		switch x := v.(type) {
		case map[string]any:
			if ref, ok := x["$ref"].(string); ok {
				switch {
				case strings.HasPrefix(ref, "#/components/schemas/"):
					if schemas[strings.TrimPrefix(ref, "#/components/schemas/")] == nil {
						t.Errorf("dangling $ref %s", ref)
					}
				case strings.HasPrefix(ref, "#/components/responses/"):
					if responses[strings.TrimPrefix(ref, "#/components/responses/")] == nil {
						t.Errorf("dangling $ref %s", ref)
					}
				default:
					t.Errorf("unexpected $ref %s", ref)
				}
			}
			for _, vv := range x {
				walk(vv)
			}
		case []any:
			for _, vv := range x {
				walk(vv)
			}
		}
	}
	walk(doc)
	if n < 30 {
		t.Fatalf("only %d operations documented", n)
	}
}

// Every v2 error has the same body; authentication, permission and routing errors included.
func TestAPIv2ErrorFormat(t *testing.T) {
	e := newEnv(t, nil)
	anon := e.client()
	resp, body := e.do(anon, "GET", "/api/v2/pipelines", "", nil)
	if resp.StatusCode != 401 || v2Code(t, body) != "unauthenticated" {
		t.Fatalf("no credentials: %d %s", resp.StatusCode, body)
	}
	resp, body = e.do(anon, "GET", "/api/v2/pipelines", "", map[string]string{"Authorization": "Bearer strand_nope"})
	if resp.StatusCode != 401 || v2Code(t, body) != "unauthenticated" {
		t.Fatalf("unknown token: %d %s", resp.StatusCode, body)
	}
	c, csrf := e.loginOK()
	resp, body = e.do(c, "GET", "/api/v2/no-such-thing", "", nil)
	if resp.StatusCode != 404 || v2Code(t, body) != "not_found" {
		t.Fatalf("unknown endpoint: %d %s", resp.StatusCode, body)
	}
	resp, body = e.do(c, "GET", "/api/v2/pipelines/nope", "", nil)
	if resp.StatusCode != 404 || v2Code(t, body) != "pipeline_not_found" {
		t.Fatalf("unknown pipeline: %d %s", resp.StatusCode, body)
	}
	resp, body = e.do(c, "POST", "/api/v2/account/tokens", `{"name":"x"}`, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != 403 || v2Code(t, body) != "csrf_rejected" {
		t.Fatalf("write without CSRF: %d %s", resp.StatusCode, body)
	}
	resp, body = e.do(c, "POST", "/api/v2/account/tokens", `{"name":"x","bogus":1}`, map[string]string{"Content-Type": "application/json", csrfHeader: csrf})
	if resp.StatusCode != 400 || v2Code(t, body) != "invalid_request" {
		t.Fatalf("unknown field: %d %s", resp.StatusCode, body)
	}
}

func v2CreateToken(t *testing.T, e *testEnv, c *http.Client, csrf, body string) (int, map[string]any) {
	t.Helper()
	resp, out := e.do(c, "POST", "/api/v2/account/tokens", body, map[string]string{"Content-Type": "application/json", csrfHeader: csrf})
	return resp.StatusCode, v2JSON(t, out)
}

// Token lifecycle: create (secret once), role cap, expiry, rotate, revoke, admin list, disable user.
func TestAPIv2Tokens(t *testing.T) {
	e := newEnv(t, nil)
	c, csrf := e.loginOK()
	bearer := func(tok string) map[string]string { return map[string]string{"Authorization": "Bearer " + tok} }

	code, created := v2CreateToken(t, e, c, csrf, `{"name":"ci","role":"viewer","expires_in_days":1,"description":"nightly"}`)
	if code != 201 {
		t.Fatalf("create: %d %v", code, created)
	}
	secret, _ := created["secret"].(string)
	tok := created["token"].(map[string]any)
	if !strings.HasPrefix(secret, "strand_") || tok["role"] != "viewer" || tok["expires_at"] == nil || tok["description"] != "nightly" {
		t.Fatalf("created token: %v", created)
	}
	anon := e.client()
	resp, body := e.do(anon, "GET", "/api/v2/me", "", bearer(secret))
	if me := v2JSON(t, body); resp.StatusCode != 200 || me["role"] != "viewer" || me["via"] != "token" {
		t.Fatalf("me with viewer token: %d %s", resp.StatusCode, body)
	}
	// Capped at viewer: an operator action is refused although the user is admin.
	resp, body = e.do(anon, "POST", "/api/v2/pipelines/orders/stop", "", bearer(secret))
	if resp.StatusCode != 403 || v2Code(t, body) != "forbidden" {
		t.Fatalf("viewer token on an operator action: %d %s", resp.StatusCode, body)
	}
	// Out-of-range lifetime and an unknown role are refused.
	if code, out := v2CreateToken(t, e, c, csrf, `{"name":"x","expires_in_days":400}`); code != 400 {
		t.Fatalf("expires_in_days 400: %d %v", code, out)
	}
	if code, out := v2CreateToken(t, e, c, csrf, `{"name":"x","role":"root"}`); code != 400 {
		t.Fatalf("role root: %d %v", code, out)
	}
	// A viewer user cannot mint an operator token.
	ctx := context.Background()
	h, _ := HashPassword("SecurePassword123!")
	viewer, err := e.srv.db.st.CreateUser(ctx, store.User{Username: "vic", PasswordHash: h, Role: store.RoleViewer})
	if err != nil {
		t.Fatal(err)
	}
	vt, vsecret, err := IssueToken(ctx, e.srv.db.st, viewer, "test", TokenRequest{Name: "v"}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	resp, body = e.do(anon, "POST", "/api/v2/account/tokens", `{"name":"up","role":"operator"}`, map[string]string{"Authorization": "Bearer " + vsecret, "Content-Type": "application/json"})
	if resp.StatusCode != 403 {
		t.Fatalf("viewer mints operator token: %d %s", resp.StatusCode, body)
	}

	// Rotate: new secret works, old one does not.
	id := int64(tok["id"].(float64))
	resp, body = e.do(c, "POST", "/api/v2/account/tokens/"+itoa64(id)+"/rotate", "", map[string]string{csrfHeader: csrf})
	if resp.StatusCode != 201 {
		t.Fatalf("rotate: %d %s", resp.StatusCode, body)
	}
	rotated := v2JSON(t, body)
	newSecret := rotated["secret"].(string)
	if resp, _ := e.do(anon, "GET", "/api/v2/me", "", bearer(secret)); resp.StatusCode != 401 {
		t.Fatalf("old secret after rotate: %d", resp.StatusCode)
	}
	if resp, _ := e.do(anon, "GET", "/api/v2/me", "", bearer(newSecret)); resp.StatusCode != 200 {
		t.Fatalf("new secret after rotate: %d", resp.StatusCode)
	}
	// Expiry: one day later the token is refused with token_expired.
	e.clock.Advance(25 * time.Hour)
	resp, body = e.do(anon, "GET", "/api/v2/me", "", bearer(newSecret))
	if resp.StatusCode != 401 || v2Code(t, body) != "token_expired" {
		t.Fatalf("expired token: %d %s", resp.StatusCode, body)
	}
	c, csrf = e.loginOK() // the console session also timed out
	// Admin list: filter by user and active.
	resp, body = e.do(c, "GET", "/api/v2/tokens?user=vic&active=true", "", nil)
	page := v2JSON(t, body)
	items, _ := page["items"].([]any)
	if resp.StatusCode != 200 || len(items) != 1 || items[0].(map[string]any)["username"] != "vic" {
		t.Fatalf("admin token list: %d %s", resp.StatusCode, body)
	}
	// Disabling the user revokes its tokens.
	resp, body = e.do(c, "POST", "/api/v1/users/vic/disable", "", map[string]string{csrfHeader: csrf})
	if resp.StatusCode != 200 {
		t.Fatalf("disable vic: %d %s", resp.StatusCode, body)
	}
	if got, _, _ := e.srv.db.st.GetUserToken(ctx, vt.ID); got.RevokedAt == nil {
		t.Fatal("disabling the user left its token active")
	}
	// Revoke by the admin endpoint.
	resp, _ = e.do(c, "DELETE", "/api/v2/tokens/"+itoa64(int64(rotated["token"].(map[string]any)["id"].(float64))), "", map[string]string{csrfHeader: csrf})
	if resp.StatusCode != 204 {
		t.Fatalf("admin revoke: %d", resp.StatusCode)
	}
}

func itoa64(n int64) string { return strconv.FormatInt(n, 10) }

// Lists are paginated with an opaque cursor.
func TestAPIv2Pagination(t *testing.T) {
	e := newEnv(t, nil)
	c, csrf := e.loginOK()
	for _, n := range []string{"a", "b", "c"} {
		if code, out := v2CreateToken(t, e, c, csrf, `{"name":"`+n+`"}`); code != 201 {
			t.Fatalf("create %s: %d %v", n, code, out)
		}
	}
	_, body := e.do(c, "GET", "/api/v2/account/tokens?limit=2", "", nil)
	p1 := v2JSON(t, body)
	if len(p1["items"].([]any)) != 2 || p1["next_cursor"] == nil {
		t.Fatalf("page 1: %s", body)
	}
	_, body = e.do(c, "GET", "/api/v2/account/tokens?limit=2&cursor="+p1["next_cursor"].(string), "", nil)
	p2 := v2JSON(t, body)
	if len(p2["items"].([]any)) != 1 || p2["next_cursor"] != nil {
		t.Fatalf("page 2: %s", body)
	}
	if resp, body := e.do(c, "GET", "/api/v2/account/tokens?limit=0", "", nil); resp.StatusCode != 400 {
		t.Fatalf("limit 0: %d %s", resp.StatusCode, body)
	}
}

// Pipelines and jobs answer in the v2 shapes; destructive operations need the name repeated.
func TestAPIv2PipelinesAndJobs(t *testing.T) {
	e := newEnv(t, nil)
	c, csrf := e.loginOK()
	resp, body := e.do(c, "GET", "/api/v2/pipelines", "", nil)
	items, _ := v2JSON(t, body)["items"].([]any)
	if resp.StatusCode != 200 || len(items) == 0 {
		t.Fatalf("pipelines: %d %s", resp.StatusCode, body)
	}
	name := items[0].(map[string]any)["name"].(string)
	resp, body = e.do(c, "GET", "/api/v2/pipelines/"+name, "", nil)
	if d := v2JSON(t, body); resp.StatusCode != 200 || d["pipeline"] == nil || d["status"] == nil {
		t.Fatalf("pipeline detail: %d %s", resp.StatusCode, body)
	}
	resp, body = e.do(c, "DELETE", "/api/v2/pipelines/"+name, `{"confirm":"wrong"}`, map[string]string{csrfHeader: csrf, "Content-Type": "application/json"})
	if resp.StatusCode != 400 || v2Code(t, body) != "confirmation_required" {
		t.Fatalf("delete without the right confirm: %d %s", resp.StatusCode, body)
	}
	resp, body = e.do(c, "GET", "/api/v2/jobs", "", nil)
	if _, ok := v2JSON(t, body)["items"]; resp.StatusCode != 200 || !ok {
		t.Fatalf("jobs: %d %s", resp.StatusCode, body)
	}
	resp, body = e.do(c, "GET", "/api/v2/jobs/does-not-exist", "", nil)
	if resp.StatusCode != 404 || v2Code(t, body) != "job_not_found" {
		t.Fatalf("unknown job: %d %s", resp.StatusCode, body)
	}
	resp, body = e.do(c, "POST", "/api/v2/pipelines/"+name+"/pause", `{"scope":"everything"}`, map[string]string{csrfHeader: csrf, "Content-Type": "application/json"})
	if resp.StatusCode != 400 {
		t.Fatalf("pause with a bad scope: %d %s", resp.StatusCode, body)
	}
}

// Swagger UI is served from the binary, under a CSP that still allows its data: images only.
func TestAPIv2SwaggerPage(t *testing.T) {
	e := newEnv(t, nil)
	c, _ := e.loginOK()
	resp, body := e.do(c, "GET", "/api/docs", "", nil)
	if resp.StatusCode != 200 || !strings.Contains(body, "/static/swagger/swagger-ui-bundle.js") || !strings.Contains(body, `name="strand-csrf"`) {
		t.Fatalf("/api/docs: %d %s", resp.StatusCode, body)
	}
	if csp := resp.Header.Get("Content-Security-Policy"); !strings.Contains(csp, "img-src 'self' data:") || strings.Contains(csp, "unsafe") {
		t.Fatalf("CSP of /api/docs: %q", csp)
	}
	for _, a := range []string{"/static/swagger/swagger-ui-bundle.js", "/static/swagger/swagger-ui.css", "/static/swagger/strand-init.js", "/static/swagger/LICENSE"} {
		if resp, _ := e.do(c, "GET", a, "", nil); resp.StatusCode != 200 {
			t.Fatalf("%s: %d", a, resp.StatusCode)
		}
	}
	if resp, _ := e.do(e.client(), "GET", "/api/docs", "", nil); resp.StatusCode == 200 {
		t.Fatal("/api/docs is served without signing in")
	}
}
