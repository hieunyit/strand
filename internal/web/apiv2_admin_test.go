package web

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"strand/internal/web/store"
)

// Backup resources under /api/v2: same data as /api/v1, lists in "items" with the v1 extras kept, v2 errors,
// and stored secrets never echoed.
func TestAPIv2Backups(t *testing.T) {
	e := newCPEnv(t)
	a := e.admin()
	id := decode(t, a.must("POST", "/api/v2/backup-connections", storedConn("prod"), 201))["connection"].(map[string]any)["id"].(string)
	a.must("POST", "/api/v2/backup-connections", storedConn("dr"), 201)
	page := decode(t, a.must("GET", "/api/v2/backup-connections?limit=1", nil, 200))
	if items, _ := page["items"].([]any); len(items) != 1 || page["next_cursor"] == nil {
		t.Fatalf("connections page 1: %v", page)
	}
	page = decode(t, a.must("GET", "/api/v2/backup-connections?limit=1&cursor="+page["next_cursor"].(string), nil, 200))
	if items, _ := page["items"].([]any); len(items) != 1 || page["next_cursor"] != nil {
		t.Fatalf("connections page 2: %v", page)
	}
	if out := a.must("GET", "/api/v2/backup-connections/"+id, nil, 200); strings.Contains(out, canary) {
		t.Fatalf("connection secret echoed: %s", out)
	}
	a.must("POST", "/api/v2/backup-connections/"+id+"/test", nil, 200)

	pid := decode(t, a.must("POST", "/api/v2/backup-policies", map[string]any{"name": "nightly", "schedule": map[string]any{"kind": "daily", "at": "03:00"}}, 201))["policy"].(map[string]any)["id"].(string)
	a.must("PUT", "/api/v2/backup-policies/"+pid, map[string]any{"name": "nightly", "schedule": map[string]any{"kind": "daily", "at": "04:00"}}, 200)
	if out := a.must("GET", "/api/v2/backup-policies/"+pid, nil, 200); !strings.Contains(out, "04:00") {
		t.Fatalf("policy after PUT: %s", out)
	}
	pols := decode(t, a.must("GET", "/api/v2/backup-policies", nil, 200))
	if items, _ := pols["items"].([]any); len(items) != 4 || pols["overridable_fields"] == nil || pols["policies"] != nil {
		t.Fatalf("policy list envelope (3 built-in + 1): %v", pols)
	}
	a.must("DELETE", "/api/v2/backup-policies/"+pid, nil, 204)
	rules := decode(t, a.must("GET", "/api/v2/backup-notify-rules", nil, 200))
	if items, ok := rules["items"].([]any); !ok || len(items) != 0 || rules["events"] == nil {
		t.Fatalf("rules envelope: %v", rules)
	}
	if jobs := decode(t, a.must("GET", "/api/v2/backup-jobs", nil, 200)); jobs["items"] == nil {
		t.Fatalf("backup jobs envelope: %v", jobs)
	}
	if bs := decode(t, a.must("GET", "/api/v2/backups", nil, 200)); bs["items"] == nil || bs["backups"] != nil {
		t.Fatalf("restore points envelope: %v", bs)
	}
	// Errors from the v1 handlers come back in the v2 format.
	if code := v2Code(t, a.must("GET", "/api/v2/backup-jobs/nope", nil, 404)); code != "not_found" {
		t.Errorf("unknown backup job code %q", code)
	}
	if code := v2Code(t, a.must("POST", "/api/v2/backup-policies", map[string]any{"name": ""}, 400)); code != "invalid_request" {
		t.Errorf("invalid policy code %q", code)
	}
	if code := v2Code(t, a.must("GET", "/api/v2/backup-connections?limit=0", nil, 400)); code != "invalid_request" {
		t.Errorf("bad limit code %q", code)
	}
}

// Permissions of the v2 routes are those of their /api/v1 twins.
func TestAPIv2AdminPermissions(t *testing.T) {
	e := newCPEnv(t)
	a := e.admin()
	id := decode(t, a.must("POST", "/api/v2/backup-connections", storedConn("prod"), 201))["connection"].(map[string]any)["id"].(string)
	oper, viewer := e.roleClient(store.RoleOperator), e.roleClient(store.RoleViewer)
	for _, c := range []struct {
		who  string
		cl   *apiClient
		m, p string
		body any
		want int
	}{
		{"viewer", viewer, "GET", "/api/v2/backup-connections", nil, 200},
		{"viewer", viewer, "GET", "/api/v2/backup-jobs", nil, 200},
		{"viewer", viewer, "GET", "/api/v2/backup-keys", nil, 403},
		{"viewer", viewer, "GET", "/api/v2/backup-activity", nil, 403},
		{"viewer", viewer, "GET", "/api/v2/backup-notify-channels", nil, 403},
		{"viewer", viewer, "GET", "/api/v2/users", nil, 403},
		{"viewer", viewer, "GET", "/api/v2/settings", nil, 403},
		{"viewer", viewer, "GET", "/api/v2/tunnels", nil, 403},
		{"viewer", viewer, "POST", "/api/v2/backup-connections/" + id + "/test", nil, 403},
		{"operator", oper, "POST", "/api/v2/backup-connections/" + id + "/test", nil, 200},
		{"operator", oper, "POST", "/api/v2/backup-connections", storedConn("x"), 403},
		{"operator", oper, "DELETE", "/api/v2/backup-connections/" + id, nil, 403},
		{"operator", oper, "POST", "/api/v2/backup-restores", map[string]any{}, 403},
		{"operator", oper, "PUT", "/api/v2/users/u_viewer/role", map[string]any{"role": "admin"}, 403},
		{"operator", oper, "GET", "/api/v2/account", nil, 200},
	} {
		if code, out := c.cl.do(c.m, c.p, c.body); code != c.want {
			t.Errorf("%s %s %s = %d, want %d: %s", c.who, c.m, c.p, code, c.want, out)
		}
	}
	// Every phase 3 route carries the permission of the /api/v1 route it serves.
	for _, rt := range append(e.srv.v2AdminRoutes(), e.srv.v2BackupRoutes()...) {
		if rt.Perm == "" {
			t.Errorf("%s %s has no permission", rt.Method, rt.Path)
		}
		if isWrite(rt.Method) && rt.Perm == PermRead && !strings.HasPrefix(rt.Path, "/account/") {
			t.Errorf("write route %s %s open to viewers", rt.Method, rt.Path)
		}
	}
}

// Users over v2: create, list, role change, disable (tokens revoked), reset password, delete; the last
// admin is protected.
func TestAPIv2Users(t *testing.T) {
	e := newCPEnv(t)
	a := e.admin()
	created := decode(t, a.must("POST", "/api/v2/users", map[string]any{"username": "olga", "role": "operator", "password": "SecurePassword123!"}, 201))
	if created["user"] == nil {
		t.Fatalf("create: %v", created)
	}
	users := decode(t, a.must("GET", "/api/v2/users?limit=1", nil, 200))
	if items, _ := users["items"].([]any); len(items) != 1 || users["next_cursor"] == nil {
		t.Fatalf("users page: %v", users)
	}
	a.must("PUT", "/api/v2/users/olga/role", map[string]any{"role": "viewer"}, 200)
	if u, _, _ := e.srv.db.st.GetUser(context.Background(), "olga"); u.Role != store.RoleViewer {
		t.Fatalf("role after PUT: %v", u.Role)
	}
	reset := decode(t, a.must("POST", "/api/v2/users/olga/reset-password", map[string]any{}, 200))
	if pw, _ := reset["generated_password"].(string); pw == "" {
		t.Fatalf("reset without a password: %v", reset)
	}
	a.must("POST", "/api/v2/users/olga/disable", nil, 200)
	a.must("POST", "/api/v2/users/olga/enable", nil, 200)
	a.must("DELETE", "/api/v2/users/olga/tokens", nil, 200)
	a.must("DELETE", "/api/v2/users/olga", nil, 200)
	a.must("GET", "/api/v2/users/olga", nil, 404)
	// The only admin cannot demote itself.
	if code, out := a.do("PUT", "/api/v2/users/admin/role", map[string]any{"role": "viewer"}); code < 400 || v2Code(t, out) == "" {
		t.Fatalf("demote the last admin: %d %s", code, out)
	}
	if sess := decode(t, a.must("GET", "/api/v2/account/sessions", nil, 200)); sess["items"] == nil {
		t.Fatalf("sessions envelope: %v", sess)
	}
	if tun := decode(t, a.must("GET", "/api/v2/tunnels", nil, 200)); tun["items"] == nil {
		t.Fatalf("tunnels: %v", tun)
	}
	set := decode(t, a.must("GET", "/api/v2/settings", nil, 200))
	if set["settings"] == nil {
		t.Fatalf("settings: %v", set)
	}
	if code, out := a.do("PUT", "/api/v2/settings", map[string]any{"no_such_setting": 1}); code != http.StatusBadRequest {
		t.Fatalf("unknown setting: %d %s", code, out)
	}
}
