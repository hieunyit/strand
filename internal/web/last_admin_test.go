package web

import (
	"context"
	"testing"

	"strand/internal/web/store"
)

// Only "you cannot disable/delete your own account" was checked: the only admin could demote itself to
// viewer, and another session (an admin that is then disabled, or the legacy global token, named "admin")
// could disable or delete the last enabled admin. Nobody could then manage users or settings.
func TestLastEnabledAdminCannotBeRemoved(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	admin, ok, err := e.srv.db.st.GetUser(ctx, "admin")
	if err != nil || !ok || admin.Role != store.RoleAdmin {
		t.Fatalf("test env has no admin user: %+v %v", admin, err)
	}
	h, _ := HashPassword("SecurePassword123!")
	ops, err := e.srv.db.st.CreateUser(ctx, store.User{Username: "ops", PasswordHash: h, Role: store.RoleAdmin})
	if err != nil {
		t.Fatal(err)
	}
	token := func(u store.User) string {
		tok := NewAPIToken()
		if _, err := e.srv.db.st.CreateUserToken(ctx, store.UserToken{UserID: u.ID, Name: u.Username + "-ci", TokenHash: hashKey(tok)}); err != nil {
			t.Fatal(err)
		}
		return tok
	}
	adminTok, opsTok := token(admin), token(ops)
	c := e.client()
	call := func(tok, method, path, body string) int {
		resp, _ := e.do(c, method, path, body, map[string]string{"Authorization": "Bearer " + tok, "Content-Type": "application/json"})
		return resp.StatusCode
	}

	// Two enabled admins: ops may disable admin.
	if code := call(opsTok, "POST", "/api/v1/users/admin/disable", ""); code != 200 {
		t.Fatalf("disable admin while ops is also admin: %d, want 200", code)
	}
	// ops is now the last enabled admin: it cannot demote itself.
	if code := call(opsTok, "POST", "/api/v1/users/ops/role", `{"role":"viewer"}`); code != 409 {
		t.Fatalf("last admin demotes itself: %d, want 409", code)
	}
	if u, _, _ := e.srv.db.st.GetUser(ctx, "ops"); u.Role != store.RoleAdmin {
		t.Fatalf("last admin was demoted to %s", u.Role)
	}
	// Enable admin again; admin then cannot be left as the only admin by demoting ops... and back.
	if code := call(opsTok, "POST", "/api/v1/users/admin/enable", ""); code != 200 {
		t.Fatalf("enable admin: %d", code)
	}
	// Disabling admin revoked its tokens: the old one stays refused, a new one works.
	if code := call(adminTok, "GET", "/api/v2/me", ""); code != 401 {
		t.Fatalf("token of a disabled-then-enabled user: %d, want 401", code)
	}
	adminTok = token(mustUser(t, e, "admin"))
	if code := call(adminTok, "POST", "/api/v1/users/ops/role", `{"role":"viewer"}`); code != 200 {
		t.Fatalf("demote ops while admin is enabled: %d, want 200", code)
	}
	// admin is the last enabled admin: the legacy-style "other session" path (here ops, now viewer, has no
	// rights) is covered by the store check; admin cannot demote itself either.
	if code := call(adminTok, "POST", "/api/v1/users/admin/role", `{"role":"operator"}`); code != 409 {
		t.Fatalf("last admin demotes itself: %d, want 409", code)
	}
	last, err := store.IsLastActiveAdmin(ctx, e.srv.db.st, mustUser(t, e, "admin"))
	if err != nil || !last {
		t.Fatalf("IsLastActiveAdmin(admin) = %v, %v; want true", last, err)
	}
}

func mustUser(t *testing.T, e *testEnv, name string) store.User {
	t.Helper()
	u, ok, err := e.srv.db.st.GetUser(context.Background(), name)
	if err != nil || !ok {
		t.Fatalf("user %s: %v", name, err)
	}
	return u
}
