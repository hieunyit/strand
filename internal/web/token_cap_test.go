package web

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"strand/internal/web/store"
)

// A token capped below its user's role could create a token without a role, stored as "the user's full
// role", and so get every right of the user (an admin's read-only dashboard token became an admin token).
// A token created without a role now gets the role of the session that created it.
func TestCappedTokenCannotMintUncappedToken(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	h, _ := HashPassword("SecurePassword123!")
	u, err := e.srv.db.st.CreateUser(ctx, store.User{Username: "boss", PasswordHash: h, Role: store.RoleAdmin})
	if err != nil {
		t.Fatal(err)
	}
	_, capped, err := IssueToken(ctx, e.srv.db.st, u, "boss", TokenRequest{Name: "dashboard", Role: store.RoleViewer}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	bearer := func(tok string) map[string]string {
		return map[string]string{"Authorization": "Bearer " + tok, "Content-Type": "application/json"}
	}
	if resp, _ := e.do(e.client(), "GET", "/api/v2/users", "", bearer(capped)); resp.StatusCode != 403 {
		t.Fatalf("viewer-capped token lists users: %d", resp.StatusCode)
	}
	for _, path := range []string{"/api/v1/account/tokens", "/api/v2/account/tokens"} {
		resp, body := e.do(e.client(), "POST", path, `{"name":"x"}`, bearer(capped))
		if resp.StatusCode != 201 && resp.StatusCode != 200 {
			continue // refusing is fine too
		}
		var created struct {
			Secret   string `json:"secret"`       // v2
			SecretV1 string `json:"secret_token"` // v1
		}
		_ = json.Unmarshal([]byte(body), &created)
		secret := created.Secret + created.SecretV1
		if secret == "" {
			t.Fatalf("%s: no secret in %s", path, body)
		}
		if resp, _ := e.do(e.client(), "GET", "/api/v2/users", "", bearer(secret)); resp.StatusCode != 403 {
			t.Errorf("%s: token minted by a viewer-capped token lists users: %d", path, resp.StatusCode)
		}
	}
}
