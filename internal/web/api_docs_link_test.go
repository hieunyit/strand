package web

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"strand/internal/web/store"
)

// The Swagger UI at /api/docs was reachable only by typing its URL (its one link sat inside a sentence of the
// account page). Every signed-in user, viewers included (the page needs only a session), finds it in the
// sidebar (and so in quick search, which indexes the sidebar), in the user menu, and as a button next to the
// API token form.
func TestAPIDocsLinkedFromConsole(t *testing.T) {
	e := newEnv(t, nil)
	h, _ := HashPassword("SecurePassword123!")
	if _, err := e.srv.db.st.CreateUser(context.Background(), store.User{Username: "vic", PasswordHash: h, Role: store.RoleViewer}); err != nil {
		t.Fatal(err)
	}
	viewer := e.client()
	e.do(viewer, "GET", "/login", "", nil)
	var lc string
	for _, ck := range viewer.Jar.Cookies(nil) {
		if ck.Name == loginCookie {
			lc = ck.Value
		}
	}
	if resp, body := e.do(viewer, "POST", "/api/v1/login", `{"username":"vic","password":"SecurePassword123!"}`,
		map[string]string{csrfHeader: lc, "Content-Type": "application/json"}); resp.StatusCode != 200 {
		t.Fatalf("viewer login: %d %s", resp.StatusCode, body)
	}
	admin, _ := e.loginOK()

	between := func(s, from, to string) string {
		i := strings.Index(s, from)
		if i < 0 {
			return ""
		}
		s = s[i:]
		if j := strings.Index(s, to); j >= 0 {
			return s[:j]
		}
		return s
	}
	for who, c := range map[string]*http.Client{"viewer": viewer, "admin": admin} {
		_, page := e.do(c, "GET", "/", "", nil)
		if nav := between(page, `<nav aria-label="Main"`, `</nav>`); !strings.Contains(nav, `href="/api/docs"`) {
			t.Errorf("%s: no API docs link in the sidebar", who)
		}
		if menu := between(page, `id="usermenu"`, `</details>`); !strings.Contains(menu, `href="/api/docs"`) {
			t.Errorf("%s: no API docs link in the user menu", who)
		}
		_, acct := e.do(c, "GET", "/account", "", nil)
		if form := between(acct, `action="/account/tokens/create"`, `</form>`); !strings.Contains(form, `href="/api/docs"`) ||
			!strings.Contains(form, `href="/api/v2/openapi.json"`) {
			t.Errorf("%s: no API docs / OpenAPI buttons next to the token form", who)
		}
		// The links lead somewhere this user may open.
		for _, p := range []string{"/api/docs", "/api/v2/openapi.json"} {
			if resp, _ := e.do(c, "GET", p, "", nil); resp.StatusCode != 200 {
				t.Errorf("%s: %s answered %d", who, p, resp.StatusCode)
			}
		}
	}
}
