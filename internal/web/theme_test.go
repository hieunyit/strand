package web

import (
	"context"
	"net/url"
	"os"
	"strings"
	"testing"

	"strand/internal/web/store"
)

// The colour theme was kept only in the browser (localStorage): another browser or machine showed the
// default, and nothing could be set through the API. It is now stored on the account, rendered by the
// server before first paint, and settable from the Account page, the top-bar toggle and /api/v2.
func TestThemeIsSavedPerAccount(t *testing.T) {
	e := newEnv(t, nil)
	c, csrf := e.loginOK()
	jsonHdr := map[string]string{"Content-Type": "application/json", csrfHeader: csrf}

	_, page := e.do(c, "GET", "/", "", nil)
	if !strings.Contains(page, `data-theme-pref="auto"`) || strings.Contains(page, `data-theme="`) {
		t.Fatalf("new account: want auto (no forced theme); html tag: %s", htmlTag(page))
	}

	resp, body := e.do(c, "PUT", "/api/v2/account/preferences", `{"theme":"dark"}`, jsonHdr)
	if resp.StatusCode != 200 || v2JSON(t, body)["theme"] != "dark" {
		t.Fatalf("PUT theme dark: %d %s", resp.StatusCode, body)
	}
	// Another browser (new session) gets the dark theme from the server.
	c2, _ := e.loginOK()
	_, page = e.do(c2, "GET", "/", "", nil)
	if !strings.Contains(page, `data-theme-pref="dark" data-theme="dark"`) || !strings.Contains(page, `<span class="tlabel">Dark</span>`) {
		t.Fatalf("second session: want dark; html tag: %s", htmlTag(page))
	}
	resp, body = e.do(c2, "GET", "/api/v2/account/preferences", "", nil)
	if prefs := v2JSON(t, body); resp.StatusCode != 200 || prefs["theme"] != "dark" || prefs["language"] == "" {
		t.Fatalf("GET preferences: %d %s", resp.StatusCode, body)
	}

	// Account page form.
	_, page = e.do(c, "GET", "/account", "", nil)
	if !strings.Contains(page, `<option value="dark" selected>`) {
		t.Fatal("account page does not show the saved theme")
	}
	form := url.Values{"csrf": {csrf}, "language": {"en"}, "theme": {"light"}}.Encode()
	resp, _ = e.do(c, "POST", "/account/preferences", form, map[string]string{"Content-Type": "application/x-www-form-urlencoded"})
	if resp.StatusCode != 302 {
		t.Fatalf("preferences form: %d", resp.StatusCode)
	}
	_, page = e.do(c, "GET", "/", "", nil)
	if !strings.Contains(page, `data-theme="light"`) {
		t.Fatalf("after form: want light; html tag: %s", htmlTag(page))
	}

	// Validation and CSRF.
	if resp, body := e.do(c, "PUT", "/api/v2/account/preferences", `{"theme":"purple"}`, jsonHdr); resp.StatusCode != 400 || v2Code(t, body) != "invalid_request" {
		t.Fatalf("bad theme: %d %s", resp.StatusCode, body)
	}
	bad := url.Values{"csrf": {csrf}, "language": {"en"}, "theme": {"purple"}}.Encode()
	if resp, _ := e.do(c, "POST", "/account/preferences", bad, map[string]string{"Content-Type": "application/x-www-form-urlencoded"}); resp.StatusCode != 400 {
		t.Fatalf("bad theme form: %d", resp.StatusCode)
	}
	if resp, _ := e.do(c, "PUT", "/api/v2/account/preferences", `{"theme":"dark"}`, map[string]string{"Content-Type": "application/json"}); resp.StatusCode != 403 {
		t.Fatalf("PUT without CSRF: %d", resp.StatusCode)
	}

	// Per account: another user keeps auto.
	ctx := context.Background()
	h, _ := HashPassword("SecurePassword123!")
	vic, err := e.srv.db.st.CreateUser(ctx, store.User{Username: "vic", PasswordHash: h, Role: store.RoleViewer})
	if err != nil {
		t.Fatal(err)
	}
	if got, _, _ := e.srv.db.st.GetUserByID(ctx, vic.ID); got.Theme != store.ThemeAuto {
		t.Fatalf("other user theme = %q", got.Theme)
	}
	if audit, _ := os.ReadFile(e.srv.audit.Path()); !strings.Contains(string(audit), `"theme":"light"`) {
		t.Fatal("theme change not audited")
	}
}

func htmlTag(page string) string {
	if i := strings.Index(page, "<html"); i >= 0 {
		if j := strings.Index(page[i:], ">"); j >= 0 {
			return page[i : i+j+1]
		}
	}
	return "(no html tag)"
}
