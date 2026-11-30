package web

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"strand/internal/web/store"
)

// seedFake: a fake strand that logs argv and the seed DSN environment.
func seedFake(t *testing.T, e *testEnv) {
	t.Helper()
	script := `#!/bin/sh
d=$(dirname "$0")
{ echo CALL; for a in "$@"; do echo "$a"; done; echo "ENV=$STRAND_TEST_VAR"; echo "SECRETENV=$STRAND_SEED_SOURCE_DSN|$STRAND_SEED_TARGET_DSN"; } >> "$d/calls.log"
echo "seed plan OK"
`
	if err := os.WriteFile(e.bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
}

// Seed over v2: plan and the print-only steps run as jobs, DSNs reach the job environment only, invalid input
// never starts strand, and the restore itself is not offered.
func TestAPIv2Seed(t *testing.T) {
	e := opsEnv(t, false, nil)
	seedFake(t, e)
	c, csrf := e.loginOK()
	manifest := filepath.Join(e.srv.cfg.StateDir, "seed", "orders", "seed.json")

	resp, body := e.do(c, "GET", "/api/v2/pipelines/orders/seed", "", nil)
	if resp.StatusCode != 404 || v2Code(t, body) != "seed_plan_not_found" {
		t.Fatalf("seed manifest before a plan: %d %s", resp.StatusCode, body)
	}
	if resp, body := e.v2Post(c, csrf, "/pipelines/orders/seed/steps", ""); resp.StatusCode != 404 {
		t.Fatalf("steps before a plan: %d %s", resp.StatusCode, body)
	}

	resp, body = e.v2Post(c, csrf, "/pipelines/orders/seed/plan", `{"type":"xtrabackup","backup":"/backups/full-1","source_dsn":"`+leakFence+`","target_dsn":"`+leakTarget+`","tables":["app.orders","app.items"],"source_arch":"x86_64"}`)
	j := e.v2JobDone(resp, body)
	want := []string{"seed", "plan", "--type=xtrabackup", "--backup=/backups/full-1", "--out=" + manifest, "--source-arch=x86_64", "--tables=app.orders,app.items"}
	got := e.fakeCalls()[0]
	if !reflect.DeepEqual(got.Args, want) || got.SecretEnv != leakFence+"|"+leakTarget {
		t.Fatalf("seed plan argv %v env %q\nwant %v", got.Args, got.SecretEnv, want)
	}
	for what, s := range map[string]string{"response": body, "job args": strings.Join(j.Args, " "), "audit": toJSON(e.auditFor(ActSeedCheck))} {
		if strings.Contains(s, "Leaky") {
			t.Errorf("%s holds a DSN password: %s", what, s)
		}
	}
	if st, err := os.Stat(filepath.Dir(manifest)); err != nil || st.Mode().Perm() != 0o700 {
		t.Fatalf("seed directory: %v %v", st, err)
	}

	n := len(e.fakeCalls())
	for _, b := range []string{
		`{"type":"pgbackrest","backup":"/b"}`,                      // PostgreSQL type, MySQL source
		`{"type":"xtrabackup"}`,                                    // no backup
		`{"type":"xtrabackup","backup":"--restore-cmd=sh"}`,        // flag smuggling
		`{"type":"xtrabackup","backup":"/b","slot":"s"}`,           // PostgreSQL-only option
		`{"type":"xtrabackup","backup":"/b","tables":["a.b,c.d"]}`, // comma inside a table
		`{"type":"xtrabackup","backup":"/b","source_arch":"x; rm"}`,
		`{"type":"xtrabackup","backup":"/b","restore_cmd":"sh"}`, // unknown field
	} {
		if resp, body := e.v2Post(c, csrf, "/pipelines/orders/seed/plan", b); resp.StatusCode != 400 {
			t.Errorf("seed plan %s: %d %s, want 400", b, resp.StatusCode, body)
		}
	}
	if len(e.fakeCalls()) != n {
		t.Fatalf("invalid seed input started strand: %v", e.fakeCalls()[n:])
	}

	// The fake does not write the manifest: write one as `strand seed plan` would.
	if err := os.WriteFile(manifest, []byte(`{"version":1,"engine":"mysql","kind":"xtrabackup","start_position":{"gtid_set":"u:1-5"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	resp, body = e.do(c, "GET", "/api/v2/pipelines/orders/seed", "", nil)
	if m := v2JSON(t, body); resp.StatusCode != 200 || m["manifest"].(map[string]any)["kind"] != "xtrabackup" {
		t.Fatalf("seed manifest: %d %s", resp.StatusCode, body)
	}
	resp, body = e.v2Post(c, csrf, "/pipelines/orders/seed/steps", "")
	e.v2JobDone(resp, body)
	if got := strings.Join(lastCallArgs(t, e), " "); got != "seed apply --manifest="+manifest+" --print-only" {
		t.Fatalf("seed steps ran %q", got)
	}
	// No route restores: apply is a CLI task.
	for _, rt := range e.srv.v2Routes() {
		if strings.Contains(rt.Path, "seed") && strings.Contains(rt.Path, "apply") {
			t.Errorf("route %s %s offers the restore", rt.Method, rt.Path)
		}
	}

	// Admin only.
	h, _ := HashPassword("SecurePassword123!")
	u, err := e.srv.db.st.CreateUser(context.Background(), store.User{Username: "olga", PasswordHash: h, Role: store.RoleOperator})
	if err != nil {
		t.Fatal(err)
	}
	_, secret, err := IssueToken(context.Background(), e.srv.db.st, u, "test", TokenRequest{Name: "t"}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if resp, body := e.do(e.client(), "POST", "/api/v2/pipelines/orders/seed/plan", `{"type":"xtrabackup","backup":"/b"}`,
		map[string]string{"Authorization": "Bearer " + secret, "Content-Type": "application/json"}); resp.StatusCode != 403 {
		t.Errorf("operator seed plan: %d %s", resp.StatusCode, body)
	}
}

// /api/v1 answers carry the RFC 9745 deprecation headers pointing at v2; v2 answers do not.
func TestAPIv1DeprecationHeaders(t *testing.T) {
	e := newEnv(t, nil)
	c, _ := e.loginOK()
	resp, _ := e.do(c, "GET", "/api/v1/pipelines", "", nil)
	if got := resp.Header.Get("Deprecation"); got != "@1795996800" {
		t.Errorf("Deprecation header %q", got)
	}
	links := strings.Join(resp.Header.Values("Link"), ", ")
	if !strings.Contains(links, `</api/v2/openapi.json>; rel="successor-version"`) || !strings.Contains(links, `rel="deprecation"`) {
		t.Errorf("Link headers %q", links)
	}
	// Errors too (a client sees the notice even when its call fails).
	if resp, _ := e.do(e.client(), "GET", "/api/v1/pipelines", "", nil); resp.Header.Get("Deprecation") == "" {
		t.Errorf("unauthenticated v1 answer without Deprecation")
	}
	for _, p := range []string{"/api/v2/pipelines", "/pipelines"} {
		if resp, _ := e.do(c, "GET", p, "", nil); resp.Header.Get("Deprecation") != "" {
			t.Errorf("%s carries Deprecation", p)
		}
	}
}
