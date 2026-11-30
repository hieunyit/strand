package web

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"strand/internal/web/store"
)

// v2Post sends a JSON body with the session CSRF header.
func (e *testEnv) v2Post(c *http.Client, csrf, path, body string) (*http.Response, string) {
	e.t.Helper()
	return e.do(c, "POST", "/api/v2"+path, body, map[string]string{csrfHeader: csrf, "Content-Type": "application/json"})
}

// v2JobDone waits for the job of a 202 answer and returns it.
func (e *testEnv) v2JobDone(resp *http.Response, body string) JobStatus {
	e.t.Helper()
	if resp.StatusCode != http.StatusAccepted {
		e.t.Fatalf("want 202 and a job: %d %s", resp.StatusCode, body)
	}
	var acc v2JobAccepted
	if err := json.Unmarshal([]byte(body), &acc); err != nil || acc.Job.ID == "" {
		e.t.Fatalf("202 body: %v %s", err, body)
	}
	if loc := resp.Header.Get("Location"); loc != "/api/v2/jobs/"+acc.Job.ID {
		e.t.Fatalf("Location %q for job %s", loc, acc.Job.ID)
	}
	var j JobStatus
	waitFor(e.t, "job "+acc.Job.ID, func() bool {
		got, ok := e.srv.jobRunner().Get(acc.Job.ID)
		j = got
		return ok && !got.Running
	})
	return j
}

// Admin-socket operations of v2 call the running pipeline with the same audit as the console; invalid input
// never reaches it.
func TestAPIv2OpsAdminSocket(t *testing.T) {
	e := opsEnv(t, false, nil)
	c, csrf := e.loginOK()
	for _, tc := range []struct{ path, body, call string }{
		{"/pipelines/orders/throttle", `{"source_iops":5000}`, "throttle src=5000 tgt=0 soft=true"},
		{"/pipelines/orders/snapshots", `{"tables":["app.extra","app.more"]}`, "snapshot_add app.extra"},
		{"/pipelines/orders/checkpoint/rewind", `{"to":"uuid-1234:1-50","confirm":"orders"}`, "rewind uuid-1234:1-50"},
	} {
		before := len(e.mock.Calls())
		resp, body := e.v2Post(c, csrf, tc.path, tc.body)
		if resp.StatusCode != 200 {
			t.Fatalf("%s: %d %s", tc.path, resp.StatusCode, body)
		}
		if got := e.mock.Calls()[before:]; len(got) == 0 || !strings.HasPrefix(got[0], tc.call) {
			t.Errorf("%s: socket calls %v, want first %q", tc.path, got, tc.call)
		}
	}
	// Both tables are added, in order.
	if calls := strings.Join(e.mock.Calls(), "|"); !strings.Contains(calls, "snapshot_add app.extra|snapshot_add app.more") {
		t.Errorf("socket calls %v", calls)
	}
	for _, a := range []string{ActThrottle, ActSnapshotAdd, ActRewind} {
		if al := e.auditFor(a); len(al) < 2 || al[0]["result"] != "started" || al[1]["result"] != "ok" {
			t.Errorf("%s audit: %v", a, al)
		}
	}
	before := len(e.mock.Calls())
	for _, tc := range []struct{ path, body, code string }{
		{"/pipelines/orders/throttle", `{"source_iops":0}`, "invalid_request"},
		{"/pipelines/orders/throttle", `{"source_iops":"5000"}`, "invalid_request"},
		{"/pipelines/orders/snapshots", `{"tables":["app.a,app.b"]}`, "invalid_request"},
		{"/pipelines/orders/snapshots", `{"tables":[]}`, "invalid_request"},
		{"/pipelines/orders/checkpoint/rewind", `{"to":"uuid-1234:1-50"}`, "invalid_request"},
		{"/pipelines/orders/checkpoint/rewind", `{"to":"x; rm -rf /","confirm":"orders"}`, "invalid_request"},
		{"/pipelines/nope/throttle", `{"source_iops":5}`, "pipeline_not_found"},
	} {
		resp, body := e.v2Post(c, csrf, tc.path, tc.body)
		if resp.StatusCode/100 != 4 || v2Code(t, body) != tc.code {
			t.Errorf("%s %s: %d %s, want %s", tc.path, tc.body, resp.StatusCode, body, tc.code)
		}
	}
	if got := e.mock.Calls()[before:]; len(got) != 0 {
		t.Fatalf("invalid input reached the pipeline: %v", got)
	}
}

// CLI operations start the same `strand` job as the console: 202, Location of the job, the exact argv.
func TestAPIv2OpsCLIJobs(t *testing.T) {
	e := opsEnv(t, false, nil)
	c, csrf := e.loginOK()
	e.setExit(0)
	cfg := e.srv.reg.Get("orders").ConfigPath
	exports := filepath.Join(e.srv.cfg.StateDir, "exports")
	for _, tc := range []struct{ path, body, want string }{
		{"/pipelines/orders/verify", `{"mode":"sample","table":"app.orders","rate":0.25}`, "verify -c " + cfg + " --mode sample --table=app.orders --rate=0.25"},
		{"/pipelines/orders/verify", `{"mode":"full","resume":true}`, "verify -c " + cfg + " --mode full --resume"},
		{"/pipelines/orders/plan", ``, "plan -c " + cfg},
		{"/pipelines/orders/export", `{}`, "export -c " + cfg + " --out " + filepath.Join(exports, "orders")},
		{"/pipelines/orders/schema/diff", `{"all":true}`, "schema diff -c " + cfg + " --all"},
		{"/pipelines/orders/schema/changes/42/approve", `{"dry_run":true}`, "schema approve 42 -c " + cfg + " --dry-run"},
		{"/pipelines/orders/schema/changes/42/approve", `{"confirm":"orders"}`, "schema approve 42 -c " + cfg},
		{"/pipelines/orders/schema/init/dry-run", ``, "schema init -c " + cfg + " --dry-run"},
		{"/pipelines/orders/objects/list", ``, "objects list -c " + cfg},
	} {
		resp, body := e.v2Post(c, csrf, tc.path, tc.body)
		e.v2JobDone(resp, body)
		if got := strings.Join(lastCallArgs(t, e), " "); got != tc.want {
			t.Errorf("%s %s ran %q, want %q", tc.path, tc.body, got, tc.want)
		}
	}
	n := len(e.fakeCalls())
	for _, tc := range []struct{ path, body string }{
		{"/pipelines/orders/verify", `{"mode":"bogus"}`},
		{"/pipelines/orders/verify", `{"mode":"delta","table":"app.orders"}`},
		{"/pipelines/orders/verify", `{"mode":"sample","table":"app.orders","rate":2}`},
		{"/pipelines/orders/export", `{"out":"/etc"}`},
		{"/pipelines/orders/schema/changes/42/approve", `{}`},
		{"/pipelines/orders/schema/changes/1;rm/approve", `{"dry_run":true}`},
		{"/pipelines/orders/objects/apply", `{"phase":"pre","confirm":"orders"}`}, // postgres target
	} {
		if resp, body := e.v2Post(c, csrf, tc.path, tc.body); resp.StatusCode != 400 {
			t.Errorf("%s %s: %d %s, want 400", tc.path, tc.body, resp.StatusCode, body)
		}
	}
	if len(e.fakeCalls()) != n {
		t.Fatalf("invalid input started strand: %v", e.fakeCalls()[n:])
	}
	// One job per pipeline: a second operation while one runs is a conflict.
	e.hold(true)
	resp, body := e.v2Post(c, csrf, "/pipelines/orders/plan", "")
	if resp.StatusCode != 202 {
		t.Fatalf("plan: %d %s", resp.StatusCode, body)
	}
	if resp, body := e.v2Post(c, csrf, "/pipelines/orders/schema/diff", "{}"); resp.StatusCode != 409 || v2Code(t, body) != "conflict" {
		t.Errorf("second job: %d %s", resp.StatusCode, body)
	}
	e.hold(false)
	e.v2JobDone(resp, body)
}

// Promote over v2: the DSNs go to the job environment only (not argv, job record, audit or the response),
// the workflow state is readable, and a forced rollback needs the name typed twice.
func TestAPIv2OpsPromote(t *testing.T) {
	e := opsEnv(t, false, nil)
	wizFake(t, e)
	e.sampleNow()
	c, csrf := e.loginOK()
	cfg := filepath.Join(e.dir, cfgOrders)
	dsns := `"target_dsn":"` + leakTarget + `","fence_dsn":"` + leakFence + `"`

	resp, body := e.v2Post(c, csrf, "/pipelines/orders/promote/plan", `{`+dsns+`,"catchup_timeout":"10m","app_role":"app_rw","schemas":"public,sales","peak_rate":1.5}`)
	j := e.v2JobDone(resp, body)
	want := []string{"promote", "-c", cfg, "--pipeline=orders", "--engine=pg", "--catchup-timeout=10m", "--peak-rate=1.5", "--app-role=app_rw", "--schemas=public,sales", "--dry-run"}
	got := e.fakeCalls()[0]
	if !reflect.DeepEqual(got.Args, want) || got.SecretEnv != leakTarget+"|"+leakFence {
		t.Fatalf("plan argv %v env %q\nwant %v", got.Args, got.SecretEnv, want)
	}
	for what, s := range map[string]string{"response": body, "job args": strings.Join(j.Args, " "), "audit": toJSON(e.auditFor(ActPromotePlan))} {
		if strings.Contains(s, "Leaky") {
			t.Errorf("%s holds a DSN password: %s", what, s)
		}
	}

	resp, body = e.do(c, "GET", "/api/v2/pipelines/orders/promote", "", nil)
	if st := v2JSON(t, body); resp.StatusCode != 200 || !stepIs(st, "ready") {
		t.Fatalf("promote state: %d %s", resp.StatusCode, body)
	}
	if resp, body := e.do(c, "GET", "/api/v2/pipelines/orders/repair", "", nil); resp.StatusCode != 200 || v2JSON(t, body)["kind"] != "repair" {
		t.Fatalf("repair state: %d %s", resp.StatusCode, body)
	}

	n := len(e.fakeCalls())
	for _, b := range []string{
		`{` + dsns + `}`,                                       // run without confirm
		`{` + dsns + `,"confirm":"wrong"}`,                     // wrong name
		`{"fence_dsn":"` + leakFence + `","confirm":"orders"}`, // no target
	} {
		if resp, body := e.v2Post(c, csrf, "/pipelines/orders/promote/run", b); resp.StatusCode != 400 || strings.Contains(body, "Leaky") {
			t.Errorf("promote run %s: %d %s", strings.ReplaceAll(b, "Leaky", "x"), resp.StatusCode, body)
		}
	}
	if resp, body := e.v2Post(c, csrf, "/pipelines/orders/promote/rollback", `{`+dsns+`,"confirm":"orders","force":true}`); resp.StatusCode != 400 {
		t.Errorf("forced rollback without confirm_again: %d %s", resp.StatusCode, body)
	}
	if resp, body := e.v2Post(c, csrf, "/pipelines/orders/promote/plan", `{`+dsns+`,"objects_post":true}`); resp.StatusCode != 400 {
		t.Errorf("objects_post on a postgres target: %d %s", resp.StatusCode, body)
	}
	if len(e.fakeCalls()) != n {
		t.Fatalf("refused promote input started strand: %v", e.fakeCalls()[n:])
	}

	resp, body = e.v2Post(c, csrf, "/pipelines/orders/promote/rollback", `{`+dsns+`,"confirm":"orders","app_role":"app_rw"}`)
	e.v2JobDone(resp, body)
	want = []string{"promote", "rollback", "-c", cfg, "--pipeline=orders", "--engine=pg", "--app-role=app_rw"}
	if got := e.fakeCalls()[n]; !reflect.DeepEqual(got.Args, want) || got.SecretEnv != leakTarget+"|"+leakFence {
		t.Fatalf("rollback argv %v env %q\nwant %v", got.Args, got.SecretEnv, want)
	}
}

// Route permissions follow the console: an operator token verifies and throttles; rewind, promote, schema
// approve and doctor are admin; a viewer runs nothing.
func TestAPIv2OpsPermissions(t *testing.T) {
	e := opsEnv(t, false, nil)
	ctx := context.Background()
	token := func(user string, role store.Role) map[string]string {
		h, _ := HashPassword("SecurePassword123!")
		u, err := e.srv.db.st.CreateUser(ctx, store.User{Username: user, PasswordHash: h, Role: role})
		if err != nil {
			t.Fatal(err)
		}
		_, secret, err := IssueToken(ctx, e.srv.db.st, u, "test", TokenRequest{Name: "t"}, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		return map[string]string{"Authorization": "Bearer " + secret, "Content-Type": "application/json"}
	}
	op, viewer := token("olga", store.RoleOperator), token("vic", store.RoleViewer)
	anon := e.client()
	for _, tc := range []struct {
		path, body string
		hdr        map[string]string
		want       int
	}{
		{"/pipelines/orders/throttle", `{"source_iops":10}`, op, 200},
		{"/pipelines/orders/snapshots", `{"tables":["app.x"]}`, op, 200},
		{"/pipelines/orders/throttle", `{"source_iops":10}`, viewer, 403},
		{"/pipelines/orders/verify", `{"mode":"full"}`, viewer, 403},
		{"/pipelines/orders/checkpoint/rewind", `{"to":"u:1","confirm":"orders"}`, op, 403},
		{"/pipelines/orders/promote/plan", `{"target_dsn":"x"}`, op, 403},
		{"/pipelines/orders/promote/rollback", `{"target_dsn":"x"}`, op, 403},
		{"/pipelines/orders/schema/changes/1/approve", `{"dry_run":true}`, op, 403},
		{"/pipelines/orders/doctor", ``, op, 403},
		{"/pipelines/orders/repair/begin", `{}`, op, 403},
	} {
		resp, body := e.do(anon, "POST", "/api/v2"+tc.path, tc.body, tc.hdr)
		if resp.StatusCode != tc.want {
			t.Errorf("%s as %v: %d %s, want %d", tc.path, tc.hdr["Authorization"][:12], resp.StatusCode, body, tc.want)
		}
	}
	resp, body := e.do(anon, "POST", "/api/v2/pipelines/orders/verify", `{"mode":"full"}`, op)
	if resp.StatusCode != 202 {
		t.Fatalf("operator verify: %d %s", resp.StatusCode, body)
	}
	e.v2JobDone(resp, body)
	if resp, body := e.do(anon, "GET", "/api/v2/pipelines/orders/promote", "", viewer); resp.StatusCode != 200 {
		t.Errorf("viewer reads the promote state: %d %s", resp.StatusCode, body)
	}
}

// Request fields carry their documentation into the OpenAPI document, and job operations document 202.
func TestAPIv2OpsOpenAPI(t *testing.T) {
	e := newEnv(t, nil)
	c, _ := e.loginOK()
	_, body := e.do(c, "GET", "/api/v2/openapi.json", "", nil)
	doc := v2JSON(t, body)
	schemas := doc["components"].(map[string]any)["schemas"].(map[string]any)
	prop := schemas["PromoteRequest"].(map[string]any)["properties"].(map[string]any)["target_dsn"].(map[string]any)
	if d, _ := prop["description"].(string); !strings.Contains(d, "never stored") {
		t.Errorf("target_dsn description: %v", prop)
	}
	verify := doc["paths"].(map[string]any)["/pipelines/{name}/verify"].(map[string]any)["post"].(map[string]any)
	if _, ok := verify["responses"].(map[string]any)["202"]; !ok {
		t.Errorf("verify does not document 202: %v", verify["responses"])
	}
	if d, _ := verify["description"].(string); !strings.Contains(d, "**operator**") {
		t.Errorf("verify role: %q", d)
	}
}
