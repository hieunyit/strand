package web

import (
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// The promote wizard used to ask for two full DSNs although the pipeline's configuration already names both
// servers. It now reuses the configured connections (--target-from-config / --fence-from-config) and asks
// only for the privileged accounts, which reach the job through its environment: never argv, the job record,
// the audit log or the page. A full DSN stays available for another server.
func TestPromoteWizardUsesPipelineConnection(t *testing.T) {
	e := opsEnv(t, false, nil)
	wizFake(t, e)
	e.sampleNow()
	c, csrf := e.loginOK()
	cfg := filepath.Join(e.dir, cfgOrders)

	// The page shows where each side leads, without the configured passwords, and asks for accounts.
	resp, page := e.do(c, "GET", "/pipelines/orders/promote", "", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("promote page: %d", resp.StatusCode)
	}
	for _, want := range []string{"strand@10.0.0.2:5432/app", "strand@10.0.0.1:3306/app", `name="target_user"`, `name="target_password"`, `name="fence_user"`, `name="fence_password"`} {
		if !strings.Contains(page, want) {
			t.Errorf("promote page lacks %q", want)
		}
	}
	for _, leak := range []string{"SuperSecretSrc", "tgtSecretPw", "process list"} {
		if strings.Contains(page, leak) {
			t.Errorf("promote page shows %q", leak)
		}
	}

	accounts := map[string]string{"target_user": "strand_admin", "target_password": "LeakyAdminPw",
		"fence_user": "fence_admin", "fence_password": "LeakyFenceAdminPw"}
	body := map[string]string{"app_role": "app_rw"}
	for k, v := range accounts {
		body[k] = v
	}
	e.setOut("privilege check: OK\nPlan promote (dry-run): OK\n")
	if code, b := e.act(c, csrf, "orders", ActPromotePlan, body); code != 200 {
		t.Fatalf("plan with accounts: %d %v", code, b)
	}
	j := e.lastJobDone("promote")
	want := []string{"promote", "-c", cfg, "--pipeline=orders", "--engine=pg", "--target-from-config", "--fence-from-config", "--app-role=app_rw", "--dry-run"}
	got := e.fakeCalls()[0]
	if !reflect.DeepEqual(got.Args, want) {
		t.Fatalf("plan argv:\n%v\nwant\n%v", got.Args, want)
	}
	if got.SecretEnv != "|" || got.SecretAcct != "strand_admin|LeakyAdminPw|fence_admin|LeakyFenceAdminPw" {
		t.Fatalf("plan env: dsn %q accounts %q", got.SecretEnv, got.SecretAcct)
	}
	if strings.Contains(strings.Join(j.Args, " "), "Leaky") {
		t.Errorf("job args leak: %v", j.Args)
	}
	for _, l := range e.auditFor(ActPromotePlan) {
		if s := fmt.Sprint(l["args"]); strings.Contains(s, "Leaky") || !strings.Contains(s, "target_password=<hidden>") || !strings.Contains(s, "fence_password=<hidden>") {
			t.Errorf("plan audit args: %v", s)
		}
	}

	// Nothing typed: the pipeline's own accounts on both sides.
	if code, b := e.act(c, csrf, "orders", ActPromotePlan, map[string]string{}); code != 200 {
		t.Fatalf("plan with the pipeline's accounts: %d %v", code, b)
	}
	e.lastJobDone("promote")
	got = e.fakeCalls()[1]
	if want := []string{"promote", "-c", cfg, "--pipeline=orders", "--engine=pg", "--target-from-config", "--fence-from-config", "--dry-run"}; !reflect.DeepEqual(got.Args, want) || got.SecretAcct != "|||" {
		t.Fatalf("plan argv %v accounts %q\nwant %v", got.Args, got.SecretAcct, want)
	}

	// Rollback reaches the same servers the same way.
	rb := map[string]string{"confirm_name": "orders"}
	for k, v := range accounts {
		rb[k] = v
	}
	e.setOut(`STRAND_PROMOTE_ROLLBACK {"ok":true,"result":{"already_rolled_back":false,"target_was_open":false,"writes":{},"forced":false}}` + "\n")
	if code, b := e.act(c, csrf, "orders", ActPromoteRollback, rb); code != 200 {
		t.Fatalf("rollback with accounts: %d %v", code, b)
	}
	e.lastJobDone("promote")
	got = e.fakeCalls()[2]
	if want := []string{"promote", "rollback", "-c", cfg, "--pipeline=orders", "--engine=pg", "--target-from-config", "--fence-from-config"}; !reflect.DeepEqual(got.Args, want) ||
		got.SecretAcct != "strand_admin|LeakyAdminPw|fence_admin|LeakyFenceAdminPw" {
		t.Fatalf("rollback argv %v accounts %q\nwant %v", got.Args, got.SecretAcct, want)
	}
	for _, l := range e.auditFor(ActPromoteRollback) {
		if s := fmt.Sprint(l["args"]); strings.Contains(s, "Leaky") {
			t.Errorf("rollback audit args: %v", s)
		}
	}
}
