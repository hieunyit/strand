package web

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// Promote rollback from the console: a job runs `strand promote rollback` (DSNs through the environment);
// a refusal (exit 10) shows the tables the target took writes on and unlocks the forced rollback, which needs
// the pipeline name typed twice; success ends the wizard and offers Start when the pipeline is stopped.
func TestPromoteWizardRollback(t *testing.T) {
	e := opsEnv(t, false, nil)
	wizFake(t, e)
	e.sampleNow()
	c, csrf := e.loginOK()
	cfg := filepath.Join(e.dir, cfgOrders)
	base := []string{"promote", "rollback", "-c", cfg, "--pipeline=orders", "--engine=pg", "--app-role=app_rw", "--schemas=app"}
	ok := promoteBody(map[string]string{"confirm_name": "orders", "app_role": "app_rw", "schemas": "app"})

	// Input checks; force is not offered before a refusal.
	if code, _ := e.act(c, csrf, "orders", ActPromoteRollback, map[string]string{"confirm_name": "orders", "target_dsn": leakTarget, "target_password": "x"}); code != 400 {
		t.Errorf("rollback with a target DSN and a target password: %d", code)
	}
	if code, _ := e.act(c, csrf, "orders", ActPromoteRollback, promoteBody(nil)); code == 200 {
		t.Errorf("rollback without the typed name: %d", code)
	}
	force := map[string]string{"confirm_name2": "orders"}
	for k, v := range ok {
		force[k] = v
	}
	if code, _ := e.act(c, csrf, "orders", ActPromoteRollbackForce, force); code != 409 {
		t.Errorf("forced rollback before a refusal: %d", code)
	}
	if len(e.fakeCalls()) != 0 {
		t.Fatalf("ran with invalid input: %v", e.fakeCalls())
	}

	// Refused: exit 10 with the report line.
	e.setExit(10)
	e.setOut("Target writes since promote opened it:\n  - app.marker: 3 row(s)\n" +
		`STRAND_PROMOTE_ROLLBACK {"ok":false,"code":"promote_rollback_target_written","message":"the target took writes since promote opened it: app.marker (3 rows)","result":{"already_rolled_back":false,"target_was_open":true,"writes":{"tables":[{"table":"app.marker","rows":3}]},"forced":false}}` + "\n")
	if code, b := e.act(c, csrf, "orders", ActPromoteRollback, ok); code != 200 {
		t.Fatalf("rollback: %d %v", code, b)
	}
	j := e.lastJobDone("promote")
	if got := e.fakeCalls()[0]; !reflect.DeepEqual(got.Args, base) || got.SecretEnv != leakTarget+"|"+leakFence {
		t.Fatalf("rollback argv/env:\n%v %q\nwant\n%v", got.Args, got.SecretEnv, base)
	}
	if strings.Contains(strings.Join(j.Args, " "), "Leaky") {
		t.Errorf("job args leak: %v", j.Args)
	}
	v := e.wizState(c, "promote")
	if !stepIs(v, "rollback_refused") || v["can"].(map[string]any)[ActPromoteRollbackForce] != true {
		t.Fatalf("after refusal: %v / %v", v["state"], v["can"])
	}
	resp, page := e.do(c, "GET", "/pipelines/orders/promote", "", nil)
	if resp.StatusCode != 200 || !strings.Contains(page, "Rollback refused") || !strings.Contains(page, "app.marker") || !strings.Contains(page, "Force roll back...") || strings.Contains(page, "Leaky") {
		t.Fatalf("refusal page: %d (missing table / force button, or leaks)", resp.StatusCode)
	}

	// Forced: one retype is not enough.
	delete(force, "confirm_name2")
	if code, _ := e.act(c, csrf, "orders", ActPromoteRollbackForce, force); code != 400 {
		t.Errorf("forced rollback with one retype: %d", code)
	}
	force["confirm_name2"] = "orders"
	e.setExit(0)
	e.setOut("Promote of orders rolled back.\n" +
		`STRAND_PROMOTE_ROLLBACK {"ok":true,"result":{"already_rolled_back":false,"target_was_open":true,"writes":{"tables":[{"table":"app.marker","rows":3}]},"forced":true}}` + "\n")
	if code, b := e.act(c, csrf, "orders", ActPromoteRollbackForce, force); code != 200 {
		t.Fatalf("forced rollback: %d %v", code, b)
	}
	e.lastJobDone("promote")
	waitFor(t, "calls", func() bool { return len(e.fakeCalls()) >= 2 })
	calls := e.fakeCalls()
	if got := calls[len(calls)-1].Args; !reflect.DeepEqual(got, append(append([]string{}, base...), "--force")) {
		t.Fatalf("forced argv: %v", got)
	}
	v = e.wizState(c, "promote")
	if !stepIs(v, "rolled_back") || v["active"] == true {
		t.Fatalf("after forced rollback: %v", v["state"])
	}
	_, page = e.do(c, "GET", "/pipelines/orders/promote", "", nil)
	if !strings.Contains(page, "Promote rolled back") || !strings.Contains(page, "Forced.") || !strings.Contains(page, "app.marker") {
		t.Fatal("rolled-back page lacks the result")
	}
	for _, n := range []string{ActPromoteRollback, ActPromoteRollbackForce} {
		if !auditHas(e.auditFor(n), "started") {
			t.Errorf("audit %s: %v", n, e.auditFor(n))
		}
	}
	assertNoSecret(t, e, "LeakyTargetPw", "LeakyFencePw")
}
