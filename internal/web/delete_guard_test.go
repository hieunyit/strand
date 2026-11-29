package web

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Deleting a pipeline used to ignore the stop result and remove its config, pid file,
// socket, state and registry row while the process kept replicating (review P1).

func assertNotDeleted(t *testing.T, e *testEnv, code int, body any) {
	t.Helper()
	if code != 409 {
		t.Fatalf("delete answered %d, want 409: %v", code, body)
	}
	if e.srv.Registry().Get("orders") == nil {
		t.Fatal("orders left the registry although it was not stopped")
	}
	if _, err := os.Stat(filepath.Join(e.dir, "orders.yaml")); err != nil {
		t.Fatalf("orders.yaml removed although the pipeline was not stopped: %v", err)
	}
}

func TestDeleteRefusedWhenBackgroundStopFails(t *testing.T) {
	e := opsEnv(t, false, nil)
	c, csrf := e.loginOK()
	if err := os.WriteFile(filepath.Join(filepath.Dir(e.bin), "exitcode"), []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	code, body := e.act(c, csrf, "orders", ActDelete, map[string]string{"confirm_name": "orders"})
	assertNotDeleted(t, e, code, body)
}

func TestDeleteRefusedWhenSystemdStopFails(t *testing.T) {
	e := opsEnv(t, true, nil)
	e.cmd.setOut("systemctl ", "")
	e.cmd.setFail(map[string]int{"systemctl stop": 4})
	c, csrf := e.loginOK()
	code, body := e.act(c, csrf, "orders", ActDelete, map[string]string{"confirm_name": "orders"})
	assertNotDeleted(t, e, code, body)
}

// An invalid config cannot be stopped through `strand stop -c`; a sync process that still
// uses it must block the delete.
func TestDeleteRefusedWhenInvalidConfigPipelineStillRuns(t *testing.T) {
	e := opsEnv(t, false, nil)
	cfgPath := filepath.Join(e.dir, "orders.yaml")
	p := e.srv.Registry().Get("orders")
	if p == nil {
		t.Fatal("test setup: no orders pipeline")
	}
	// The registry marks a config it cannot load this way; runLifecycle then refuses to stop.
	p.CfgErr = "yaml: line 1: did not find expected node content"
	// A process that looks like `strand sync -c <cfg>` in /proc.
	proc := &exec.Cmd{Path: "/bin/sh", Args: []string{"strand", "-c", "sleep 30; :", "sync", "-c", cfgPath}}
	if err := proc.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = proc.Process.Kill(); _ = proc.Wait() })
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, ok := strandSyncUsingConfig(cfgPath); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("test setup: fake sync process not visible in /proc")
		}
		time.Sleep(20 * time.Millisecond)
	}
	c, csrf := e.loginOK()
	code, body := e.act(c, csrf, "orders", ActDelete, map[string]string{"confirm_name": "orders"})
	assertNotDeleted(t, e, code, body)

	_ = proc.Process.Kill()
	_ = proc.Wait()
	code, body = e.act(c, csrf, "orders", ActDelete, map[string]string{"confirm_name": "orders"})
	if code != 200 {
		t.Fatalf("delete of a stopped pipeline with an invalid config: %d %v", code, body)
	}
}
