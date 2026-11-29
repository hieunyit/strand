package web

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Saving credentials read the current .env and ignored a read error: with no old values, every masked
// (unchanged) secret was dropped from the rewritten file.
func TestEnvSaveStopsWhenCurrentFileUnreadable(t *testing.T) {
	e := opsEnv(t, false, nil)
	c, csrf := e.loginOK()
	envPath := filepath.Join(e.dir, "orders.env")
	const content = "export SRC_PW=\"original-secret\"\nthis line is not KEY=VALUE\n"
	e.writePipelineFile("orders", envPath, content, 0o600)
	req, _ := json.Marshal(map[string]any{"entries": map[string]string{"SRC_PW": maskStr, "OTHER_FLAG": "x"}})
	resp, out := e.do(c, "POST", "/api/v1/pipelines/orders/env", string(req),
		map[string]string{csrfHeader: csrf, "Content-Type": "application/json"})
	got, err := os.ReadFile(envPath)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode == 200 || !strings.Contains(string(got), "original-secret") {
		t.Fatalf("save with an unreadable .env: status %d %s; file now:\n%s", resp.StatusCode, out, got)
	}
}
