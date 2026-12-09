package web

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"strand/internal/config"
)

const settingsYAML = `# my comment
version: 1
name: orders
source:
  kind: mysql
  host: 10.0.0.1
  port: 3306
  user: repl
  password_env: SRC_PW
  server_id: 47001
target:
  kind: mysql
  host: 10.0.0.2
  user: strand
  password_env: DST_PW
  database: strand
  commit_order: relaxed
tables:
  include: ["app.*"]
checkpoint:
  flush_every: 500ms   # advanced, not on the form
resources:
  spool: { path: %s }
observability:
  admin_socket: %s
`

// The Config tab showed (and edited) the pipeline's YAML. It is now a form: connection, tables, initial
// copy, speed and logging settings, each a field with its default, checked per field; the operator sees
// the changed settings, not a YAML diff. Settings the form does not cover, and comments, are kept.
func TestConfigTabSettingsForm(t *testing.T) {
	e := opsEnv(t, false, nil)
	c, csrf := e.loginOK()
	e.setExit(0)
	path := filepath.Join(e.dir, "orders.yaml")
	e.writePipelineFile("orders", path, fmt.Sprintf(settingsYAML, filepath.Join(e.dir, "spool"), e.sock), 0o640)

	_, page := e.do(c, "GET", "/pipelines/orders/config", "", nil)
	for _, want := range []string{"<legend>Source</legend>", "<legend>Target</legend>", "<legend>Tables</legend>", "<legend>Initial copy</legend>",
		"<legend>Logging</legend>", `data-tuning="source_host"`, `value="10.0.0.1"`, `data-tuning="auto_seed"`, `data-tuning="chunk_timeout"`,
		`data-tuning="include"`, "checkpoint.flush_every"} {
		if !strings.Contains(page, want) {
			t.Errorf("config tab lacks %s", want)
		}
	}
	for _, gone := range []string{"YAML configuration", `id="cfg-yaml-textarea"`, "admin_socket:"} {
		if strings.Contains(page, gone) {
			t.Errorf("config tab still shows %s", gone)
		}
	}

	post := func(body map[string]any) (int, string) {
		b, _ := json.Marshal(body)
		resp, out := e.do(c, "POST", "/api/v1/pipelines/orders/tuning", string(b), tuningHdr(csrf))
		return resp.StatusCode, out
	}
	// Errors are reported per field.
	code, out := post(map[string]any{"source_host": "bad host!", "include": "", "chunk_timeout": "2h"})
	var fe struct {
		Fields map[string]string `json:"fields"`
	}
	if code != 400 || json.Unmarshal([]byte(out), &fe) != nil || fe.Fields["source_host"] == "" || fe.Fields["include"] != "required" || fe.Fields["chunk_timeout"] == "" {
		t.Fatalf("invalid values: %d %s", code, out)
	}

	change := map[string]any{"source_host": "10.0.0.9", "include": "app.*, crm.*", "keyless": "full_row", "auto_seed": true,
		"chunk_timeout": "30s", "log_level": "debug", "target_database": "meta"}
	before, _ := os.ReadFile(path)
	change["dry_run"] = true
	code, out = post(change)
	var res struct {
		Changes []struct {
			Key     string `json:"key"`
			Section string `json:"section"`
			Label   string `json:"label"`
			Before  string `json:"before"`
			After   string `json:"after"`
		} `json:"changes"`
	}
	if code != 200 || json.Unmarshal([]byte(out), &res) != nil || len(res.Changes) != 7 {
		t.Fatalf("check changes: %d %s", code, out)
	}
	host := res.Changes[0]
	for _, ch := range res.Changes {
		if ch.Key == "source_host" {
			host = ch
		}
	}
	if host.Section != "Source" || host.Label != "Host" || host.Before != "10.0.0.1" || host.After != "10.0.0.9" {
		t.Errorf("source_host change = %+v", host)
	}
	if now, _ := os.ReadFile(path); string(now) != string(before) {
		t.Fatal("check changes wrote the file")
	}

	delete(change, "dry_run")
	if code, out = post(change); code != 200 {
		t.Fatalf("save: %d %s", code, out)
	}
	after, _ := os.ReadFile(path)
	s := string(after)
	for _, want := range []string{"# my comment", "flush_every: 500ms", "# advanced, not on the form", "host: 10.0.0.9", `include: ["app.*", "crm.*"]`,
		"keyless: full_row", "auto_seed: true", "chunk_timeout: 30s", "level: debug", "database: meta", "password_env: SRC_PW"} {
		if !strings.Contains(s, want) {
			t.Errorf("saved config lacks %q:\n%s", want, s)
		}
	}
	cfg, err := config.LoadBytesForPaths(after)
	if err != nil {
		t.Fatalf("saved config does not load: %v\n%s", err, s)
	}
	if cfg.Source.Host != "10.0.0.9" || len(cfg.Tables.Include) != 2 || !cfg.Bootstrap.AutoSeed || !cfg.Tables.KeylessOn() ||
		cfg.Observability.Log.Level != "debug" || cfg.Target.Database != "meta" {
		t.Errorf("saved config = %+v", cfg)
	}

	// A connection-string pipeline has no host fields: the form says where the connection is kept.
	other := strings.Replace(fmt.Sprintf(settingsYAML, filepath.Join(e.dir, "spool"), e.sock),
		"  host: 10.0.0.1\n  port: 3306\n  user: repl\n  password_env: SRC_PW\n", "  dsn_env: SRC_DSN\n", 1)
	e.writePipelineFile("orders", path, other, 0o640)
	_, page = e.do(c, "GET", "/pipelines/orders/config", "", nil)
	if strings.Contains(page, `data-tuning="source_host"`) || !strings.Contains(page, "connection string is kept encrypted in Pipeline credentials") {
		t.Error("a dsn source still shows host fields, or no note")
	}
	if code, out := post(map[string]any{"source_host": "10.0.0.9"}); code != 400 {
		t.Errorf("host on a dsn source: %d %s", code, out)
	}
}
