package web

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"strand/internal/config"
	"strand/internal/sshprofile"
	"strand/internal/web/store"
)

// When the Config tab became a form, settings that the YAML editor could change were left to the CLI:
// table renames, the per-table initial copy, the SSH tunnel of a side, the delta verification, a MongoDB
// pipeline's databases, downloading the YAML and going back to an earlier version. They are on the form
// again; a per_table entry keeps its seed settings and the YAML is never shown on the page.
func TestSettingsFormAdvancedFields(t *testing.T) {
	e := opsEnv(t, false, nil)
	c, csrf := e.loginOK()
	e.setExit(0)
	if err := sshprofile.Save(context.Background(), e.srv.db.st, []sshprofile.Profile{{ID: "bastion-1", Host: "bastion.example.com", User: "jump", Port: 22}}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(e.dir, "orders.yaml")
	yml := strings.Replace(fmt.Sprintf(settingsYAML, filepath.Join(e.dir, "spool"), e.sock), "tables:\n",
		"bootstrap:\n  per_table:\n    \"app.big\":\n      mode: seed\n      seed: { type: mydumper, uri: \"s3://bucket/big\" }   # keep seed\n"+
			"tables:\n  rename:\n    \"app.orders\": \"sales.orders\"   # renamed\n", 1)
	e.writePipelineFile("orders", path, yml, 0o640)

	_, page := e.do(c, "GET", "/pipelines/orders/config", "", nil)
	for _, want := range []string{`data-tuning="rename"`, "app.orders = sales.orders", `data-tuning="per_table"`, "app.big = seed",
		`data-tuning="source_ssh_tunnel"`, `<option value="bastion-1">bastion-1 (`, `data-tuning="verify_delta"`, `data-tuning="post_seed_window"`,
		"<legend>Verification</legend>", `href="/pipelines/orders/config.yaml"`, "Previous versions"} {
		if !strings.Contains(page, want) {
			t.Errorf("config tab lacks %s", want)
		}
	}
	for _, gone := range []string{"tables.rename", "bootstrap.per_table", "s3://bucket/big"} {
		if strings.Contains(page, gone) {
			t.Errorf("config tab shows %s", gone)
		}
	}
	post := func(body map[string]any) (int, string) {
		b, _ := json.Marshal(body)
		resp, out := e.do(c, "POST", "/api/v1/pipelines/orders/tuning", string(b), tuningHdr(csrf))
		return resp.StatusCode, out
	}
	if code, out := post(map[string]any{"rename": "app.orders = sales.orders\napp.items = sales.items",
		"per_table": "app.big = logical\napp.small = seed", "source_ssh_tunnel": "bastion-1", "verify_delta": "on", "post_seed_window": "45m"}); code != 200 {
		t.Fatalf("save: %d %s", code, out)
	}
	after, _ := os.ReadFile(path)
	for _, want := range []string{`"app.orders": "sales.orders"`, "# renamed", `"app.items": "sales.items"`, "mode: logical", "type: mydumper",
		`uri: "s3://bucket/big"`, `"app.small":`, "mode: seed", "ssh_tunnel:\n    profile: bastion-1", "delta: \"on\"", "post_seed_window: 45m", "flush_every: 500ms"} {
		if !strings.Contains(string(after), want) {
			t.Errorf("saved config lacks %q:\n%s", want, after)
		}
	}
	if cfg, err := config.LoadBytesForPaths(after); err != nil {
		t.Fatalf("saved config does not load: %v\n%s", err, after)
	} else if cfg.Tables.Rename["app.items"] != "sales.items" || cfg.Bootstrap.PerTable["app.big"].Mode != "logical" ||
		cfg.Bootstrap.PerTable["app.big"].Seed == nil || cfg.Source.SSHTunnel == nil || cfg.Source.SSHTunnel.Profile != "bastion-1" ||
		cfg.Verify.Delta != "on" || cfg.Verify.PostSeedWindow != "45m" {
		t.Errorf("saved config = %+v", cfg)
	}
	for field, bad := range map[string]string{"rename": "app.* = sales.orders", "per_table": "app.big = clone", "source_ssh_tunnel": "nosuch",
		"post_seed_window": "10s"} {
		b, _ := json.Marshal(map[string]any{field: bad})
		resp, out := e.do(c, "POST", "/api/v1/pipelines/orders/tuning", string(b), tuningHdr(csrf))
		var fe struct {
			Fields map[string]string `json:"fields"`
		}
		if resp.StatusCode != 400 || json.Unmarshal([]byte(out), &fe) != nil || fe.Fields[field] == "" {
			t.Errorf("%s=%q: %d %s", field, bad, resp.StatusCode, out)
		}
	}
	// Removing the tunnel and the renames.
	if code, out := post(map[string]any{"rename": "", "source_ssh_tunnel": ""}); code != 200 {
		t.Fatalf("clear: %d %s", code, out)
	}
	cleared, _ := os.ReadFile(path)
	if strings.Contains(string(cleared), "rename") || strings.Contains(string(cleared), "ssh_tunnel") {
		t.Errorf("cleared config:\n%s", cleared)
	}

	// Previous versions: one per save, newest first; Compare lists the settings, Restore brings the file back.
	var vs struct {
		Versions []struct {
			ID string `json:"id"`
		} `json:"versions"`
	}
	resp, raw := e.do(c, "GET", "/api/v1/pipelines/orders/config/versions", "", nil)
	if resp.StatusCode != 200 || json.Unmarshal([]byte(raw), &vs) != nil || len(vs.Versions) == 0 {
		t.Fatalf("versions: %d %s", resp.StatusCode, raw)
	}
	var first struct{ ID string }
	for _, v := range vs.Versions {
		b, _ := os.ReadFile(path + ".bak." + v.ID)
		if string(b) == yml {
			first.ID = v.ID
		}
	}
	if first.ID == "" {
		t.Fatalf("no previous version holds the original file: %+v", vs.Versions)
	}
	restore := func(id string, body map[string]any) (int, map[string]any) {
		b, _ := json.Marshal(body)
		resp, out := e.do(c, "POST", "/api/v1/pipelines/orders/config/versions/"+id+"/restore", string(b), tuningHdr(csrf))
		var m map[string]any
		_ = json.Unmarshal([]byte(out), &m)
		return resp.StatusCode, m
	}
	code, m := restore(first.ID, map[string]any{"dry_run": true})
	if code != 200 || !strings.Contains(fmt.Sprint(m["changes"]), "app.orders = sales.orders") {
		t.Fatalf("compare: %d %v", code, m)
	}
	if now, _ := os.ReadFile(path); string(now) != string(cleared) {
		t.Fatal("compare wrote the file")
	}
	if code, m := restore(first.ID, map[string]any{"base_revision": "0000000000000000"}); code != 409 {
		t.Errorf("stale restore: %d %v", code, m)
	}
	if code, m := restore("..%2F..%2Fetc%2Fpasswd", map[string]any{}); code != 400 && code != 404 {
		t.Errorf("bad id: %d %v", code, m)
	}
	if code, m := restore(first.ID, map[string]any{}); code != 200 {
		t.Fatalf("restore: %d %v", code, m)
	}
	if now, _ := os.ReadFile(path); string(now) != yml {
		t.Errorf("restored config:\n%s", now)
	}
	if len(e.auditFor("config.restore")) == 0 {
		t.Error("no config.restore audit row")
	}
	// A viewer reads the form but cannot list or restore versions.
	h, _ := HashPassword("SecurePassword123!")
	u, err := e.srv.db.st.CreateUser(context.Background(), store.User{Username: "viewer1", PasswordHash: h, Role: store.RoleViewer})
	if err != nil {
		t.Fatal(err)
	}
	_, secret, err := IssueToken(context.Background(), e.srv.db.st, u, "test", TokenRequest{Name: "v"}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	bearer := map[string]string{"Authorization": "Bearer " + secret, "Content-Type": "application/json"}
	if resp, _ := e.do(e.client(), "GET", "/api/v1/pipelines/orders/config/versions", "", bearer); resp.StatusCode != 403 {
		t.Errorf("viewer lists versions: %d", resp.StatusCode)
	}
	if resp, _ := e.do(e.client(), "POST", "/api/v1/pipelines/orders/config/versions/"+first.ID+"/restore", `{}`, bearer); resp.StatusCode != 403 {
		t.Errorf("viewer restores: %d", resp.StatusCode)
	}
	if resp, _ := e.do(e.client(), "GET", "/pipelines/orders/config.yaml", "", bearer); resp.StatusCode != 403 {
		t.Errorf("viewer downloads the config file: %d", resp.StatusCode)
	}
	// Saved SSH hosts are on the admin-only Tunnels page: a viewer's form does not list them.
	if resp, body := e.do(e.client(), "GET", "/api/v1/pipelines/orders/tuning", "", bearer); resp.StatusCode != 200 || strings.Contains(body, "bastion.example.com") {
		t.Errorf("viewer tuning view: %d lists saved SSH hosts: %v", resp.StatusCode, strings.Contains(body, "bastion.example.com"))
	}
	// A per_table entry that is an alias of another is not rewritten (its seed settings would be lost).
	aliased := strings.Replace(yml, "    \"app.big\":\n      mode: seed\n", "    \"app.big\": &s\n      mode: seed\n", 1)
	aliased = strings.Replace(aliased, "tables:\n", "", 1)
	aliased = strings.Replace(aliased, "   # keep seed\n", "   # keep seed\n    \"app.copy\": *s\ntables:\n", 1)
	e.writePipelineFile("orders", path, aliased, 0o640)
	if code, out := post(map[string]any{"per_table": "app.big = logical\napp.copy = seed"}); code != 400 || !strings.Contains(out, "alias") {
		t.Errorf("per_table with an alias: %d %s", code, out)
	}
}

// A MongoDB pipeline's databases: one source database is written as database, several as databases; the
// target database per source database is a mapping.
func TestSettingsFormMongoDatabases(t *testing.T) {
	e := opsEnv(t, false, nil)
	c, csrf := e.loginOK()
	e.setExit(0)
	path := filepath.Join(e.dir, "orders.yaml")
	yml := fmt.Sprintf(`version: 1
name: orders
source:
  kind: mongodb
  uri_env: SRC_URI
  database: app
target:
  kind: mongodb
  uri_env: DST_URI
tables:
  include: ["app.*"]
resources:
  spool: { path: %s }
observability:
  admin_socket: %s
`, filepath.Join(e.dir, "spool"), e.sock)
	e.writePipelineFile("orders", path, yml, 0o640)
	_, page := e.do(c, "GET", "/pipelines/orders/config", "", nil)
	for _, want := range []string{`data-tuning="source_databases"`, `data-orig="app"`, `data-tuning="target_databases"`, `data-tuning="source_ssh_tunnel"`, `data-tuning="mongo_target_database"`} {
		if !strings.Contains(page, want) {
			t.Errorf("config tab lacks %s", want)
		}
	}
	if strings.Contains(page, `data-tuning="rename"`) || strings.Contains(page, `data-tuning="verify_delta"`) {
		t.Error("SQL-only fields on a MongoDB pipeline")
	}
	post := func(body map[string]any) (int, string) {
		b, _ := json.Marshal(body)
		resp, out := e.do(c, "POST", "/api/v1/pipelines/orders/tuning", string(b), tuningHdr(csrf))
		return resp.StatusCode, out
	}
	if code, out := post(map[string]any{"source_databases": "app, billing", "target_databases": "billing = billing_copy", "include": "app.*, billing.*"}); code != 200 {
		t.Fatalf("save: %d %s", code, out)
	}
	after, _ := os.ReadFile(path)
	cfg := readMongoSides(t, after)
	if fmt.Sprint(cfg.Source.Databases) != "[app billing]" || cfg.Source.Database != "" || cfg.Target.Databases["billing"] != "billing_copy" {
		t.Errorf("saved config:\n%s", after)
	}
	if code, out := post(map[string]any{"source_databases": "billing", "target_databases": ""}); code != 200 {
		t.Fatalf("save one: %d %s", code, out)
	}
	after, _ = os.ReadFile(path)
	if cfg := readMongoSides(t, after); cfg.Source.Database != "billing" || len(cfg.Source.Databases) != 0 || len(cfg.Target.Databases) != 0 {
		t.Errorf("saved config:\n%s", after)
	}
	if code, out := post(map[string]any{"mongo_target_database": "billing_copy"}); code != 200 {
		t.Fatalf("save target database: %d %s", code, out)
	} else if after, _ := os.ReadFile(path); !strings.Contains(string(after), "database: billing_copy") {
		t.Errorf("target database not saved:\n%s", after)
	}
	if code, out := post(map[string]any{"source_databases": "a/b"}); code != 400 {
		t.Errorf("bad database: %d %s", code, out)
	}
}

func readMongoSides(t *testing.T, b []byte) (c struct {
	Source struct {
		Database  string   `yaml:"database"`
		Databases []string `yaml:"databases"`
	} `yaml:"source"`
	Target struct {
		Databases map[string]string `yaml:"databases"`
	} `yaml:"target"`
}) {
	t.Helper()
	if err := yaml.Unmarshal(b, &c); err != nil {
		t.Fatalf("saved config: %v\n%s", err, b)
	}
	return c
}
