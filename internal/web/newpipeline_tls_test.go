package web

import (
	"net/http"
	"strings"
	"testing"

	drivermysql "github.com/go-sql-driver/mysql"

	"strand/internal/backup/conncheck"
	"strand/internal/config"
	"strand/internal/web/store"
)

// The wizard had no TLS choice for MySQL, MariaDB or PostgreSQL: MySQL pipelines always connected in
// plain text and PostgreSQL ones with sslmode=prefer, which never checks the server certificate.
func TestNewPipelineSQLTLSChoice(t *testing.T) {
	e := newEnv(t, nil)
	client, _ := e.loginOK()
	resp, body := e.do(client, "GET", "/pipelines/new", "", nil)
	if resp.StatusCode != http.StatusOK || !strings.Contains(body, `name="source_sql_tls"`) || !strings.Contains(body, `name="target_sql_tls"`) {
		t.Fatalf("new pipeline page has no TLS choice for SQL endpoints (status %d)", resp.StatusCode)
	}

	opts := NewPipelineOpts{Name: "tls-my", From: "mysql", To: "mysql", Database: "app", SourceSQLTLS: "verify-full", TargetSQLTLS: "require"}
	raw, err := buildNewPipelineYAML(opts, t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadYAMLStrictWithEnv([]byte(raw), map[string]string{pipelineSourcePassword: "s", pipelineTargetPassword: "t"})
	if err != nil {
		t.Fatalf("generated YAML does not load: %v\n%s", err, raw)
	}
	for _, c := range []struct{ side, dsn, want string }{{"source", cfg.Source.DSN, "true"}, {"target", cfg.Target.DSN, "skip-verify"}} {
		d, err := drivermysql.ParseDSN(c.dsn)
		if err != nil || d.TLSConfig != c.want {
			t.Errorf("%s MySQL tls = %q (err %v), want %q", c.side, d.TLSConfig, err, c.want)
		}
	}
	opts.SourceSQLTLS, opts.TargetSQLTLS = "", ""
	if raw, err = buildNewPipelineYAML(opts, t.TempDir(), ""); err != nil || strings.Contains(raw, "tls:") {
		t.Fatalf("default choice changed the generated YAML (err %v):\n%s", err, raw)
	}
	opts.SourceSQLTLS = "maybe"
	if _, err := buildNewPipelineYAML(opts, t.TempDir(), ""); err == nil || createErrField(err.Error()) != "source_sql_tls" {
		t.Fatalf("invalid TLS choice: err %v", err)
	}

	for mode, want := range map[string]string{"": "sslmode=prefer", "require": "sslmode=require", "verify-full": "sslmode=verify-full"} {
		if got := pipelinePGDSN("", "db.example", 5432, "strand", "pw", "app", mode); !strings.HasSuffix(got, "?"+want) {
			t.Errorf("PostgreSQL DSN for %q = %q, want %s", mode, got, want)
		}
	}
}

// Test connection and List source databases must probe with the TLS the pipeline will use.
func TestNewPipelineSQLTLSProbes(t *testing.T) {
	st := store.NewMem()
	fake := &fakeChecker{result: conncheck.Result{OK: true, MissingPrivileges: []string{}, Databases: []string{"app"}}}
	e := dbEnv(t, st, nil, func(o *Options) { o.ConnChecker = fake })
	c, csrf := e.loginOK()
	hdr := map[string]string{csrfHeader: csrf, "Content-Type": "application/json"}
	resp, out := e.do(c, "POST", "/api/v1/pipeline-connections/test",
		`{"role":"target","engine":"postgres","host":"pg1","port":5432,"user":"strand","password":"x","tls_mode":"verify-full"}`, hdr)
	if resp.StatusCode != 200 || fake.last().TLSMode != "verify-full" {
		t.Fatalf("connection test: %d %s, checker TLS mode %q", resp.StatusCode, out, fake.last().TLSMode)
	}
	resp, out = e.do(c, "POST", "/api/v1/source/databases",
		`{"from":"postgres","host":"pg1","port":5432,"user":"strand","password":"x","tls_mode":"require"}`, hdr)
	if resp.StatusCode != 200 || fake.last().TLSMode != "require" {
		t.Fatalf("list databases: %d %s, checker TLS mode %q", resp.StatusCode, out, fake.last().TLSMode)
	}
	for _, path := range []string{"/api/v1/pipeline-connections/test", "/api/v1/source/databases"} {
		resp, out = e.do(c, "POST", path,
			`{"role":"source","engine":"mysql","from":"mysql","host":"h","port":3306,"user":"u","tls_mode":"sometimes"}`, hdr)
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s accepted an unknown TLS mode: %d %s", path, resp.StatusCode, out)
		}
	}
}
