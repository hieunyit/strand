package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"strand/internal/config"
	"strand/internal/exitcode"
)

// --target-from-config / --fence-from-config take host, port, database and TLS from the pipeline's config and
// only the account from STRAND_PROMOTE_{TARGET,FENCE}_{USER,PASSWORD}.
func TestResolvePromoteEndpoints(t *testing.T) {
	c := &config.Config{
		Source: config.SourceConfig{Kind: "mysql", DSN: "repl:replpw@tcp(10.0.0.1:3306)/app?tls=skip-verify"},
		Target: config.TargetConfig{Kind: "postgres", DSN: "host=10.0.0.2 port=5433 user=strand password=pipepw dbname=app sslmode=require"},
	}
	t.Setenv(envPromoteTargetUser, "admin")
	t.Setenv(envPromoteTargetPassword, `p'w\x`)
	t.Setenv(envPromoteFenceUser, "")
	t.Setenv(envPromoteFencePassword, "fencepw")
	var target, fence string
	if err := resolvePromoteEndpoints(c,
		promoteEndpointSpec{"target", &target, true, envPromoteTargetUser, envPromoteTargetPassword},
		promoteEndpointSpec{"fence", &fence, true, envPromoteFenceUser, envPromoteFencePassword}); err != nil {
		t.Fatal(err)
	}
	pg, err := config.ParsePGConnConfig(target)
	if err != nil {
		t.Fatalf("target %q: %v", target, err)
	}
	if pg.Host != "10.0.0.2" || pg.Port != 5433 || pg.Database != "app" || pg.User != "admin" || pg.Password != `p'w\x` || pg.TLSConfig == nil {
		t.Errorf("target: host %s port %d db %s user %s tls %v", pg.Host, pg.Port, pg.Database, pg.User, pg.TLSConfig != nil)
	}
	if fence != "repl:fencepw@tcp(10.0.0.1:3306)/app?tls=skip-verify" {
		t.Errorf("fence = %q (user kept, password replaced, rest kept)", fence)
	}

	// A PostgreSQL URL keeps its host and parameters.
	u, err := config.WithCredentials("postgres", "postgres://strand:old@db:5432/app?sslmode=disable&user=x", "admin", "n@w")
	if err != nil || u != "postgres://admin:n%40w@db:5432/app?sslmode=disable" {
		t.Errorf("URL: %q %v", u, err)
	}

	// Refused: a DSN and --*-from-config on one side; an account nobody uses; no config.
	dsn := "root:x@tcp(h:1)/"
	if err := resolvePromoteEndpoints(c, promoteEndpointSpec{"target", &dsn, true, envPromoteTargetUser, envPromoteTargetPassword}); exitcode.GetExitCode(err) != exitcode.InvalidSyntax {
		t.Errorf("DSN with --target-from-config: %v", err)
	}
	var empty string
	if err := resolvePromoteEndpoints(c, promoteEndpointSpec{"target", &empty, false, envPromoteTargetUser, envPromoteTargetPassword}); err == nil || !strings.Contains(err.Error(), "--target-from-config") {
		t.Errorf("account without --target-from-config: %v", err)
	}
	if err := resolvePromoteEndpoints(nil, promoteEndpointSpec{"fence", &empty, true, envPromoteFenceUser, envPromoteFencePassword}); err == nil || !strings.Contains(err.Error(), "-c") {
		t.Errorf("--fence-from-config without -c: %v", err)
	}
}

// runPromoteDryRun runs `strand promote -c <cfg> --dry-run args...` and returns its stdout and exit code.
func runPromoteDryRun(t *testing.T, cfgFile string, args ...string) (string, int) {
	t.Helper()
	oldCfg, oldDry := cfgPath, dryRun
	defer func() { cfgPath, dryRun = oldCfg, oldDry }()
	cfgPath, dryRun = cfgFile, true
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	oldOut := os.Stdout
	os.Stdout = w
	var buf bytes.Buffer
	done := make(chan struct{})
	go func() { _, _ = io.Copy(&buf, r); close(done) }()
	cmd := newPromoteCmd()
	cmd.SetArgs(args)
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	err = cmd.ExecuteContext(ctx)
	os.Stdout = oldOut
	_ = w.Close()
	<-done
	if err != nil {
		t.Logf("promote: %v", err)
	}
	return buf.String(), exitcode.GetExitCode(err)
}

// The dry-run reports what the cutover accounts lack before a real run stops half way: the pipeline's own
// (replication) account is refused with the missing privileges, the promote account passes. Both sides come
// from the pipeline's config; only the accounts are given, through the environment.
func TestPromoteDryRunChecksPrivileges(t *testing.T) {
	myAddr := startContainer(t, testcontainers.ContainerRequest{
		Image: "mysql:8.4", ExposedPorts: []string{"3306/tcp"}, Env: map[string]string{"MYSQL_ROOT_PASSWORD": "dev"},
		Cmd:        []string{"--innodb-use-native-aio=OFF"},
		WaitingFor: wait.ForLog("port: 3306  MySQL Community Server").WithStartupTimeout(180 * time.Second),
	})
	pgAddr := startContainer(t, testcontainers.ContainerRequest{
		Image: "postgres:18", ExposedPorts: []string{"5432/tcp"},
		Env:        map[string]string{"POSTGRES_USER": "strand", "POSTGRES_PASSWORD": "dev", "POSTGRES_DB": "strand"},
		WaitingFor: wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(120 * time.Second),
	})
	root := openWait(t, "mysql", fmt.Sprintf("root:dev@tcp(%s)/", myAddr))
	mustExecSQL(t, root, "CREATE DATABASE strand", "CREATE DATABASE app",
		"CREATE USER 'repl'@'%' IDENTIFIED BY 'replpw'",
		"GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.* TO 'repl'@'%'",
		"GRANT ALL ON strand.* TO 'repl'@'%'",
		"CREATE USER 'promoter'@'%' IDENTIFIED BY 'adminpw'",
		"GRANT SYSTEM_VARIABLES_ADMIN, CONNECTION_ADMIN, SELECT ON *.* TO 'promoter'@'%'",
		"GRANT ALL ON strand.* TO 'promoter'@'%'")
	pg := openWait(t, "pgx", fmt.Sprintf("postgres://strand:dev@%s/strand?sslmode=disable", pgAddr))
	mustExecSQL(t, pg, "CREATE ROLE app_rw", "CREATE ROLE repl LOGIN REPLICATION PASSWORD 'replpw'",
		"CREATE TABLE public.t (id int PRIMARY KEY)", "GRANT SELECT ON public.t TO repl")

	host, port, _ := strings.Cut(myAddr, ":")
	pgHost, pgPort, _ := strings.Cut(pgAddr, ":")
	dir := t.TempDir()
	write := func(name, yml string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(yml), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	// MySQL to MySQL with split connection fields and password_env, as the web writes them.
	t.Setenv("PROMO_SRC_PW", "replpw")
	myCfg := write("my.yaml", fmt.Sprintf(`version: 1
name: promo
source: { kind: mysql, host: %[1]s, port: %[2]s, user: repl, password_env: PROMO_SRC_PW }
target: { kind: mysql, host: %[1]s, port: %[2]s, user: repl, password_env: PROMO_SRC_PW, database: strand }
tables: { include: ["app.*"] }
`, host, port))
	out, code := runPromoteDryRun(t, myCfg, "--target-from-config", "--fence-from-config", "--source-app-roles=app")
	if code != exitcode.Rejected || !strings.Contains(out, "privilege check: MISSING: target account 'repl'@'%' lacks SYSTEM_VARIABLES_ADMIN") ||
		!strings.Contains(out, "privilege check: MISSING: source account 'repl'@'%' lacks SYSTEM_VARIABLES_ADMIN") ||
		!strings.Contains(out, "CONNECTION_ADMIN") || strings.Contains(out, "Plan promote (dry-run): OK") {
		t.Fatalf("MySQL dry-run with the pipeline account: exit %d\n%s", code, out)
	}
	t.Setenv(envPromoteTargetUser, "promoter")
	t.Setenv(envPromoteTargetPassword, "adminpw")
	t.Setenv(envPromoteFenceUser, "promoter")
	t.Setenv(envPromoteFencePassword, "adminpw")
	out, code = runPromoteDryRun(t, myCfg, "--target-from-config", "--fence-from-config", "--source-app-roles=app")
	if code != 0 || !strings.Contains(out, "privilege check: OK") || !strings.Contains(out, "Plan promote (dry-run): OK") {
		t.Fatalf("MySQL dry-run with the promote account: exit %d\n%s", code, out)
	}

	// PostgreSQL to PostgreSQL: a keyword/value target DSN (engine taken from target.kind, not the DSN's
	// prefix) and a URL source.
	pgCfg := write("pg.yaml", fmt.Sprintf(`version: 1
name: promo
source: { kind: postgres, dsn: "postgres://repl:replpw@%[1]s:%[2]s/strand?sslmode=disable" }
target: { kind: postgres, dsn: "host=%[1]s port=%[2]s user=repl password=replpw dbname=strand sslmode=disable" }
tables: { include: ["public.*"] }
`, pgHost, pgPort))
	for _, k := range []string{envPromoteTargetUser, envPromoteTargetPassword, envPromoteFenceUser, envPromoteFencePassword} {
		t.Setenv(k, "")
	}
	out, code = runPromoteDryRun(t, pgCfg, "--target-from-config", "--fence-from-config", "--source-app-roles=app_rw")
	for _, want := range []string{`target account "repl" lacks CREATEROLE`, `neither owns nor holds the grant option on 1 table`,
		`source account "repl" lacks ALTER SYSTEM`, "pg_reload_conf()", "pg_signal_backend"} {
		if !strings.Contains(out, want) {
			t.Errorf("PG dry-run with the pipeline account lacks %q", want)
		}
	}
	if code != exitcode.Rejected {
		t.Fatalf("PG dry-run with the pipeline account: exit %d\n%s", code, out)
	}
	t.Setenv(envPromoteTargetUser, "strand")
	t.Setenv(envPromoteTargetPassword, "dev")
	t.Setenv(envPromoteFenceUser, "strand")
	t.Setenv(envPromoteFencePassword, "dev")
	out, code = runPromoteDryRun(t, pgCfg, "--target-from-config", "--fence-from-config", "--source-app-roles=app_rw")
	if code != 0 || !strings.Contains(out, "privilege check: OK") || !strings.Contains(out, "Plan promote (dry-run): OK") {
		t.Fatalf("PG dry-run with the superuser: exit %d\n%s", code, out)
	}
	// An app role that does not exist would fail the real run at step 2.
	out, code = runPromoteDryRun(t, pgCfg, "--target-from-config", "--fence-from-config", "--app-role=nobody")
	if code != exitcode.Rejected || !strings.Contains(out, `app role "nobody" does not exist`) {
		t.Fatalf("PG dry-run with a missing app role: exit %d\n%s", code, out)
	}
}
