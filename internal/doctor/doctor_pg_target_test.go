package doctor

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"strand/internal/config"
	"strand/internal/findings"
	"strand/internal/testutil"
)

// doctor did not check the target PostgreSQL privileges at all: a target user without INSERT on a table,
// TEMPORARY on the database or CREATE for the checkpoint tables passed doctor and failed only in sync.
func TestDoctor_Container_PostgresTargetPrivileges(t *testing.T) {
	ctx := context.Background()
	srcDSN, dstDSN := testutil.NewPostgresDSN(t), testutil.NewPostgresDSN(t)
	src, err := sql.Open("pgx", srcDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	dst, err := sql.Open("pgx", dstDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	if _, err := src.Exec(`CREATE TABLE public.items (id int PRIMARY KEY, v text)`); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(dstDSN)
	if err != nil {
		t.Fatal(err)
	}
	dbName := strings.TrimPrefix(u.Path, "/")
	role := "doctor_lim_" + strings.ReplaceAll(dbName, "-", "_")
	for _, q := range []string{
		`CREATE TABLE public.items (id int PRIMARY KEY, v text)`,
		fmt.Sprintf(`CREATE ROLE %s LOGIN PASSWORD 'lim'`, role),
		fmt.Sprintf(`REVOKE ALL ON DATABASE %q FROM PUBLIC`, dbName),
		fmt.Sprintf(`GRANT CONNECT ON DATABASE %q TO %s`, dbName, role),
		`REVOKE CREATE ON SCHEMA public FROM PUBLIC`,
		fmt.Sprintf(`GRANT USAGE ON SCHEMA public TO %s`, role),
		fmt.Sprintf(`GRANT SELECT ON public.items TO %s`, role),
	} {
		if _, err := dst.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	u.User = url.UserPassword(role, "lim")
	limDSN := u.String()

	check := func(target string) *findings.Collector {
		dir := t.TempDir()
		path := filepath.Join(dir, "p.yaml")
		yaml := fmt.Sprintf("version: 1\nname: doctor-pg-target\nsource: { kind: postgres, dsn: %q }\ntarget: { kind: postgres, dsn: %q }\ntables: { include: [\"public.*\"] }\nresources: { spool: { path: %s } }\n",
			srcDSN, target, filepath.Join(dir, "spool"))
		if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := config.LoadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		c := &findings.Collector{}
		Run(ctx, cfg, c)
		return c
	}

	c := check(limDSN)
	var out strings.Builder
	findings.WriteHuman(&out, findings.NewReport("doctor-pg-target", c))
	for _, want := range []string{"TEMPORARY on database", "INSERT, UPDATE, DELETE on \"public\".\"items\"", "cannot create the checkpoint tables"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("doctor output lacks %q:\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), "lim@") {
		t.Fatal("output leaks the DSN password")
	}

	for _, q := range []string{
		fmt.Sprintf(`GRANT TEMPORARY ON DATABASE %q TO %s`, dbName, role),
		fmt.Sprintf(`GRANT CREATE ON SCHEMA public TO %s`, role),
		fmt.Sprintf(`GRANT SELECT, INSERT, UPDATE, DELETE ON public.items TO %s`, role),
	} {
		if _, err := dst.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if c := check(limDSN); c.Codes()["target_privilege_missing"] {
		out.Reset()
		findings.WriteHuman(&out, findings.NewReport("doctor-pg-target", c))
		t.Fatalf("privileges granted but doctor still reports them missing:\n%s", out.String())
	}
}
