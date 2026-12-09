package e2e

import (
	"strings"
	"testing"
	"time"
)

// A source in gtid_mode=ON_PERMISSIVE was read in GTID mode: a transaction written without a GTID was
// skipped by the reader (its rows carried the previous GTID, already applied) and lost on the target
// without an error. The pipeline now refuses to start until the GTID transition is finished.
func TestMDB_E2E_PermissiveGTIDModeRefused(t *testing.T) {
	src := startMySQL(t, "mysql:8.4", "src", 1, nil, "--gtid-mode=ON_PERMISSIVE")
	dst := startMySQL(t, "mysql:8.4", "dst", 2, nil)
	var mode string
	if err := src.DB.QueryRow("SELECT @@GLOBAL.gtid_mode").Scan(&mode); err != nil || mode != "ON_PERMISSIVE" {
		t.Fatalf("source gtid_mode = %q (%v)", mode, err)
	}
	src.exec(t, "CREATE DATABASE IF NOT EXISTS app", "CREATE TABLE app.t (id BIGINT PRIMARY KEY)", "INSERT INTO app.t VALUES (1)")
	dst.exec(t, "CREATE DATABASE IF NOT EXISTS strand")
	cfg := strandCfg{Name: "e2e-permissive", SourceDSN: src.RootDSN, TargetDSN: dst.RootDSN + "strand", Include: []string{"app.*"}, Dir: testDir(t)}
	out, code := runStrandCLI(t, 2*time.Minute, "sync", "-c", cfg.write(t))
	if code != 3 || !strings.Contains(out, "gtid_mode is ON_PERMISSIVE") {
		t.Fatalf("sync on a permissive source: exit %d\n%s", code, out)
	}
	var n int
	if err := dst.DB.QueryRow("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA='app'").Scan(&n); err != nil || n != 0 {
		t.Fatalf("the refused start created %d target tables (%v)", n, err)
	}
}
