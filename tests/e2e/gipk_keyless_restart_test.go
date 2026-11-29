package e2e

import (
	"fmt"
	"testing"
	"time"
)

// A keyless source table auto-seeded into a MySQL target with sql_generate_invisible_primary_key=ON gets the
// target-only invisible key `my_row_id`. The first start worked, but every restart stopped with exit 3
// missing_pk ("unique constraint PRIMARY on columns (my_row_id) ... no source constraint implies it").
func TestMDB_E2E_KeylessTargetInvisiblePrimaryKeyRestart(t *testing.T) {
	src := startMariaDB(t, "src", 1)
	dst := startMySQL(t, "mysql:8.4", "dst", 2, nil, "--sql-generate-invisible-primary-key=ON")
	mdbSourceUsers(t, src)
	mdbTargetSetup(t, dst)
	src.exec(t, "CREATE DATABASE app",
		"CREATE TABLE app.cfg (k VARCHAR(20), v VARCHAR(20)) ENGINE=InnoDB",
		"INSERT INTO app.cfg VALUES ('x', '1'), ('x', '1'), ('y', '2')")
	cfg := strandCfg{Name: "mdb-keyless-gipk", SourceDSN: fmt.Sprintf("strand:%s@tcp(%s)/", mdbPass, src.Addr),
		TargetDSN: fmt.Sprintf("strand:%s@tcp(%s)/strand", mdbPass, dst.Addr), Include: []string{"app.cfg"},
		Dir: testDir(t), AutoSeed: true, TablesExtra: klKeylessCfg}
	path := cfg.write(t)
	p := startStrand(t, path)
	waitSynced(t, &cfg, p, 2*time.Minute)
	var gipk int
	if err := dst.DB.QueryRow(`SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA='app' AND TABLE_NAME='cfg'
		AND COLUMN_NAME='my_row_id' AND LOWER(EXTRA)='auto_increment invisible'`).Scan(&gipk); err != nil || gipk != 1 {
		t.Fatalf("target table has no generated invisible primary key (n=%d, err=%v)", gipk, err)
	}
	if code := p.stop(t); code != 0 {
		t.Fatalf("stop exit %d\n%s", code, p.tail())
	}
	if out, code := runStrandCLI(t, time.Minute, "validate", "-c", path); code != 0 {
		t.Fatalf("validate before restart = %d, want 0:\n%s", code, out)
	}
	src.exec(t, "INSERT INTO app.cfg VALUES ('z', '3')", "UPDATE app.cfg SET v='9' WHERE k='y'", "DELETE FROM app.cfg WHERE k='x' LIMIT 1")
	p = startStrand(t, path)
	defer func() {
		if !p.exited() {
			p.stop(t)
		}
	}()
	ukWaitEqual(t, p, 2*time.Minute, func() string { return klDiff(src.DB, dst.DB, "SELECT k, v FROM app.cfg ORDER BY k, v") })
	if p.exited() {
		t.Fatalf("restart exited %d\n%s", p.exitCode(), p.tail())
	}
}
