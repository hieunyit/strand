package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// DDL on a keyless table whose MySQL target has the generated invisible primary key `my_row_id`
// (sql_generate_invisible_primary_key=ON): the target always has one column more than the source, so the
// schema comparison at the DDL barrier planned "drop column my_row_id; primary key changes (my_row_id -> none)"
// and the pipeline stopped with exit 10; applying the source DDL on the target could never clear it.
func TestMDB_E2E_KeylessTargetInvisiblePrimaryKeyDDL(t *testing.T) {
	src := startMariaDB(t, "src", 1)
	dst := startMySQL(t, "mysql:8.4", "dst", 2, nil, "--sql-generate-invisible-primary-key=ON")
	mdbSourceUsers(t, src)
	mdbTargetSetup(t, dst)
	src.exec(t, "CREATE DATABASE app",
		"CREATE TABLE app.cfg (k VARCHAR(20), v VARCHAR(20)) ENGINE=InnoDB",
		"INSERT INTO app.cfg VALUES ('x', '1'), ('x', '1'), ('y', '2')")
	cfg := strandCfg{Name: "mdb-keyless-gipk-ddl", SourceDSN: fmt.Sprintf("strand:%s@tcp(%s)/", mdbPass, src.Addr),
		TargetDSN: fmt.Sprintf("strand:%s@tcp(%s)/strand", mdbPass, dst.Addr), Include: []string{"app.cfg"},
		Dir: testDir(t), AutoSeed: true, TablesExtra: klKeylessCfg}
	path := cfg.write(t)
	p := startStrand(t, path)
	defer func() {
		if !p.exited() {
			p.stop(t)
		}
	}()
	waitSynced(t, &cfg, p, 2*time.Minute)

	// A MariaDB source never gets DDL translated automatically: the pipeline stops (exit 10) naming the added
	// column only, not the target's my_row_id, and continues once the DBA applies it on the target.
	src.exec(t, "ALTER TABLE app.cfg ADD COLUMN w INT NULL", "INSERT INTO app.cfg VALUES ('z', '3', 7)", "UPDATE app.cfg SET w = 1 WHERE k = 'y'")
	deadline := time.Now().Add(2 * time.Minute)
	for !p.exited() && time.Now().Before(deadline) {
		time.Sleep(200 * time.Millisecond)
	}
	out := p.output.String()
	if !p.exited() || p.exitCode() != 10 || !strings.Contains(out, "add column w") || strings.Contains(out, "my_row_id") {
		t.Fatalf("ADD COLUMN on a MariaDB source: want exit 10 naming only column w\n%s", p.tail())
	}
	dst.exec(t, "ALTER TABLE app.cfg ADD COLUMN w INT NULL")
	p = startStrand(t, path)
	ukWaitEqual(t, p, 2*time.Minute, func() string { return klDiff(src.DB, dst.DB, "SELECT k, v, w FROM app.cfg ORDER BY k, v, w") })

	var gipk int
	if err := dst.DB.QueryRow(`SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA='app' AND TABLE_NAME='cfg'
		AND COLUMN_NAME='my_row_id' AND LOWER(EXTRA)='auto_increment invisible'`).Scan(&gipk); err != nil || gipk != 1 {
		t.Fatalf("target lost its invisible primary key (n=%d, err=%v)", gipk, err)
	}
}
