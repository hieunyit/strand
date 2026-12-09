package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// bootstrap.auto_seed used to refuse a MySQL source with gtid_mode=ON ("auto_seed currently requires binlog
// file position mode"), so a GTID source with a keyless table could only be seeded by hand. Auto-seed now
// anchors the copy at the Executed_Gtid_Set read under the same short global read lock as the snapshot: the
// checkpoint is that GTID set, a row changed during the copy arrives through CDC, and a restart resumes
// without copying again.
func TestMDB_E2E_AutoSeedGTIDSource(t *testing.T) {
	src := startMySQL(t, "mysql:8.4", "src", 1, nil)
	dst := startMySQL(t, "mysql:8.4", "dst", 2, nil)
	mdbSourceUsers(t, src)
	mdbTargetSetup(t, dst)
	src.exec(t, "GRANT RELOAD ON *.* TO 'strand'@'%'",
		"CREATE DATABASE IF NOT EXISTS app",
		"CREATE TABLE app.a_keyless (parent_id BIGINT, label VARCHAR(20)) ENGINE=InnoDB",
		"CREATE TABLE app.b_parents (id BIGINT PRIMARY KEY) ENGINE=InnoDB",
		"ALTER TABLE app.a_keyless ADD FOREIGN KEY (parent_id) REFERENCES app.b_parents(id) ON DELETE CASCADE",
		"CREATE TABLE app.c_keyed (id BIGINT PRIMARY KEY, label VARCHAR(20)) ENGINE=InnoDB",
		"CREATE TABLE app.z_payload (payload MEDIUMBLOB NOT NULL) ENGINE=InnoDB",
		"CREATE TABLE app.zz_tail (label VARCHAR(20)) ENGINE=InnoDB",
		"INSERT INTO app.z_payload VALUES (REPEAT('a', 524288)), (REPEAT('b', 524288)), (REPEAT('c', 524288)), (REPEAT('d', 524288))",
		"INSERT INTO app.zz_tail VALUES ('before anchor')",
		"INSERT INTO app.b_parents VALUES (1), (2)",
		"INSERT INTO app.a_keyless VALUES (1, 'duplicate'), (1, 'duplicate'), (2, 'other')",
		"INSERT INTO app.c_keyed VALUES (1, 'snapshot')")
	dst.exec(t, "GRANT REFERENCES ON app.* TO 'strand'@'%'")
	var srcUUID string
	if err := src.DB.QueryRow("SELECT @@GLOBAL.server_uuid").Scan(&srcUUID); err != nil {
		t.Fatal(err)
	}
	cfg := strandCfg{
		Name: "mysql-gtid-auto-seed", SourceDSN: fmt.Sprintf("strand:%s@tcp(%s)/", mdbPass, src.Addr),
		TargetDSN: fmt.Sprintf("strand:%s@tcp(%s)/strand", mdbPass, dst.Addr),
		Include:   []string{"app.*"}, Dir: testDir(t), AutoSeed: true, TablesExtra: klKeylessCfg,
	}
	path := cfg.write(t)
	if out, code := runStrandCLI(t, time.Minute, "validate", "-c", path); code != 0 {
		t.Fatalf("validate auto-seed on a GTID source: exit %d\n%s", code, out)
	}
	p := startStrand(t, path)
	defer func() {
		if !p.exited() {
			p.kill9()
		}
	}()
	waitStrandLog(t, p, "auto-seed table copied (awaiting checkpoint commit)", time.Minute)
	// A later table is still being copied (throttled): this change is after the anchor and must come
	// through CDC, not be lost or applied twice.
	src.exec(t, "UPDATE app.zz_tail SET label='during copy'")
	waitStrandLog(t, p, "auto-seed committed", time.Minute)
	var applied string
	if err := dst.DB.QueryRow("SELECT applied FROM strand._strand_checkpoint WHERE pipeline_id=?", cfg.Name).Scan(&applied); err != nil ||
		!strings.Contains(strings.ToLower(applied), strings.ToLower(srcUUID)+":") {
		t.Fatalf("checkpoint after auto-seed = %q (err %v), want a GTID set of source %s", applied, err, srcUUID)
	}
	waitSynced(t, &cfg, p, time.Minute)
	tables := []string{"a_keyless", "b_parents", "c_keyed", "z_payload", "zz_tail"}
	for _, table := range tables {
		query := "SELECT * FROM app." + table
		ukWaitEqual(t, p, time.Minute, func() string { return klDiff(src.DB, dst.DB, query) })
	}
	src.exec(t, "DELETE FROM app.b_parents WHERE id=1", "UPDATE app.a_keyless SET label='CDC' WHERE parent_id=2",
		"UPDATE app.c_keyed SET label='CDC' WHERE id=1")
	for _, table := range tables {
		query := "SELECT * FROM app." + table
		ukWaitEqual(t, p, time.Minute, func() string { return klDiff(src.DB, dst.DB, query) })
	}
	if p.stop(t) != 0 {
		t.Fatalf("initial run did not stop cleanly\n%s", p.tail())
	}
	p = startStrand(t, path)
	waitSynced(t, &cfg, p, time.Minute)
	src.exec(t, "INSERT INTO app.a_keyless VALUES (2, 'after restart'), (2, 'after restart')")
	ukWaitEqual(t, p, time.Minute, func() string { return klDiff(src.DB, dst.DB, "SELECT * FROM app.a_keyless") })
	if strings.Contains(p.output.String(), "auto-seed committed") {
		t.Fatal("restart ran a second automatic copy")
	}
}
