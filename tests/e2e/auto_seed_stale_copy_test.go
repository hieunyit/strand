package e2e

import (
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"
)

// A run without a checkpoint (a GTID source whose gtid_executed is empty writes none) can still copy a
// table and record it as done locally. Without auto-seed the next start forgets that copy, because no
// checkpoint covers what changed on the source in between. With bootstrap.auto_seed the seed anchor
// became the checkpoint while the earlier copy was kept, so the rows changed between the runs never
// reached the target.
func TestMDB_E2E_AutoSeedForgetsCopiesWithoutCheckpoint(t *testing.T) {
	src := startMySQL(t, "mysql:8.4", "src", 1, nil)
	dst := startMySQL(t, "mysql:8.4", "dst", 2, nil)
	mdbSourceUsers(t, src)
	mdbTargetSetup(t, dst)
	src.exec(t, "GRANT RELOAD ON *.* TO 'strand'@'%'",
		"CREATE DATABASE IF NOT EXISTS app",
		"CREATE TABLE app.keyed (id BIGINT PRIMARY KEY, label VARCHAR(20)) ENGINE=InnoDB",
		"CREATE TABLE app.keyless (label VARCHAR(20)) ENGINE=InnoDB",
		"INSERT INTO app.keyed VALUES (1, 'first run'), (2, 'first run'), (3, 'first run')",
		"INSERT INTO app.keyless VALUES ('a'), ('a')",
		// No GTID transaction yet: the first run has no position to store as a checkpoint.
		"RESET BINARY LOGS AND GTIDS")

	cfg := strandCfg{
		Name: "mysql-auto-seed-stale-copy", SourceDSN: fmt.Sprintf("strand:%s@tcp(%s)/", mdbPass, src.Addr),
		TargetDSN: fmt.Sprintf("strand:%s@tcp(%s)/strand", mdbPass, dst.Addr),
		Include:   []string{"app.keyed"}, Dir: testDir(t),
	}
	path := cfg.write(t)
	p := startStrand(t, path)
	waitStrandLog(t, p, "snapshot done", time.Minute)
	waitSynced(t, &cfg, p, time.Minute)
	if code := p.stop(t); code != 0 {
		t.Fatalf("first run did not stop cleanly (exit %d)\n%s", code, p.tail())
	}
	var applied string
	err := dst.DB.QueryRow("SELECT applied FROM strand._strand_checkpoint WHERE pipeline_id=?", cfg.Name).Scan(&applied)
	if err == nil && applied != "" {
		t.Fatalf("first run stored checkpoint %q; the scenario needs a run without one", applied)
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		t.Logf("no checkpoint row after the first run: %v", err)
	}

	// Changed while stopped: no checkpoint covers these.
	src.exec(t, "UPDATE app.keyed SET label='between runs' WHERE id=1", "INSERT INTO app.keyed VALUES (4, 'between runs')")

	cfg.Include, cfg.AutoSeed, cfg.TablesExtra = []string{"app.*"}, true, klKeylessCfg
	path = cfg.write(t)
	p = startStrand(t, path)
	defer func() {
		if !p.exited() {
			p.kill9()
		}
	}()
	waitStrandLog(t, p, "auto-seed committed", time.Minute)
	waitSynced(t, &cfg, p, time.Minute)
	for _, table := range []string{"keyed", "keyless"} {
		query := "SELECT * FROM app." + table
		ukWaitEqual(t, p, 30*time.Second, func() string { return klDiff(src.DB, dst.DB, query) })
	}
}
