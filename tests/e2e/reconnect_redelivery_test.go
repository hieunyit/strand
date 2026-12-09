package e2e

import (
	"database/sql"
	"fmt"
	"testing"
	"time"
)

// When the binlog connection drops right after a transaction (here: the source kills Strand's dump thread),
// go-mysql reconnects by itself from a GTID set that lacks that last transaction, and the source sends it
// again. Strand applied the copy too: a row inserted into a keyless table appeared twice on the target. The
// copy is now skipped.
func TestG1_E2E_ReconnectDoesNotApplyTwice(t *testing.T) {
	src := startMySQL(t, "mysql:8.4", "src", 1, nil)
	dst := startMySQL(t, "mysql:8.4", "dst", 2, nil)
	mdbSourceUsers(t, src)
	mdbTargetSetup(t, dst)
	src.exec(t, "GRANT RELOAD ON *.* TO 'strand'@'%'",
		"CREATE DATABASE IF NOT EXISTS app",
		"CREATE TABLE app.kl (label VARCHAR(20)) ENGINE=InnoDB",
		"CREATE TABLE app.marker (id BIGINT PRIMARY KEY) ENGINE=InnoDB")
	cfg := strandCfg{
		Name: "e2e-reconnect-redelivery", SourceDSN: fmt.Sprintf("strand:%s@tcp(%s)/", mdbPass, src.Addr),
		TargetDSN: fmt.Sprintf("strand:%s@tcp(%s)/strand", mdbPass, dst.Addr),
		Include:   []string{"app.*"}, Dir: testDir(t), AutoSeed: true, TablesExtra: klKeylessCfg,
	}
	p := startStrand(t, cfg.write(t))
	defer func() {
		if !p.exited() {
			p.kill9()
		}
	}()
	waitSynced(t, &cfg, p, 2*time.Minute)
	count := func(db *sql.DB, q string) int {
		var n int
		if err := db.QueryRow(q).Scan(&n); err != nil {
			return -1
		}
		return n
	}
	waitCount := func(q string, want int) {
		t.Helper()
		deadline := time.Now().Add(time.Minute)
		for count(dst.DB, q) != want {
			if p.exited() {
				t.Fatalf("strand exited (code %d)\n%s", p.exitCode(), p.tail())
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s = %d on the target, want %d\n%s", q, count(dst.DB, q), want, p.tail())
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	for round := 1; round <= 3; round++ {
		src.exec(t, "INSERT INTO app.kl VALUES ('row')")
		waitCount("SELECT COUNT(*) FROM app.kl", round)
		// The stream is idle right after the transaction: drop Strand's binlog connection on the source.
		var id int64
		if err := src.DB.QueryRow("SELECT ID FROM information_schema.PROCESSLIST WHERE USER='strand' AND COMMAND LIKE 'Binlog Dump%'").Scan(&id); err != nil {
			t.Fatalf("find the binlog dump thread: %v", err)
		}
		src.exec(t, fmt.Sprintf("KILL %d", id))
		time.Sleep(3 * time.Second)
		src.exec(t, fmt.Sprintf("INSERT INTO app.marker VALUES (%d)", round))
		waitCount("SELECT COUNT(*) FROM app.marker", round)
		if n := count(dst.DB, "SELECT COUNT(*) FROM app.kl"); n != round {
			t.Fatalf("round %d: keyless table has %d rows on the target, want %d (the transaction before the reconnect was applied twice)\n%s", round, n, round, p.tail())
		}
	}
}
