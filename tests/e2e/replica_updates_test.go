package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// A source that is itself a replica with log_replica_updates OFF applies its upstream's changes without
// writing them to its own binlog: Strand reads that binlog, so those changes never reached the target and
// nothing reported it. validate and sync now refuse such a source while replication runs (exit 3); with the
// replication stopped (a promoted former replica) they warn, and without its configuration they pass.
func TestG1_E2E_ReplicaWithoutLogReplicaUpdatesRefused(t *testing.T) {
	src := startMySQL(t, "mysql:8.4", "src", 1, nil, "--log-replica-updates=OFF")
	dst := startMySQL(t, "mysql:8.4", "dst", 2, nil)
	src.exec(t, "CREATE DATABASE IF NOT EXISTS app", "CREATE TABLE app.t (id BIGINT PRIMARY KEY, v INT)",
		"CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1', SOURCE_PORT=1, SOURCE_USER='x', SOURCE_AUTO_POSITION=1")
	dst.exec(t, "CREATE DATABASE IF NOT EXISTS strand")
	cfg := strandCfg{Name: "e2e-replica-updates", SourceDSN: src.RootDSN, TargetDSN: dst.RootDSN + "strand",
		Include: []string{"app.*"}, Dir: testDir(t)}
	path := cfg.write(t)
	// Configured but stopped (a promoted former replica): allowed, with a warning.
	out, code := runStrandCLI(t, time.Minute, "validate", "-c", path)
	if code != 0 || !strings.Contains(out, "stopped replication connection") {
		t.Fatalf("validate with a stopped replication channel: exit %d, want 0 with a warning\n%s", code, out)
	}
	// Running (the IO thread keeps connecting): refused.
	src.exec(t, "START REPLICA")
	out, code = runStrandCLI(t, time.Minute, "validate", "-c", path)
	if code != 3 || !strings.Contains(out, "log_replica_updates=OFF") {
		t.Fatalf("validate on a replica without log_replica_updates: exit %d, want 3\n%s", code, out)
	}
	p := startStrand(t, path)
	select {
	case <-p.done:
	case <-time.After(time.Minute):
		p.kill9()
		t.Fatal("sync did not refuse a replica without log_replica_updates")
	}
	if c := p.exitCode(); c != 3 || !strings.Contains(p.output.String(), "log_replica_updates=OFF") {
		t.Fatalf("sync: exit %d, want 3\n%s", c, p.tail())
	}
	src.exec(t, "STOP REPLICA", "RESET REPLICA ALL")
	if out, code := runStrandCLI(t, time.Minute, "validate", "-c", path); code != 0 || strings.Contains(out, "replication connection") {
		t.Fatalf("validate after RESET REPLICA ALL: exit %d, want 0\n%s", code, out)
	}
}

// MariaDB (log_slave_updates is OFF by default): a configured replication connection is refused. A strand
// user without SLAVE MONITOR (10.5+) cannot read SHOW ALL SLAVES STATUS: validate falls back to
// Slaves_running and warns that a stopped connection cannot be seen.
func TestMDB_E2E_ReplicaWithoutLogSlaveUpdatesRefused(t *testing.T) {
	src := startMariaDB(t, "src", 1)
	dst := startMySQL(t, "mysql:8.4", "dst", 2, nil)
	src.exec(t, "CREATE DATABASE IF NOT EXISTS app", "CREATE TABLE app.t (id BIGINT PRIMARY KEY, v INT) ENGINE=InnoDB")
	mdbSourceUsers(t, src)
	mdbTargetSetup(t, dst)
	src.exec(t, "CHANGE MASTER 'up' TO MASTER_HOST='127.0.0.1', MASTER_PORT=1, MASTER_USER='x'")
	root := strandCfg{Name: "e2e-mdb-replica-updates", SourceDSN: src.RootDSN, TargetDSN: dst.RootDSN + "strand",
		Include: []string{"app.*"}, Dir: testDir(t)}
	rootPath := root.write(t)
	if out, code := runStrandCLI(t, time.Minute, "validate", "-c", rootPath); code != 0 || !strings.Contains(out, "stopped replication connection") {
		t.Fatalf("validate with a stopped MariaDB connection: exit %d, want 0 with a warning\n%s", code, out)
	}
	src.exec(t, "START SLAVE 'up'")
	out, code := runStrandCLI(t, time.Minute, "validate", "-c", rootPath)
	if code != 3 || !strings.Contains(out, "log_slave_updates=OFF") {
		t.Fatalf("validate on a MariaDB replica without log_slave_updates: exit %d, want 3\n%s", code, out)
	}
	if !mdbAtLeast(t, src.DB, 10, 5) {
		return
	}
	minimal := strandCfg{Name: "e2e-mdb-replica-updates-min", SourceDSN: fmt.Sprintf("strand:%s@tcp(%s)/", mdbPass, src.Addr),
		TargetDSN: fmt.Sprintf("strand:%s@tcp(%s)/strand", mdbPass, dst.Addr), Include: []string{"app.*"}, Dir: testDir(t)}
	minimalPath := minimal.write(t)
	// Running: Slaves_running still shows it, so it is refused even without SLAVE MONITOR.
	if out, code = runStrandCLI(t, time.Minute, "validate", "-c", minimalPath); code != 3 || !strings.Contains(out, "log_slave_updates=OFF") {
		t.Fatalf("validate without SLAVE MONITOR, replication running: exit %d, want 3\n%s", code, out)
	}
	// Stopped: not visible without SLAVE MONITOR, so validate passes with a warning saying so.
	src.exec(t, "STOP SLAVE 'up'")
	out, code = runStrandCLI(t, time.Minute, "validate", "-c", minimalPath)
	if code != 0 || !strings.Contains(out, "SLAVE MONITOR") || !strings.Contains(out, "stopped replication connection") {
		t.Fatalf("validate without SLAVE MONITOR: exit %d, want 0 with a warning\n%s", code, out)
	}
}
