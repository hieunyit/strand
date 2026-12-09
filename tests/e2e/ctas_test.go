package e2e

import (
	"testing"
	"time"
)

// MySQL 8.0.21+ logs CREATE TABLE ... SELECT as one transaction (QUERY "CREATE TABLE ... START TRANSACTION",
// the rows, XID). Strand split it into a DDL transaction and a rows transaction with the same GTID: the rows
// were lost when the process stopped between them, and once Strand skipped a GTID already routed in the run
// they were lost every time. The new table and its rows reach the target, also across a restart.
func TestG1_E2E_CreateTableSelectReachesTarget(t *testing.T) {
	src, dst := newPair(t)
	src.exec(t, "CREATE TABLE app.ctas_src (id BIGINT PRIMARY KEY, v VARCHAR(20))",
		"INSERT INTO app.ctas_src VALUES (1,'a'),(2,'b'),(3,'c')")
	cfg := strandCfg{Name: "e2e-ctas", SourceDSN: src.RootDSN, TargetDSN: dst.RootDSN + "strand",
		Include: []string{"app.*"}, Exclude: []string{"app.ignored"}, Dir: testDir(t)}
	path := cfg.write(t)
	p := startStrand(t, path)
	defer func() {
		if !p.exited() {
			p.kill9()
		}
	}()
	waitSynced(t, &cfg, p, 3*time.Minute)
	src.exec(t, "CREATE TABLE app.ctas_copy (id BIGINT PRIMARY KEY, v VARCHAR(20)) SELECT id, v FROM app.ctas_src")
	waitRows := func(want int) {
		t.Helper()
		deadline := time.Now().Add(time.Minute)
		for {
			var n int
			err := dst.DB.QueryRow("SELECT COUNT(*) FROM app.ctas_copy").Scan(&n)
			if err == nil && n == want {
				return
			}
			if p.exited() {
				t.Fatalf("strand exited (code %d)\n%s", p.exitCode(), p.tail())
			}
			if time.Now().After(deadline) {
				t.Fatalf("app.ctas_copy on the target: %d rows (err %v), want %d\n%s", n, err, want, p.tail())
			}
			time.Sleep(300 * time.Millisecond)
		}
	}
	waitRows(3)
	src.exec(t, "INSERT INTO app.ctas_copy VALUES (4,'d')")
	waitRows(4)
	if p.stop(t) != 0 {
		t.Fatalf("stop\n%s", p.tail())
	}
	p = startStrand(t, path)
	waitSynced(t, &cfg, p, time.Minute)
	src.exec(t, "INSERT INTO app.ctas_copy VALUES (5,'e')")
	waitRows(5)
}
