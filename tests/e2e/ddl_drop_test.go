package e2e

import (
	"strings"
	"testing"
	"time"
)

// DROP TABLE of a pipeline table followed at once by CREATE TABLE with the same columns: the source schema
// matches the target again when strand handles the DROP, but the target still holds the old rows. Strand must
// stop (exit 10) until the table is dropped on the target, then go on and copy only the new rows.
func TestDDL_E2E_DropRecreateStopsUntilTargetDropped(t *testing.T) {
	src := startMySQL(t, mysqlImage("source"), "src", 1, nil)
	dst := startMySQL(t, mysqlImage("target"), "dst", 2, nil)
	createSchema(t, src, dst)
	const ddl = "CREATE TABLE app.dropme (id BIGINT PRIMARY KEY, v VARCHAR(20) NOT NULL)"
	src.exec(t, ddl)
	dst.exec(t, ddl)
	for i := 1; i <= 200; i++ {
		src.exec(t, "INSERT INTO app.dropme VALUES ("+itoa(i)+", 'old')")
	}

	dst.exec(t, "CREATE DATABASE IF NOT EXISTS strand")
	cfg := strandCfg{Name: "e2e-ddl-drop", CreateSchema: "off", SourceDSN: src.RootDSN, TargetDSN: dst.RootDSN + "strand",
		Include: []string{"app.*"}, Dir: testDir(t)}
	p := startStrand(t, cfg.write(t))
	waitSynced(t, &cfg, p, 3*time.Minute)
	waitCaughtUp(t, src, dst, &cfg, p, 3*time.Minute)
	compareFinal(t, src, dst, "app.dropme")

	src.exec(t, "DROP TABLE app.dropme")
	src.exec(t, ddl)
	src.exec(t, "INSERT INTO app.dropme VALUES (1000, 'new')")
	deadline := time.Now().Add(2 * time.Minute)
	for !p.exited() && time.Now().Before(deadline) {
		time.Sleep(200 * time.Millisecond)
	}
	if !p.exited() || p.exitCode() != 10 || !strings.Contains(p.output.String(), "drops pipeline table app.dropme") {
		t.Fatalf("DROP + CREATE on source: want exit 10 naming app.dropme (target keeps the 200 old rows otherwise)\n%s", p.tail())
	}
	// Restart while the target still has the old table: still stops.
	p2 := startStrand(t, cfg.write(t))
	if c := p2.exitCode(); c != 10 {
		t.Fatalf("restart before the target drop: exit %d, want 10\n%s", c, p2.tail())
	}

	// DBA drops the table on the target: the DROP passes, the CREATE then asks for the table on the target.
	dst.exec(t, "DROP TABLE app.dropme")
	p3 := startStrand(t, cfg.write(t))
	if c := p3.exitCode(); c != 10 || !strings.Contains(p3.output.String(), "app.dropme does not exist on target") {
		t.Fatalf("after the target drop: want exit 10 for the CREATE, got %d\n%s", c, p3.tail())
	}
	dst.exec(t, ddl)
	p4 := startStrand(t, cfg.write(t))
	waitCaughtUp(t, src, dst, &cfg, p4, 3*time.Minute)
	if code := p4.stop(t); code != 0 {
		t.Fatalf("exit %d\n%s", code, p4.tail())
	}
	compareFinal(t, src, dst, "app.dropme")
}
