package e2e

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"
)

// Promote rollback, end to end. A promote with no application write on the target is rolled back: the
// source accepts writes again, the target is read-only, and the running pipeline carries the new source
// writes over. A second promote after the rollback works. When the application wrote to the target, the
// rollback is refused (exit 10, the table named, nothing changed) until --force.

func TestPromoteRollback_E2E_MySQL(t *testing.T) {
	seed := seedFromEnv(t)
	src, dst := newPair(t)
	dst.exec(t,
		"CREATE USER 'app'@'%' IDENTIFIED BY 'app'",
		"GRANT SELECT, INSERT, UPDATE, DELETE ON app.* TO 'app'@'%'",
		"SET GLOBAL read_only = ON")
	wl := newWorkload(src.DB, seed)
	wl.Preload(t, 2000)
	wl.Start(4, 2000)

	cfg := strandCfg{Name: "e2e-rollback", SourceDSN: src.RootDSN, TargetDSN: dst.RootDSN + "strand",
		Include: []string{"app.*"}, Exclude: []string{"app.ignored"}, Dir: testDir(t)}
	p := startStrand(t, cfg.write(t))
	waitSynced(t, &cfg, p, 3*time.Minute)
	time.Sleep(3 * time.Second)
	wl.Stop()

	promoteArgs := []string{"promote", "--target", dst.RootDSN + "strand", "--fence", src.RootDSN, "--pipeline", cfg.Name, "--catchup-timeout", "5m"}
	rollbackArgs := []string{"promote", "rollback", "--target", dst.RootDSN + "strand", "--fence", src.RootDSN, "--pipeline", cfg.Name}
	readOnly := func(n *mysqlNode) (ro, sro int) {
		_ = n.DB.QueryRow("SELECT @@GLOBAL.read_only, @@GLOBAL.super_read_only").Scan(&ro, &sro)
		return
	}

	// 1. Promote, no application write, rollback.
	if out, code := runStrandCLI(t, 10*time.Minute, promoteArgs...); code != 0 {
		t.Fatalf("promote: exit %d\n%s\nstrand:\n%s", code, out, p.tail())
	}
	if _, sro := readOnly(src); sro != 1 {
		t.Fatal("source not fenced after promote")
	}
	out, code := runStrandCLI(t, 5*time.Minute, rollbackArgs...)
	if code != 0 || !strings.Contains(out, "rolled back") {
		t.Fatalf("rollback without target writes: exit %d\n%s", code, out)
	}
	if ro, sro := readOnly(src); ro != 0 || sro != 0 {
		t.Fatalf("source still read-only after rollback (read_only=%d super_read_only=%d)", ro, sro)
	}
	if ro, _ := readOnly(dst); ro != 1 {
		t.Fatal("target not read-only after rollback")
	}
	// The pipeline carries on with the source writes.
	wl.Start(4, 2000)
	time.Sleep(5 * time.Second)
	wl.Stop()
	waitCaughtUp(t, src, dst, &cfg, p, 5*time.Minute)

	// 2. Promote again; the application writes the target; rollback refused, then forced.
	if out, code := runStrandCLI(t, 10*time.Minute, promoteArgs...); code != 0 {
		t.Fatalf("second promote: exit %d\n%s\nstrand:\n%s", code, out, p.tail())
	}
	appDB, err := sql.Open("mysql", fmt.Sprintf("app:app@tcp(%s)/app", dst.Addr))
	if err != nil {
		t.Fatal(err)
	}
	defer appDB.Close()
	if _, err := appDB.Exec("INSERT INTO app.events VALUES (-1, 1, 'app')"); err != nil {
		t.Fatalf("application write after promote: %v", err)
	}
	out, code = runStrandCLI(t, 5*time.Minute, rollbackArgs...)
	if code != 10 || !strings.Contains(out, "promote_rollback_target_written") || !strings.Contains(out, "app.events") {
		t.Fatalf("rollback after an application write: exit %d, want 10 naming app.events\n%s", code, out)
	}
	if _, sro := readOnly(src); sro != 1 {
		t.Fatal("refused rollback unfenced the source")
	}
	if ro, _ := readOnly(dst); ro != 0 {
		t.Fatal("refused rollback left the target read-only")
	}
	out, code = runStrandCLI(t, 5*time.Minute, append(rollbackArgs, "--force")...)
	if code != 0 || !strings.Contains(out, "Forced") {
		t.Fatalf("forced rollback: exit %d\n%s", code, out)
	}
	if ro, sro := readOnly(src); ro != 0 || sro != 0 {
		t.Fatal("source still read-only after the forced rollback")
	}
	wl.Start(4, 2000)
	time.Sleep(5 * time.Second)
	wl.Stop()
	waitCaughtUp(t, src, dst, &cfg, p, 5*time.Minute)
	if code := p.stop(t); code != 0 {
		t.Fatalf("strand exit %d\n%s", code, p.tail())
	}
	// The forced rollback left the application row on the target only.
	dst.exec(t, "SET GLOBAL read_only = OFF", "DELETE FROM app.events WHERE id < 0")
	compareFinal(t, src, dst, appTables...)
}

func TestPromoteRollback_E2E_PG(t *testing.T) {
	seed := seedFromEnv(t)
	slot, pub := "strand_rb", "strand_rb_pub"
	src, dst, lsn := setupG2PGPair(t, slot, pub, 20, 50)
	wl := startG2Load(seed, 4, g2PGOp(src.DB))
	time.Sleep(2 * time.Second)

	cfg := strandCfg{Name: "e2e-rollback-pg", SourceKind: "postgres", TargetKind: "postgres",
		SourceDSN: src.DSN, TargetDSN: dst.DSN,
		SourceExtra: fmt.Sprintf(", slot: %s, publication: %s, sequence_sync_interval: 1s", slot, pub),
		Include:     []string{"app.*"}, Dir: testDir(t), Bootstrap: "start_at"}
	p := startStrand(t, cfg.write(t), "--start-at", lsn)
	time.Sleep(10 * time.Second)
	wl.Stop()
	waitPGCaughtUp(t, src, dst, &cfg, p, 5*time.Minute)

	promoteArgs := []string{"promote", "--target", dst.DSN, "--fence", src.DSN, "--pipeline", cfg.Name,
		"--app-role", "app_rw", "--schemas", "app", "--peak-rate", "1", "--sync-interval", "1", "--catchup-timeout", "2m"}
	rollbackArgs := []string{"promote", "rollback", "--target", dst.DSN, "--fence", src.DSN, "--pipeline", cfg.Name,
		"--app-role", "app_rw", "--schemas", "app"}
	appDSN := pgDSNAs(t, dst.DSN, "app_rw", "app")
	sourceWritable := func() error {
		_, err := src.DB.Exec("INSERT INTO app.marker VALUES ($1, 'probe')", time.Now().UnixNano())
		return err
	}

	// 1. Promote, no application write, rollback.
	if out, code := runStrandCLI(t, 5*time.Minute, promoteArgs...); code != 0 {
		t.Fatalf("promote: exit %d\n%s\nstrand:\n%s", code, out, p.tail())
	}
	if sourceWritable() == nil {
		t.Fatal("source not fenced after promote")
	}
	out, code := runStrandCLI(t, 5*time.Minute, rollbackArgs...)
	if code != 0 || !strings.Contains(out, "rolled back") {
		t.Fatalf("rollback without target writes: exit %d\n%s", code, out)
	}
	if err := waitFor(30*time.Second, sourceWritable); err != nil {
		t.Fatalf("source not writable after rollback: %v", err)
	}
	app, err := sql.Open("pgx", appDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	if _, err := app.Exec("INSERT INTO app.marker VALUES (-1, 'app')"); err == nil {
		t.Fatal("application wrote the target after rollback")
	}
	wl = startG2Load(seed+1, 4, g2PGOp(src.DB))
	time.Sleep(5 * time.Second)
	wl.Stop()
	waitPGCaughtUp(t, src, dst, &cfg, p, 5*time.Minute)

	// 2. Promote again; the application writes the target; rollback refused, then forced.
	if out, code := runStrandCLI(t, 5*time.Minute, promoteArgs...); code != 0 {
		t.Fatalf("second promote: exit %d\n%s\nstrand:\n%s", code, out, p.tail())
	}
	if err := waitFor(30*time.Second, func() error { _, err := app.Exec("INSERT INTO app.marker VALUES (-2, 'app')"); return err }); err != nil {
		t.Fatalf("application write after promote: %v", err)
	}
	out, code = runStrandCLI(t, 5*time.Minute, rollbackArgs...)
	if code != 10 || !strings.Contains(out, "promote_rollback_target_written") || !strings.Contains(out, "app.marker") {
		t.Fatalf("rollback after an application write: exit %d, want 10 naming app.marker\n%s", code, out)
	}
	if sourceWritable() == nil {
		t.Fatal("refused rollback unfenced the source")
	}
	out, code = runStrandCLI(t, 5*time.Minute, append(rollbackArgs, "--force")...)
	if code != 0 || !strings.Contains(out, "Forced") {
		t.Fatalf("forced rollback: exit %d\n%s", code, out)
	}
	if err := waitFor(30*time.Second, sourceWritable); err != nil {
		t.Fatalf("source not writable after the forced rollback: %v", err)
	}
	wl = startG2Load(seed+2, 4, g2PGOp(src.DB))
	time.Sleep(5 * time.Second)
	wl.Stop()
	waitPGCaughtUp(t, src, dst, &cfg, p, 5*time.Minute)
	if code := p.stop(t); code != 0 {
		t.Errorf("strand exit %d\n%s", code, p.tail())
	}
	dst.exec(t, "DELETE FROM app.marker WHERE id < 0")
	comparePG(t, src, dst, g2PGTables...)
}

// waitFor retries fn until it succeeds or the timeout passes (a PG configuration reload reaches pooled
// sessions at their next transaction).
func waitFor(timeout time.Duration, fn func() error) error {
	deadline := time.Now().Add(timeout)
	for {
		err := fn()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		time.Sleep(200 * time.Millisecond)
	}
}
