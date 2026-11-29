package e2e

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	"strand/internal/checkpoint"
)

// Review P2: a checkpoint rewind that failed after pausing the pipeline and stopping the
// compactor returned the error but left the pipeline paused and the compactor stopped
// for good. A failed rewind must change nothing.
func TestRewind_E2E_FailedRewindLeavesPipelineRunning(t *testing.T) {
	src, dst := newPair(t)
	for _, db := range []*mysqlNode{src, dst} {
		db.exec(t, "CREATE TABLE app.t (id INT PRIMARY KEY, v INT)")
	}
	start := strings.ReplaceAll(src.gtidExecuted(t), "\n", "")
	cfg := strandCfg{Name: "rewind-fail", SourceDSN: src.RootDSN, TargetDSN: dst.RootDSN + "strand",
		Include: []string{"app.t"}, Dir: testDir(t), Bootstrap: "start_at"}
	p := startStrand(t, cfg.write(t), "--start-at", start)
	waitSynced(t, &cfg, p, time.Minute)
	src.exec(t, "INSERT INTO app.t VALUES (1, 1)")
	waitRow(t, dst.DB, 1)

	// The target refuses the rewind's checkpoint UPDATE, after the compactor was stopped.
	set, err := checkpoint.ParseMySQLGTIDSet(start)
	if err != nil {
		t.Fatal(err)
	}
	to := set.String()
	dst.exec(t, "CREATE TRIGGER strand.refuse_rewind BEFORE UPDATE ON strand._strand_checkpoint FOR EACH ROW BEGIN "+
		"IF NEW.applied = '"+to+"' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'test refuses the rewind'; END IF; END")
	if out, code := runStrandCLI(t, 30*time.Second, "checkpoint", "rewind", "--socket", cfg.Socket, "--to", to); code == 0 {
		t.Fatalf("rewind succeeded although the target refused it: %s", out)
	}
	if state, _ := topLag(t, cfg.Socket); state == "paused" {
		t.Fatal("pipeline left paused by a failed rewind")
	}
	var before string
	if err := dst.DB.QueryRow("SELECT updated_at FROM strand._strand_checkpoint WHERE pipeline_id = ?", cfg.Name).Scan(&before); err != nil {
		t.Fatal(err)
	}
	src.exec(t, "INSERT INTO app.t VALUES (2, 2)")
	waitRow(t, dst.DB, 2)
	// The compactor runs again: the global checkpoint row moves past the new change.
	deadline := time.Now().Add(60 * time.Second)
	for {
		var after string
		if err := dst.DB.QueryRow("SELECT updated_at FROM strand._strand_checkpoint WHERE pipeline_id = ?", cfg.Name).Scan(&after); err != nil {
			t.Fatal(err)
		}
		if after != before {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("global checkpoint not compacted after a failed rewind (updated_at stays %s)", before)
		}
		time.Sleep(500 * time.Millisecond)
	}
	if code := p.stop(t); code != 0 {
		t.Fatalf("exit %d\n%s", code, p.tail())
	}
}

func waitRow(t *testing.T, db *sql.DB, id int) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for {
		var n int
		if err := db.QueryRow("SELECT COUNT(*) FROM app.t WHERE id = ?", id).Scan(&n); err == nil && n == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("row %d did not reach the target", id)
		}
		time.Sleep(200 * time.Millisecond)
	}
}
