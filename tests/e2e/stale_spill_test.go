package e2e

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A transaction larger than the assembler's in-memory limit (10000 rows) is spilled to
// <spool>/spill/strand-txn-*.spill. After kill -9 the file stayed there for good: the restart reads the
// transaction again from the binlog into a new file and nothing removed the old one.
func TestSpill_E2E_KilledRunLeavesNoSpillFiles(t *testing.T) {
	src, dst := newPair(t)
	src.exec(t, "CREATE TABLE app.nums (n INT PRIMARY KEY)")
	var sb strings.Builder
	sb.WriteString("INSERT INTO app.nums VALUES ")
	for i := 0; i < 30000; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "(%d)", i)
	}
	cfg := strandCfg{Name: "e2e-stale-spill", SourceDSN: src.RootDSN, TargetDSN: dst.RootDSN + "strand",
		Include: []string{"app.*"}, Dir: testDir(t)}
	cfgPath := cfg.write(t)
	p := startStrand(t, cfgPath)
	waitSynced(t, &cfg, p, 3*time.Minute)

	// Hold the target table so the large transaction cannot commit there, then let it arrive.
	ctx := context.Background()
	lock, err := dst.DB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lock.ExecContext(ctx, "LOCK TABLES app.nums WRITE"); err != nil {
		t.Fatal(err)
	}
	src.exec(t, sb.String())
	spillGlob := filepath.Join(cfg.Dir, "state", "spill", "strand-txn-*.spill")
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if m, _ := filepath.Glob(spillGlob); len(m) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the large transaction was never spilled\n%s", p.tail())
		}
		time.Sleep(100 * time.Millisecond)
	}
	p.kill9()
	_, _ = lock.ExecContext(ctx, "UNLOCK TABLES")
	lock.Close()

	p2 := startStrand(t, cfgPath)
	waitCaughtUp(t, src, dst, &cfg, p2, 3*time.Minute)
	if code := p2.stop(t); code != 0 {
		t.Fatalf("exit %d\n%s", code, p2.tail())
	}
	if m, _ := filepath.Glob(spillGlob); len(m) > 0 {
		t.Fatalf("spill files left after the restart caught up: %v", m)
	}
	compareFinal(t, src, dst, "app.nums")
}
