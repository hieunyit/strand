package e2e

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"strand/internal/admin"
)

// copyTable copies every row of table from one server to another (same schema on both).
func copyTable(t *testing.T, from, to *sql.DB, table string) {
	t.Helper()
	rows, err := from.Query("SELECT * FROM " + table)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	ph := strings.TrimSuffix(strings.Repeat("?,", len(cols)), ",")
	for rows.Next() {
		vals := make([]sql.RawBytes, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		args := make([]any, len(cols))
		for i, v := range vals {
			if v != nil {
				args[i] = string(v)
			}
		}
		if _, err := to.Exec("INSERT INTO "+table+" VALUES ("+ph+")", args...); err != nil {
			t.Fatal(err)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}

// After a seed (or --start-at) the pipeline stays "bootstrapping" with data verification not_checked until
// its own post-seed verification ends: a sample pass, the post-seed window (30 minutes by default), then
// the keys changed meanwhile. A `strand verify --mode full` of every table that found no difference did not
// count. It now tells the running pipeline, which skips the sample and the window and only checks the keys
// changed since, so it reaches synced without waiting out the window.
func TestP1_E2E_FullVerifyCompletesPostSeedVerification(t *testing.T) {
	src, dst := newPair(t)
	wl := newWorkload(src.DB, 1)
	wl.Preload(t, 3000)
	copyTable(t, src.DB, dst.DB, "app.accounts")
	g := strings.ReplaceAll(src.gtidExecuted(t), "\n", "")
	cfg := strandCfg{Name: "e2e-full-postseed", SourceDSN: src.RootDSN, TargetDSN: dst.RootDSN + "strand",
		Include: []string{"app.accounts"}, Dir: testDir(t), Bootstrap: "start_at", PostSeedWindow: "2h"}
	path := cfg.write(t)
	p := startStrand(t, path, "--start-at", g)
	defer func() {
		if !p.exited() {
			p.kill9()
		}
	}()
	waitStrandLog(t, p, "post-seed verify started", 3*time.Minute)
	// Changes while the pipeline waits out its window, before and during the full verify.
	src.exec(t, "UPDATE app.accounts SET balance = balance + 1 WHERE id <= 50")
	time.Sleep(5 * time.Second)
	if pipelineSynced(cfg.Socket) {
		t.Fatal("synced before the 2h post-seed window: the test does not exercise the window")
	}
	// The verification evidence says where post-seed verification is (Web, strand top).
	deadline := time.Now().Add(2 * time.Minute)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		top, err := admin.NewClient(cfg.Socket).Top(ctx)
		cancel()
		if err == nil && top.Verification != nil && top.Verification.Progress != nil && top.Verification.Progress.Phase == "window" {
			if until := time.Until(top.Verification.Progress.WindowEndsAt); until < 100*time.Minute || until > 2*time.Hour {
				t.Fatalf("window ends in %s, want about 2h", until)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no window progress in top: %+v (err %v)", top, err)
		}
		time.Sleep(time.Second)
	}

	out, code := runStrandCLI(t, 10*time.Minute, "verify", "-c", path, "--mode", "full")
	if code != 0 || !strings.Contains(out, "pipeline: post-seed verification now checks only the rows changed") {
		t.Fatalf("full verify: exit %d\n%s", code, out)
	}
	src.exec(t, "UPDATE app.accounts SET balance = balance + 1 WHERE id BETWEEN 51 AND 60")
	waitSynced(t, &cfg, p, 3*time.Minute)
	waitStrandLog(t, p, "post-seed verification finished", time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if top, err := admin.NewClient(cfg.Socket).Top(ctx); err != nil || top.Verification == nil || top.Verification.Progress != nil || top.Verification.Status != "checked" {
		t.Fatalf("verification after synced: %+v, err %v", top.Verification, err)
	}
	cancel()
	if !strings.Contains(p.output.String(), `"verification":"checked"`) {
		t.Fatalf("post-seed verification did not end ok\n%s", p.tail())
	}

	// A full verify when nothing is pending changes nothing and still succeeds.
	out, code = runStrandCLI(t, 10*time.Minute, "verify", "-c", path, "--mode", "full")
	if code != 0 || strings.Contains(out, "pipeline: ") {
		t.Fatalf("full verify after synced: exit %d\n%s", code, out)
	}
	if code := p.stop(t); code != 0 {
		t.Fatalf("stop: exit %d\n%s", code, p.tail())
	}
}
