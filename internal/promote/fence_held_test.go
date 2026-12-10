package promote_test

import (
	"context"
	"database/sql"
	"log/slog"
	"testing"
	"time"

	"strand/internal/promote"
	"strand/internal/testutil"
)

// progressAfterCatchUp: a promote interrupted after step 3 (fence, hold, catch-up done).
func progressAfterCatchUp(t *testing.T, id string) *promote.MemoryStateStore {
	t.Helper()
	store := promote.NewMemoryStateStore()
	if err := store.SaveProgress(context.Background(), &promote.Progress{
		PipelineID: id, State: promote.StatePromoting, CurrentStep: promote.StepSetval,
		CompletedSteps:     []promote.PromoteStep{promote.StepFenceSource, promote.StepHoldReadOnly, promote.StepApplyRemaining},
		SuggestedSequences: map[string]int64{}, UpdatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	return store
}

// A version lookup that fails must not count as "fence held": FenceHeld fails closed.
func TestMySQLFenceHeldFailsClosedWhenSourceCannotBeRead(t *testing.T) {
	db, err := sql.Open("mysql", "root:x@tcp(127.0.0.1:1)/?timeout=1s")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := promote.NewMySQLSourceDriver(db).FenceHeld(ctx); err == nil {
		t.Fatal("FenceHeld = nil for a source that cannot be read")
	}
}

// super_read_only turned off between two promote runs: FenceHeld reports it, and the resumed promote fences
// the source again and repeats the catch-up check before opening the target.
func TestMySQLResumeRefencesWhenSuperReadOnlyTurnedOff(t *testing.T) {
	db := testutil.LegacyMySQL(t, "mysql:8.4")
	ctx := context.Background()
	src := promote.NewMySQLSourceDriver(db)
	if err := src.Fence(ctx); err != nil {
		t.Fatal(err)
	}
	if err := src.FenceHeld(ctx); err != nil {
		t.Fatalf("FenceHeld right after Fence: %v", err)
	}
	// Someone lifts the fence while promote is not running.
	mustExec(t, db, "SET GLOBAL super_read_only = OFF")
	mustExec(t, db, "SET GLOBAL read_only = OFF")
	if err := src.FenceHeld(ctx); err == nil {
		t.Fatal("FenceHeld = nil with super_read_only OFF")
	}

	store := progressAfterCatchUp(t, "p")
	tgt := newMockTargetDriver()
	p := promote.NewPromoter(promote.Config{PipelineID: "p", PeakRate: 1, SyncIntervalSec: 1}, store, src, tgt, nil, slog.Default())
	if _, err := p.Run(ctx); err != nil {
		t.Fatalf("resumed promote: %v", err)
	}
	var sro int
	if err := db.QueryRow("SELECT @@GLOBAL.super_read_only").Scan(&sro); err != nil || sro != 1 {
		t.Fatalf("source super_read_only after the resumed promote = %d, %v (want 1: fenced again)", sro, err)
	}
	if tgt.applyCalls != 1 || tgt.openCalls != 1 {
		t.Fatalf("catch-up calls %d, open calls %d: the catch-up must be checked again after the re-fence", tgt.applyCalls, tgt.openCalls)
	}
}

// PostgreSQL: the fence is server state a superuser can lift between runs (RESET default_transaction_read_only,
// ALTER ROLE ... LOGIN). The resumed promote notices and fences again.
func TestPGResumeRefencesWhenFenceLifted(t *testing.T) {
	srv := sourcePG(t)
	db, _ := newTestDB(t, srv)
	unfenceOnCleanup(t, srv)
	role := createAppRole(t, srv, "app_fh")
	ctx := context.Background()
	src := promote.NewPGSourceDriver(db, role)
	holder, ok := promote.SourceDriver(src).(promote.FenceHolder)
	if !ok {
		t.Fatal("PGSourceDriver cannot confirm its fence (no FenceHeld)")
	}
	if err := src.Fence(ctx); err != nil {
		t.Fatal(err)
	}
	if err := holder.FenceHeld(ctx); err != nil {
		t.Fatalf("FenceHeld right after Fence: %v", err)
	}
	if err := srv.adminExec(ctx, "ALTER ROLE "+role+" LOGIN"); err != nil {
		t.Fatal(err)
	}
	if err := holder.FenceHeld(ctx); err == nil {
		t.Fatal("FenceHeld = nil with the app role able to log in")
	}

	store := progressAfterCatchUp(t, "p")
	tgt := newMockTargetDriver()
	p := promote.NewPromoter(promote.Config{PipelineID: "p", PeakRate: 1, SyncIntervalSec: 1}, store, src, tgt, nil, slog.Default())
	if _, err := p.Run(ctx); err != nil {
		t.Fatalf("resumed promote: %v", err)
	}
	var canLogin bool
	if err := srv.admin.QueryRow("SELECT rolcanlogin FROM pg_roles WHERE rolname = $1", role).Scan(&canLogin); err != nil || canLogin {
		t.Fatalf("app role can log in after the resumed promote: %v, %v (want NOLOGIN again)", canLogin, err)
	}
	if tgt.applyCalls != 1 {
		t.Fatalf("catch-up calls %d: must be checked again after the re-fence", tgt.applyCalls)
	}

	// The server default reset: also a lost fence.
	if err := srv.adminExec(ctx, "ALTER SYSTEM RESET default_transaction_read_only"); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.admin.Exec("SELECT pg_reload_conf()"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for holder.FenceHeld(ctx) == nil {
		if time.Now().After(deadline) {
			t.Fatal("FenceHeld = nil after default_transaction_read_only was reset")
		}
		time.Sleep(100 * time.Millisecond)
	}
}
