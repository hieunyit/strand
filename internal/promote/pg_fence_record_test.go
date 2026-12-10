package promote_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"strand/internal/promote"
)

func roleCanLogin(t *testing.T, s *pgServer, role string) bool {
	t.Helper()
	var ok bool
	if err := s.admin.QueryRow("SELECT rolcanlogin FROM pg_roles WHERE rolname = $1", role).Scan(&ok); err != nil {
		t.Fatal(err)
	}
	return ok
}

// Rollback restores the logins the PG fence took away, from the record promote kept on the target: the
// operator need not repeat --source-app-roles, and a role that was NOLOGIN before promote stays NOLOGIN
// even when it is repeated.
func TestPGRollbackRestoresRecordedLogins(t *testing.T) {
	ctx := context.Background()
	s := sourcePG(t)
	unfenceOnCleanup(t, s)
	db, _ := newTestDB(t, s)
	app := createAppRole(t, s, "rec_app")
	locked := createAppRole(t, s, "rec_locked")
	if err := s.adminExec(ctx, "ALTER ROLE "+locked+" NOLOGIN"); err != nil {
		t.Fatal(err)
	}
	// The record is kept in the promote state on the target.
	tdb, _ := newTestDB(t, targetPG(t))
	store := promote.NewPGStateStore(tdb)
	cfg := promote.Config{PipelineID: "rec", PeakRate: 1, SyncIntervalSec: 1}
	p := promote.NewPromoter(cfg, store, promote.NewPGSourceDriver(db, app, locked), newMockTargetDriver(), nil, slog.Default())
	if _, err := p.Run(ctx); err != nil {
		t.Fatalf("promote: %v", err)
	}
	if roleCanLogin(t, s, app) || roleCanLogin(t, s, locked) {
		t.Fatal("fence left an application role able to log in")
	}

	// Rollback names only the role that was locked before promote.
	res, err := promote.Rollback(ctx, promote.RollbackConfig{PipelineID: "rec", Force: true}, store,
		promote.NewPGSourceDriver(db, locked), newMockTargetDriver(), slog.Default())
	if err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if !roleCanLogin(t, s, app) {
		t.Error("rollback did not give LOGIN back to the role the fence set NOLOGIN (not repeated on the command line)")
	}
	if roleCanLogin(t, s, locked) {
		t.Error("rollback gave LOGIN to a role that was NOLOGIN before promote")
	}
	raw, _ := json.Marshal(res)
	if !strings.Contains(string(raw), `"restored":["`+app+`"]`) || !strings.Contains(string(raw), `"kept_nologin":["`+locked+`"]`) {
		t.Errorf("rollback result does not report the logins: %s", raw)
	}

	// A promote recorded by an older Strand (no fence record) rolled back without --source-app-roles: the
	// result must say the logins are unknown instead of claiming the source is back.
	old := promote.NewMemoryStateStore()
	if err := old.SaveProgress(ctx, &promote.Progress{PipelineID: "old", State: promote.StatePromoting,
		CurrentStep: promote.StepHoldReadOnly, CompletedSteps: []promote.PromoteStep{promote.StepFenceSource},
		SuggestedSequences: map[string]int64{}, UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	res, err = promote.Rollback(ctx, promote.RollbackConfig{PipelineID: "old"}, old, promote.NewPGSourceDriver(db), newMockTargetDriver(), slog.Default())
	if err != nil {
		t.Fatalf("rollback without a record: %v", err)
	}
	if raw, _ := json.Marshal(res); !strings.Contains(string(raw), `"unknown":true`) {
		t.Errorf("rollback without a fence record nor --source-app-roles does not flag the logins as unknown: %s", raw)
	}
}
