package promote_test

import (
	"context"
	"strings"
	"sync"
	"testing"

	"strand/internal/exitcode"
	"strand/internal/promote"
)

// Promote had no way back: once the target was opened, returning to the source meant a new pipeline in the
// reverse direction. Rollback unfences the source and holds the target read-only again, but only when the
// target provably took no writes since promote opened it; otherwise exit 10 unless --force.

// rbTarget is a target with write counters, cutover-object undo and session quiescing.
type rbTarget struct {
	*mockTargetDriver
	mu        sync.Mutex
	counters  map[string]int64
	created   map[string]string
	unavail   string
	restarted bool
	undone    []string
	quiesced  int
}

func newRBTarget() *rbTarget {
	return &rbTarget{mockTargetDriver: newMockTargetDriver(), counters: map[string]int64{"app.orders": 10}, created: map[string]string{"app.orders": "1"}}
}

func (t *rbTarget) WriteBaseline(ctx context.Context) (promote.WriteBaseline, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	b := promote.WriteBaseline{Engine: "mock", Unavailable: t.unavail, Tables: map[string]int64{}, Created: map[string]string{}}
	for k, v := range t.counters {
		b.Tables[k] = v
	}
	for k, v := range t.created {
		b.Created[k] = v
	}
	return b, nil
}

func (t *rbTarget) WritesSince(ctx context.Context, base promote.WriteBaseline) (promote.WriteReport, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.restarted {
		return promote.WriteReport{Unprovable: "restarted"}, nil
	}
	r := promote.DiffWriteCounters(base.Tables, t.counters)
	for k, v := range t.created {
		if base.Created[k] != v {
			r.Tables = append(r.Tables, promote.TableWrites{Table: k})
		}
	}
	return r, nil
}

func (t *rbTarget) UndoCutoverObjects(ctx context.Context, triggers, events []string) error {
	t.undone = append(append(t.undone, triggers...), events...)
	return nil
}

func (t *rbTarget) QuiesceWrites(ctx context.Context) error { t.quiesced++; return nil }

func (t *rbTarget) write(table string, n int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.counters[table] += n
}

// rbSource adds Unfence to the mock source.
type rbSource struct {
	*mockSourceDriver
	fenced      bool
	unfences    int
	schedulerOn bool
}

func (s *rbSource) Fence(ctx context.Context) error {
	if err := s.mockSourceDriver.Fence(ctx); err != nil {
		return err
	}
	s.fenced = true
	return nil
}
func (s *rbSource) Unfence(ctx context.Context) error               { s.unfences++; s.fenced = false; return nil }
func (s *rbSource) RestoreEventScheduler(ctx context.Context) error { s.schedulerOn = true; return nil }

func promoteForRollback(t *testing.T, id string, tgt *rbTarget, src *rbSource, store *promote.MemoryStateStore, hook func(p *promote.Promoter)) {
	t.Helper()
	p := promote.NewPromoter(promote.Config{PipelineID: id}, store, src, tgt, nil, nil)
	if hook != nil {
		hook(p)
	}
	prog, err := p.Run(context.Background())
	if err != nil || prog.State != promote.StatePromoted {
		t.Fatalf("promote: %v (%+v)", err, prog)
	}
	if !src.fenced || tgt.readOnly {
		t.Fatalf("after promote: source fenced=%v target read-only=%v", src.fenced, tgt.readOnly)
	}
}

func TestRollbackWithoutTargetWritesUnfencesSourceAndHoldsTarget(t *testing.T) {
	ctx := context.Background()
	tgt, src, store := newRBTarget(), &rbSource{mockSourceDriver: newMockSourceDriver(true)}, promote.NewMemoryStateStore()
	promoteForRollback(t, "rb-clean", tgt, src, store, nil)

	res, err := promote.Rollback(ctx, promote.RollbackConfig{PipelineID: "rb-clean"}, store, src, tgt, nil)
	if err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if src.fenced || src.unfences != 1 {
		t.Fatalf("source still fenced (unfences=%d)", src.unfences)
	}
	if !tgt.readOnly || tgt.quiesced != 1 {
		t.Fatalf("target read-only=%v quiesced=%d, want read-only and quiesced", tgt.readOnly, tgt.quiesced)
	}
	if !res.TargetWasOpen || res.Forced || !res.Writes.Clean() {
		t.Fatalf("result: %+v", res)
	}
	prog, _ := store.LoadProgress(ctx, "rb-clean")
	if prog.State != promote.StateRolledBack || len(prog.CompletedSteps) != 0 {
		t.Fatalf("progress after rollback: %+v", prog)
	}
	if b, _ := store.LoadWriteBaseline(ctx, "rb-clean"); b != nil {
		t.Fatal("baseline kept after rollback")
	}

	// Idempotent: a second rollback only lifts the fence again.
	res, err = promote.Rollback(ctx, promote.RollbackConfig{PipelineID: "rb-clean"}, store, src, tgt, nil)
	if err != nil || !res.AlreadyRolledBack {
		t.Fatalf("second rollback: %+v %v", res, err)
	}

	// A new promote after the rollback runs every step again.
	opens := tgt.openCalls
	promoteForRollback(t, "rb-clean", tgt, src, store, nil)
	if tgt.openCalls != opens+1 {
		t.Fatal("promote after rollback did not open the target again")
	}
}

func TestRollbackRefusedWhenTargetWasWritten(t *testing.T) {
	ctx := context.Background()
	tgt, src, store := newRBTarget(), &rbSource{mockSourceDriver: newMockSourceDriver(true)}, promote.NewMemoryStateStore()
	promoteForRollback(t, "rb-written", tgt, src, store, nil)
	tgt.write("app.orders", 3)
	tgt.write("app.items", 1) // a table with no counter at promote

	_, err := promote.Rollback(ctx, promote.RollbackConfig{PipelineID: "rb-written"}, store, src, tgt, nil)
	if exitcode.GetExitCode(err) != exitcode.NeedsDecision || !strings.Contains(err.Error(), exitcode.ErrPromoteRollbackTargetWritten) {
		t.Fatalf("want exit 10 promote_rollback_target_written, got %v", err)
	}
	for _, want := range []string{"app.orders (3 rows)", "app.items (1 row)", "--force"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error lacks %q: %v", want, err)
		}
	}
	// Refused: nothing changed (source fenced, target open again, promote still recorded).
	if !src.fenced || tgt.readOnly {
		t.Fatalf("refused rollback changed state: source fenced=%v target read-only=%v", src.fenced, tgt.readOnly)
	}
	if prog, _ := store.LoadProgress(ctx, "rb-written"); prog.State != promote.StatePromoted {
		t.Fatalf("progress changed by a refused rollback: %s", prog.State)
	}

	// --force accepts losing them.
	res, err := promote.Rollback(ctx, promote.RollbackConfig{PipelineID: "rb-written", Force: true}, store, src, tgt, nil)
	if err != nil || !res.Forced || len(res.Writes.Tables) != 2 {
		t.Fatalf("forced rollback: %+v %v", res, err)
	}
	if src.fenced || !tgt.readOnly {
		t.Fatal("forced rollback did not unfence the source / hold the target")
	}
}

func TestRollbackRefusedWhenWritesCannotBeProven(t *testing.T) {
	ctx := context.Background()
	for name, setup := range map[string]func(tgt *rbTarget, store *promote.MemoryStateStore){
		"restart": func(tgt *rbTarget, _ *promote.MemoryStateStore) { tgt.restarted = true },
		"no baseline": func(_ *rbTarget, store *promote.MemoryStateStore) {
			_ = store.DeleteWriteBaseline(ctx, "rb-unprovable")
		},
		"counters absent": nil, // set before promote below
	} {
		t.Run(name, func(t *testing.T) {
			tgt, src, store := newRBTarget(), &rbSource{mockSourceDriver: newMockSourceDriver(true)}, promote.NewMemoryStateStore()
			if setup == nil {
				tgt.unavail = "performance_schema is OFF on the target"
			}
			promoteForRollback(t, "rb-unprovable", tgt, src, store, nil)
			if setup != nil {
				setup(tgt, store)
			}
			_, err := promote.Rollback(ctx, promote.RollbackConfig{PipelineID: "rb-unprovable"}, store, src, tgt, nil)
			if exitcode.GetExitCode(err) != exitcode.NeedsDecision || !strings.Contains(err.Error(), "cannot prove") {
				t.Fatalf("want exit 10 'cannot prove', got %v", err)
			}
			if !src.fenced {
				t.Fatal("source unfenced by a refused rollback")
			}
		})
	}
}

// Promote stopped before opening the target (for example waiting for a decision): rollback only lifts the
// fence, no write check is needed.
func TestRollbackOfUnfinishedPromote(t *testing.T) {
	ctx := context.Background()
	tgt, src, store := newRBTarget(), &rbSource{mockSourceDriver: newMockSourceDriver(true)}, promote.NewMemoryStateStore()
	tgt.applyHook = func() error { return context.DeadlineExceeded }
	p := promote.NewPromoter(promote.Config{PipelineID: "rb-early"}, store, src, tgt, nil, nil)
	if _, err := p.Run(ctx); err == nil {
		t.Fatal("promote should stop at catch-up")
	}
	tgt.write("app.orders", 5) // the pipeline was still applying: not an application write
	res, err := promote.Rollback(ctx, promote.RollbackConfig{PipelineID: "rb-early"}, store, src, tgt, nil)
	if err != nil || res.TargetWasOpen || src.fenced {
		t.Fatalf("rollback of unfinished promote: %+v %v (source fenced=%v)", res, err, src.fenced)
	}
}

func TestRollbackUndoesCutoverObjectsAndEventScheduler(t *testing.T) {
	ctx := context.Background()
	tgt, src, store := newRBTarget(), &rbSource{mockSourceDriver: newMockSourceDriver(true)}, promote.NewMemoryStateStore()
	promoteForRollback(t, "rb-objects", tgt, src, store, func(p *promote.Promoter) {
		p.WithBeforeOpenWrites(func(ctx context.Context) error {
			p.RecordCutoverObjects([]string{"app.trg_orders_ai"}, []string{"app.ev_cleanup"}, true)
			return nil
		})
	})
	res, err := promote.Rollback(ctx, promote.RollbackConfig{PipelineID: "rb-objects"}, store, src, tgt, nil)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(tgt.undone, ",") != "app.trg_orders_ai,app.ev_cleanup" || len(res.UndoneTriggers) != 1 || len(res.DisabledEvents) != 1 {
		t.Fatalf("cutover objects not undone: %v %+v", tgt.undone, res)
	}
	if !src.schedulerOn {
		t.Fatal("source event scheduler not turned back on")
	}
}

func TestRollbackWithoutPromote(t *testing.T) {
	tgt, src, store := newRBTarget(), &rbSource{mockSourceDriver: newMockSourceDriver(true)}, promote.NewMemoryStateStore()
	_, err := promote.Rollback(context.Background(), promote.RollbackConfig{PipelineID: "none"}, store, src, tgt, nil)
	if exitcode.GetExitCode(err) != exitcode.Rejected || !strings.Contains(err.Error(), exitcode.ErrPromoteNotFound) {
		t.Fatalf("want exit 3 promote_not_found, got %v", err)
	}
	if tgt.holdCalls != 0 {
		t.Fatal("rollback without promote touched the target")
	}
}

func TestRollbackNeedsReachableSource(t *testing.T) {
	ctx := context.Background()
	tgt, src, store := newRBTarget(), &rbSource{mockSourceDriver: newMockSourceDriver(true)}, promote.NewMemoryStateStore()
	promoteForRollback(t, "rb-down", tgt, src, store, nil)
	src.reachable = false
	holds := tgt.holdCalls
	if _, err := promote.Rollback(ctx, promote.RollbackConfig{PipelineID: "rb-down"}, store, src, tgt, nil); err == nil || !strings.Contains(err.Error(), "unreachable") {
		t.Fatalf("want source unreachable error, got %v", err)
	}
	if tgt.holdCalls != holds || tgt.readOnly {
		t.Fatal("rollback with an unreachable source changed the target")
	}
}

func TestDiffWriteCounters(t *testing.T) {
	r := promote.DiffWriteCounters(map[string]int64{"a.x": 5, "a.y": 2}, map[string]int64{"a.x": 5, "a.y": 4, "a.z": 1})
	if len(r.Tables) != 2 || r.Tables[0].Table != "a.y" || r.Tables[0].Rows != 2 || r.Tables[1].Table != "a.z" || r.Unprovable != "" {
		t.Fatalf("diff: %+v", r)
	}
	if r := promote.DiffWriteCounters(map[string]int64{"a.x": 5}, map[string]int64{"a.x": 1}); r.Unprovable == "" {
		t.Fatal("a counter going down must be unprovable (statistics reset)")
	}
}

// A promote that stopped inside step 5 after OpenWrites ran (crash, or a failed progress save) has the
// target open but open_writes not recorded. Rollback used to skip the write check, unfence the source and
// drop the baseline, so target writes were lost without exit 10.
func TestRollbackChecksWritesWhenPromoteStoppedInsideOpenWrites(t *testing.T) {
	ctx := context.Background()
	tgt, src, store := newRBTarget(), &rbSource{mockSourceDriver: newMockSourceDriver(true)}, promote.NewMemoryStateStore()
	promoteForRollback(t, "rb-step5", tgt, src, store, nil)
	prog, _ := store.LoadProgress(ctx, "rb-step5")
	var steps []promote.PromoteStep
	for _, s := range prog.CompletedSteps {
		if s != promote.StepOpenWrites && s != promote.StepSwitchDNS {
			steps = append(steps, s)
		}
	}
	prog.CompletedSteps, prog.CurrentStep, prog.State = steps, promote.StepOpenWrites, promote.StateValidating
	if err := store.SaveProgress(ctx, prog); err != nil {
		t.Fatal(err)
	}
	tgt.write("app.orders", 5)
	opens := tgt.openCalls

	res, err := promote.Rollback(ctx, promote.RollbackConfig{PipelineID: "rb-step5"}, store, src, tgt, nil)
	if exitcode.GetExitCode(err) != exitcode.NeedsDecision || !strings.Contains(err.Error(), "app.orders") {
		t.Fatalf("rollback with target writes after a promote stopped in step 5: %+v, err %v", res, err)
	}
	if !src.fenced || src.unfences != 0 {
		t.Fatal("source unfenced although the target took writes")
	}
	if !tgt.readOnly || tgt.openCalls != opens {
		t.Fatalf("refused rollback reopened the target (read-only=%v)", tgt.readOnly)
	}
	if b, _ := store.LoadWriteBaseline(ctx, "rb-step5"); b == nil {
		t.Fatal("baseline dropped by a refused rollback")
	}
	res, err = promote.Rollback(ctx, promote.RollbackConfig{PipelineID: "rb-step5", Force: true}, store, src, tgt, nil)
	if err != nil || !res.Forced || !res.TargetWasOpen || src.fenced {
		t.Fatalf("forced rollback: %+v, err %v", res, err)
	}
}

// A promote that stopped in step 5 before recording the baseline (fence check or pre-open hook failed)
// never opened the target: rollback only lifts the fence.
func TestRollbackStoppedBeforeOpenWritesNeedsNoForce(t *testing.T) {
	ctx := context.Background()
	tgt, src, store := newRBTarget(), &rbSource{mockSourceDriver: newMockSourceDriver(true)}, promote.NewMemoryStateStore()
	promoteForRollback(t, "rb-pre5", tgt, src, store, nil)
	prog, _ := store.LoadProgress(ctx, "rb-pre5")
	var steps []promote.PromoteStep
	for _, s := range prog.CompletedSteps {
		if s != promote.StepOpenWrites && s != promote.StepSwitchDNS {
			steps = append(steps, s)
		}
	}
	prog.CompletedSteps, prog.CurrentStep, prog.State = steps, promote.StepOpenWrites, promote.StateValidating
	_ = store.SaveProgress(ctx, prog)
	_ = store.DeleteWriteBaseline(ctx, "rb-pre5")
	res, err := promote.Rollback(ctx, promote.RollbackConfig{PipelineID: "rb-pre5"}, store, src, tgt, nil)
	if err != nil || res.TargetWasOpen || src.fenced {
		t.Fatalf("rollback: %+v, err %v", res, err)
	}
}
