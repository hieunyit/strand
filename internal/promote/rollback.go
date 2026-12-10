package promote

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"strand/internal/exitcode"
)

// Promote rollback: undo a promote whose target has not taken application writes. The source is unfenced,
// the target is held read-only again, and the pipeline continues from its checkpoint.
//
// Whether the target took writes since its writes were opened is decided from per-table write counters
// captured just before step 5 (WriteBaseline) and read again at rollback (WritesSince). Writes found, or
// counters that cannot prove there were none (no baseline, server restart, statistics reset, counters
// unavailable), refuse the rollback with exit 10 unless the operator forces it and accepts that those
// target writes are not copied back to the source.

// StateRolledBack: the promote was rolled back; the next promote starts from step 1.
const StateRolledBack State = "rolled_back"

// WriteBaseline is the target's write counters when its writes were about to be opened (promote step 5),
// plus what the cutover changed outside the data (so a rollback can undo it).
type WriteBaseline struct {
	Engine     string    `json:"engine"`
	CapturedAt time.Time `json:"captured_at"`
	// Unavailable: why the counters could not be read (empty when Tables is valid).
	Unavailable string `json:"unavailable,omitempty"`
	// Instance identifies the server (MySQL server_uuid, PG system identifier); StartedAt is its start
	// time. Counters restart from zero with the server, so a different value means "cannot prove".
	Instance  string    `json:"instance,omitempty"`
	StartedAt time.Time `json:"started_at,omitempty"`
	// StatsReset: PG pg_stat_database.stats_reset of the database at capture.
	StatsReset string `json:"stats_reset,omitempty"`
	// Tables: rows inserted + updated + deleted per table ("schema.table"), Strand's own tables excluded.
	Tables map[string]int64 `json:"tables,omitempty"`
	// Created: table → creation time (MySQL CREATE_TIME, PG relfilenode): TRUNCATE and rewrites change it
	// without counting rows.
	Created map[string]string `json:"created,omitempty"`
	// Lost: MySQL performance_schema table instances/handles lost (counters missing for some tables).
	Lost int64 `json:"lost,omitempty"`

	// Cutover objects created on a MySQL target by --objects-post (schema.name), and whether the source
	// event scheduler was on before promote turned it off.
	Triggers               []string `json:"triggers,omitempty"`
	Events                 []string `json:"events,omitempty"`
	SourceEventSchedulerOn bool     `json:"source_event_scheduler_on,omitempty"`
}

// TableWrites is one target table changed since the baseline.
type TableWrites struct {
	Table string `json:"table"`
	Rows  int64  `json:"rows"` // rows inserted + updated + deleted (0 when only the table's existence is new)
}

// WriteReport is the result of WritesSince.
type WriteReport struct {
	Tables []TableWrites `json:"tables,omitempty"`
	// Unprovable: why the counters cannot prove that the target took no writes ("" when they can).
	Unprovable string `json:"unprovable,omitempty"`
}

// Clean reports whether the target provably took no writes.
func (r WriteReport) Clean() bool { return r.Unprovable == "" && len(r.Tables) == 0 }

// Summary: one line for messages, e.g. "app.orders (12 rows), app.items (1 row)".
func (r WriteReport) Summary() string {
	var parts []string
	for _, t := range r.Tables {
		unit := "rows"
		if t.Rows == 1 {
			unit = "row"
		}
		parts = append(parts, fmt.Sprintf("%s (%d %s)", t.Table, t.Rows, unit))
	}
	s := strings.Join(parts, ", ")
	if r.Unprovable != "" {
		if s != "" {
			s += "; "
		}
		s += "cannot prove the absence of other writes: " + r.Unprovable
	}
	return s
}

// WriteTracker is implemented by target drivers that can tell whether the target took writes.
type WriteTracker interface {
	WriteBaseline(ctx context.Context) (WriteBaseline, error)
	WritesSince(ctx context.Context, base WriteBaseline) (WriteReport, error)
}

// WriteQuiescer is implemented by target drivers whose HoldReadOnly leaves in-flight application
// transactions able to commit (PG: REVOKE applies to the next statement). It ends those sessions.
type WriteQuiescer interface {
	QuiesceWrites(ctx context.Context) error
}

// CutoverObjectsUndoer drops the triggers and disables the events --objects-post created on the target:
// with the pipeline applying again they would fire a second time on replicated rows.
type CutoverObjectsUndoer interface {
	UndoCutoverObjects(ctx context.Context, triggers, events []string) error
}

// SourceUnfencer lifts the promote fence on the source.
type SourceUnfencer interface {
	Unfence(ctx context.Context) error
}

// EventSchedulerRestorer turns the source event scheduler back on (promote --objects-post turned it off).
type EventSchedulerRestorer interface {
	RestoreEventScheduler(ctx context.Context) error
}

// BaselineStore keeps the write baseline of a pipeline (table _strand_promote_writes on the target).
type BaselineStore interface {
	SaveWriteBaseline(ctx context.Context, pipelineID string, b WriteBaseline) error
	LoadWriteBaseline(ctx context.Context, pipelineID string) (*WriteBaseline, error)
	DeleteWriteBaseline(ctx context.Context, pipelineID string) error
}

// RollbackConfig configures Rollback.
type RollbackConfig struct {
	PipelineID string
	// Force rolls back even when the target took writes (or that cannot be proven): those writes stay on
	// the target only and are not copied to the source.
	Force bool
}

// RollbackResult describes what Rollback did.
type RollbackResult struct {
	// AlreadyRolledBack: the promote had already been rolled back; the fence was lifted again (idempotent).
	AlreadyRolledBack bool `json:"already_rolled_back"`
	// TargetWasOpen: the promote had opened target writes, or may have (it stopped inside step 5);
	// otherwise it stopped earlier and the rollback only lifted the fence.
	TargetWasOpen bool        `json:"target_was_open"`
	Writes        WriteReport `json:"writes"`
	Forced        bool        `json:"forced"`
	// UndoneTriggers / DisabledEvents: cutover objects removed from the target.
	UndoneTriggers []string `json:"undone_triggers,omitempty"`
	DisabledEvents []string `json:"disabled_events,omitempty"`
	// SourceLogins: what the unfence did with the source application roles (PostgreSQL source).
	SourceLogins *SourceLogins `json:"source_logins,omitempty"`
}

// Rollback undoes a promote: target read-only, write check, cutover objects undone, source unfenced,
// promote progress reset. Re-running it is safe. A refused rollback leaves the target as it was.
func Rollback(ctx context.Context, cfg RollbackConfig, store StateStore, src SourceDriver, tgt TargetDriver, logger *slog.Logger) (RollbackResult, error) {
	if logger == nil {
		logger = slog.Default()
	}
	var res RollbackResult
	progress, err := store.LoadProgress(ctx, cfg.PipelineID)
	if err != nil {
		return res, fmt.Errorf("load promote progress: %w", err)
	}
	if progress == nil {
		return res, exitcode.New(exitcode.ErrPromoteNotFound, exitcode.Rejected,
			fmt.Sprintf("no promote of pipeline %q is recorded on this target (_strand_promote): nothing to roll back", cfg.PipelineID), nil)
	}
	res.AlreadyRolledBack = progress.State == StateRolledBack
	res.TargetWasOpen = !res.AlreadyRolledBack && progress.IsStepCompleted(StepOpenWrites)

	unfencer, ok := src.(SourceUnfencer)
	if src == nil || !ok {
		return res, fmt.Errorf("rollback needs the source (--fence): its fence must be lifted")
	}
	if !src.IsReachable(ctx) {
		return res, fmt.Errorf("source unreachable: rollback lifts the source fence and needs the source; nothing was changed")
	}

	// 1. Target read-only again (as during sync), in-flight application transactions ended.
	if err := tgt.HoldReadOnly(ctx); err != nil {
		return res, fmt.Errorf("hold target read-only: %w", err)
	}
	if q, ok := tgt.(WriteQuiescer); ok {
		if err := q.QuiesceWrites(ctx); err != nil {
			return res, restoreTarget(ctx, tgt, res.TargetWasOpen, fmt.Errorf("end application sessions on the target: %w", err))
		}
	}

	bs, _ := store.(BaselineStore)
	var base *WriteBaseline
	if bs != nil {
		if base, err = bs.LoadWriteBaseline(ctx, cfg.PipelineID); err != nil {
			return res, restoreTarget(ctx, tgt, res.TargetWasOpen, fmt.Errorf("load write baseline: %w", err))
		}
	}

	// A promote that stopped inside step 5 (crash or failed save after OpenWrites, or an OpenWrites that
	// failed part-way) may have opened the target without recording the step: the baseline is saved just
	// before OpenWrites, so its presence means the target may have taken writes. Check them as for an open
	// target, but never reopen it on a refusal (it may never have been opened).
	maybeOpen := !res.AlreadyRolledBack && !res.TargetWasOpen && progress.CurrentStep == StepOpenWrites && base != nil
	if maybeOpen {
		logger.Warn("promote stopped while opening target writes: checking the target for writes as if it had been opened", "pipeline", cfg.PipelineID)
	}

	// 2. Did the target take writes since they were opened?
	if res.TargetWasOpen || maybeOpen {
		res.Writes = writesSince(ctx, tgt, base)
		if !res.Writes.Clean() {
			if !cfg.Force {
				msg := "the target took writes since promote opened it: " + res.Writes.Summary() +
					". Rolling back would leave them on the target only. Move them to the source first, or re-run with --force to accept losing them"
				if res.Writes.Unprovable != "" && len(res.Writes.Tables) == 0 {
					msg = "cannot prove that the target took no writes since promote opened it (" + res.Writes.Unprovable +
						"). Check the target, then re-run with --force to roll back anyway"
				}
				if maybeOpen {
					msg += " (promote stopped while opening the target; it stays read-only)"
				}
				return res, restoreTarget(ctx, tgt, res.TargetWasOpen, exitcode.New(exitcode.ErrPromoteRollbackTargetWritten, exitcode.NeedsDecision, msg, nil))
			}
			res.Forced = true
			logger.Warn("rolling back although the target took writes (--force): they stay on the target only",
				"pipeline", cfg.PipelineID, "writes", res.Writes.Summary())
		}
	}

	if maybeOpen {
		res.TargetWasOpen = true
	}

	// 3. Cutover objects on the target would fire again on replicated rows.
	if base != nil && (len(base.Triggers) > 0 || len(base.Events) > 0) {
		u, ok := tgt.(CutoverObjectsUndoer)
		if !ok {
			return res, fmt.Errorf("the promote created %d trigger(s) and enabled %d event(s) on the target; this target driver cannot undo them", len(base.Triggers), len(base.Events))
		}
		if err := u.UndoCutoverObjects(ctx, base.Triggers, base.Events); err != nil {
			return res, fmt.Errorf("undo cutover objects on the target (target stays read-only; re-run rollback): %w", err)
		}
		res.UndoneTriggers, res.DisabledEvents = base.Triggers, base.Events
	}

	// 4. Source writable again: the roles the fence set NOLOGIN, from the record kept on the target.
	wireFenceRecord(src, store, cfg.PipelineID)
	if err := unfencer.Unfence(ctx); err != nil {
		return res, fmt.Errorf("lift the source fence (target stays read-only; re-run rollback): %w", err)
	}
	if r, ok := src.(SourceLoginReporter); ok {
		l := r.LastSourceLogins()
		res.SourceLogins = &l
		if l.Unknown {
			logger.Warn("no record of the roles the source fence set NOLOGIN (promote by an older Strand): pass them in --source-app-roles to log them in again")
		}
	}
	if base != nil && base.SourceEventSchedulerOn {
		if r, ok := src.(EventSchedulerRestorer); ok {
			if err := r.RestoreEventScheduler(ctx); err != nil {
				logger.Warn("cannot turn the source event scheduler back on; run SET GLOBAL event_scheduler = ON", "error", err)
			}
		}
	}

	// 5. Progress: a later promote starts again from step 1 and re-decides every sequence value.
	if !res.AlreadyRolledBack {
		progress.State = StateRolledBack
		progress.CurrentStep = StepFenceSource
		progress.CompletedSteps = []PromoteStep{}
		progress.SuggestedSequences = map[string]int64{}
		progress.FailoverSummary, progress.DecisionReason = "", ""
		for i := range progress.Sequences {
			s := &progress.Sequences[i]
			s.FinalValue, s.SuggestedValue, s.CurrentValue, s.Decided = 0, 0, 0, false
		}
		progress.UpdatedAt = time.Now()
		if err := store.SaveProgress(ctx, progress); err != nil {
			return res, fmt.Errorf("record the rollback in _strand_promote (source already unfenced; re-run rollback): %w", err)
		}
	}
	if bs != nil && base != nil {
		if err := bs.DeleteWriteBaseline(ctx, cfg.PipelineID); err != nil {
			logger.Warn("cannot delete the write baseline", "error", err)
		}
	}
	return res, nil
}

func writesSince(ctx context.Context, tgt TargetDriver, base *WriteBaseline) WriteReport {
	wt, ok := tgt.(WriteTracker)
	switch {
	case !ok:
		return WriteReport{Unprovable: "this target driver has no write counters"}
	case base == nil:
		return WriteReport{Unprovable: "no write baseline was recorded when promote opened the target (promote by an older Strand, or the record failed)"}
	case base.Unavailable != "":
		return WriteReport{Unprovable: "write counters were unavailable at promote: " + base.Unavailable}
	}
	r, err := wt.WritesSince(ctx, *base)
	if err != nil {
		return WriteReport{Unprovable: "read write counters: " + err.Error()}
	}
	sort.Slice(r.Tables, func(i, j int) bool { return r.Tables[i].Table < r.Tables[j].Table })
	return r
}

// restoreTarget reopens target writes after a refused or failed rollback when the promote had opened
// them, so a refusal changes nothing. It returns cause (with the reopen error, if any).
func restoreTarget(ctx context.Context, tgt TargetDriver, wasOpen bool, cause error) error {
	if !wasOpen {
		return cause
	}
	if err := tgt.OpenWrites(ctx); err != nil {
		return fmt.Errorf("%w (and reopening target writes failed, the target is read-only: %v)", cause, err)
	}
	return cause
}

// DiffWriteCounters compares two counter maps: tables whose counter grew, or that are new with writes.
// A counter that went down means the statistics were reset (cannot prove).
func DiffWriteCounters(base, now map[string]int64) WriteReport {
	var r WriteReport
	for t, n := range now {
		b, had := base[t]
		switch {
		case had && n < b:
			r.Unprovable = fmt.Sprintf("write counter of %s went down (statistics reset)", t)
		case n > b:
			r.Tables = append(r.Tables, TableWrites{Table: t, Rows: n - b})
		}
	}
	sort.Slice(r.Tables, func(i, j int) bool { return r.Tables[i].Table < r.Tables[j].Table })
	return r
}

// diffCreated adds the tables created, recreated (TRUNCATE, rewrite) or dropped since the baseline.
func diffCreated(r WriteReport, base, now map[string]string) WriteReport {
	for t, c := range now {
		if old, ok := base[t]; !ok || old != c {
			r = addTable(r, t)
		}
	}
	for t := range base {
		if _, ok := now[t]; !ok {
			r = addTable(r, t)
		}
	}
	sort.Slice(r.Tables, func(i, j int) bool { return r.Tables[i].Table < r.Tables[j].Table })
	return r
}

// addTable reports t as written (DDL: created, recreated or dropped) unless already listed.
func addTable(r WriteReport, t string) WriteReport {
	for _, w := range r.Tables {
		if w.Table == t {
			return r
		}
	}
	r.Tables = append(r.Tables, TableWrites{Table: t})
	return r
}

// RollbackLinePrefix starts the one-line JSON report `strand promote rollback` prints on stdout (for Web).
const RollbackLinePrefix = "STRAND_PROMOTE_ROLLBACK "

// RollbackReport is the machine-readable result of a rollback run. It carries no DSN or secret.
type RollbackReport struct {
	OK      bool           `json:"ok"`
	Code    string         `json:"code,omitempty"` // exit code name when refused or failed
	Message string         `json:"message,omitempty"`
	Result  RollbackResult `json:"result"`
}

// Line returns RollbackLinePrefix + JSON.
func (r RollbackReport) Line() string {
	b, _ := json.Marshal(r)
	return RollbackLinePrefix + string(b)
}

// ParseRollbackReport finds the last report line in the output of `strand promote rollback`.
func ParseRollbackReport(out string) (RollbackReport, bool) {
	var rep RollbackReport
	found := false
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if rest, ok := strings.CutPrefix(line, RollbackLinePrefix); ok {
			var r RollbackReport
			if json.Unmarshal([]byte(rest), &r) == nil {
				rep, found = r, true
			}
		}
	}
	return rep, found
}
