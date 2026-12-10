package pipeline

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"strand/internal/admin"
	"strand/internal/checkpoint"
	"strand/internal/exitcode"
	"strand/internal/model"
)

// adminHandler phục vụ admin socket (02 §10) bằng trạng thái thật của pipeline.
type adminHandler struct {
	p *Pipeline
}

// errNotReady: admin socket mở trước khi scheduler/writer/snapshotter/governor được dựng; lệnh cần
// chúng bị từ chối thay vì nil deref làm chết process (review R12).
var errNotReady = fmt.Errorf("pipeline is starting; try again")

// ready báo các thành phần lệnh admin cần đã dựng xong. p.running được đặt ngay trước log
// "pipeline running", sau khi mọi thành phần (sched, writers, comp, snap, gov) đã khởi tạo (review R12).
func (h *adminHandler) ready() error {
	if !h.p.running.Load() {
		return errNotReady
	}
	return nil
}

func (h *adminHandler) state() string {
	switch {
	case h.p.failed() != nil:
		return "failed"
	case h.p.paused.Load():
		return "paused"
	case h.p.autoSeeding.Load():
		return "bootstrapping"
	case !h.p.running.Load():
		return "starting"
	case h.p.bootstrap.Load(), h.p.verifying.Load():
		return "bootstrapping"
	default:
		return "synced"
	}
}

func (h *adminHandler) Top(ctx context.Context) (*admin.TopInfo, error) {
	p := h.p
	zone := "green"
	if p.retentionRisk.Load() {
		zone = "bootstrap_retention_risk"
	}
	// Top vẫn trả lời lúc "starting" (script chờ trạng thái), chỉ bỏ lag khi scheduler chưa có (review R12).
	lag := 0.0
	if h.ready() == nil {
		lag = p.lagSeconds()
	}
	info := &admin.TopInfo{
		PipelineID: p.id,
		State:      h.state(),
		LagSeconds: lag,
		Throughput: p.throughput.rate(), // row/giây trong cửa sổ gần nhất (review R18)
		Zone:       zone,
	}
	if info.State == "starting" {
		info.StartupStep, info.StartupSeconds = p.startupStep()
	}
	if h.ready() == nil && p.state != nil && p.cfg != nil {
		info.CDCState = "unknown"
		sourceHead := p.sourceHead.Load()
		switch {
		case p.failed() != nil, p.paused.Load(), !p.running.Load(), p.bootstrap.Load():
			info.CDCState = info.State
		case p.sched.Lwd() < p.admitted.Load() || sourceHead == sourceHeadAhead:
			info.CDCState = "catching_up"
		case sourceHead == sourceHeadCaughtUp:
			info.CDCState = "caught_up"
		}
		info.Verification = p.currentVerification()
	}
	// The breaker is built after the admin socket opens; ready() orders the read.
	if h.ready() == nil && p.breakerShown() {
		info.BreakerOpen, info.BreakerReason = true, p.breaker.Reason()
	}
	// pgSignals cũng được dựng sau khi admin socket mở (setupGovernor); ready() sắp thứ tự lần đọc.
	if h.ready() == nil && p.pgSignals != nil {
		if s, ok := p.pgSignals.Last(); ok && s.SlotFound && s.SlotRetainedBytes >= 0 {
			info.SlotWAL = &admin.SlotWAL{RetainedBytes: s.SlotRetainedBytes, KeepBytes: s.MaxSlotWALKeepBytes, Status: s.SlotWALStatus}
		}
	}
	if p.autoSeeding.Load() {
		info.TablesTotal, info.TablesDone = p.autoSeedTotal.Load(), p.autoSeedDone.Load()
		if table := p.autoSeedTable.Load(); table != nil {
			info.SnapshotTables, info.SnapshotTable = []string{*table}, *table
		}
		info.SnapshotRows = p.autoSeedRows.Load()
	} else if total := p.snapTablesTotal.Load(); total > 0 {
		info.TablesTotal, info.TablesDone = total, p.snapTablesDone.Load()
		if running := p.runningSnapshotNames(); len(running) > 0 && info.TablesDone < total {
			info.SnapshotTables = running
			info.SnapshotTable = strings.Join(running, ", ")
		}
		if p.snap != nil {
			info.SnapshotRows = p.snap.RowsFlushed.Load()
		}
		info.SnapshotRowsTotal = p.snapRowsEst.Load()
		info.SnapshotRate = p.snapRate.rate()
		info.Progress, info.ETASeconds = snapshotProgress(info)
	}
	return info, nil
}

// A restarted process may resolve the same include glob to a different set of
// tables, or find a different row key after an offline schema change.
func (p *Pipeline) currentVerification() *admin.VerificationEvidence {
	ev := p.storedOrPendingVerification()
	if pr := p.seedProgress.snapshot(); pr != nil && p.verifying.Load() {
		c := *ev
		c.Progress = pr
		return &c
	}
	return ev
}

func (p *Pipeline) storedOrPendingVerification() *admin.VerificationEvidence {
	scope := p.verificationScope()
	stored := p.state.verification(p.verificationFingerprint())
	if stored != nil && len(stored.Tables) == len(scope) {
		same := true
		for i, table := range scope {
			row := stored.Tables[i]
			if row.Table != table.evidence.Table || row.Method != table.evidence.Method {
				same = false
				break
			}
		}
		if same {
			return stored
		}
	}
	result := &admin.VerificationEvidence{Status: "not_checked"}
	for _, table := range scope {
		result.Tables = append(result.Tables, table.evidence)
	}
	return result
}

func (h *adminHandler) Pause(ctx context.Context) (*admin.PauseResult, error) {
	// Before the instance owns the pipeline it may still exit (pipeline locked); a pause then would be
	// lost, or silently carried into a run the operator did not see start.
	if !h.p.owned.Load() {
		return nil, errNotReady
	}
	h.p.paused.Store(true)
	return &admin.PauseResult{State: "paused", Paused: true}, nil
}

// PauseSnapshot chỉ tạm dừng phần snapshot logic, giữ stream CDC vẫn chạy (02 §10).
func (h *adminHandler) PauseSnapshot(ctx context.Context) (*admin.PauseResult, error) {
	h.p.snapPaused.Store(true)
	return &admin.PauseResult{State: "snapshot_paused", Paused: true}, nil
}

func (h *adminHandler) Resume(ctx context.Context, snapshotOnly bool) (*admin.ResumeResult, error) {
	if snapshotOnly {
		// Chỉ chạy lại snapshot đã dừng bằng `pause --snapshot`; không đổi trạng thái pause của stream.
		h.p.snapPaused.Store(false)
		return &admin.ResumeResult{State: h.state(), SnapshotOnly: true, Resumed: true}, nil
	}
	h.p.pauseMu.Lock()
	h.p.paused.Store(false)
	h.p.pauseCond.Broadcast()
	h.p.pauseMu.Unlock()
	return &admin.ResumeResult{State: h.state(), Resumed: true}, nil
}

func (h *adminHandler) ThrottleSet(ctx context.Context, req admin.Request) (*admin.ThrottleResult, error) {
	// Chỉ báo thành công cho thứ thực sự được thi hành (review R17): soft limit IOPS source, áp cho mọi
	// governor (static dùng chính giá trị này làm nhịp snapshot). IOPS target chưa được thi hành — từ
	// chối thay vì báo đã đặt.
	if err := h.ready(); err != nil {
		return nil, err
	}
	if req.TargetIOPS > 0 {
		return nil, fmt.Errorf("target IOPS limits are not enforced by this version; nothing changed")
	}
	if req.SourceIOPS <= 0 {
		return nil, fmt.Errorf("--source-iops must be > 0")
	}
	// Không có --soft: như các bản trước, giá trị đổi soft limit (hard limit không đổi nóng được) —
	// nhưng phản hồi báo đúng là soft, không còn báo nhầm đã đặt hard.
	h.p.setSoftRate(float64(req.SourceIOPS))
	return &admin.ThrottleResult{SourceIOPSSoft: req.SourceIOPS, SourceIOPSHard: h.p.cfg.Resources.Source.IOPS.Hard}, nil
}

func (h *adminHandler) CheckpointShow(ctx context.Context) (*admin.CheckpointResult, error) {
	p := h.p
	// The socket opens before the target connection and the checkpoint store exist.
	if !p.owned.Load() {
		return nil, errNotReady
	}
	var applied string
	var updated time.Time
	// updated_at đọc dưới dạng epoch micro giây: DSN MySQL của target có thể thiếu parseTime=true, khi đó
	// driver trả TIMESTAMP dạng []byte và Scan vào time.Time lỗi (`strand checkpoint show` hỏng).
	q := "SELECT applied, CAST(UNIX_TIMESTAMP(updated_at) * 1000000 AS SIGNED) FROM _strand_checkpoint WHERE pipeline_id = ?"
	if p.dstEngine == model.EnginePG {
		q = "SELECT applied, (EXTRACT(EPOCH FROM updated_at) * 1000000)::bigint FROM _strand_checkpoint WHERE pipeline_id = $1"
	}
	var micros sql.NullInt64
	err := p.dst.QueryRowContext(ctx, q, p.id).Scan(&applied, &micros)
	if err != nil && err != sql.ErrNoRows {
		return nil, err
	}
	if micros.Valid {
		updated = time.UnixMicro(micros.Int64).UTC()
	}
	all, err := p.store.LoadApplied(ctx)
	if err == nil {
		applied = all.(fmt.Stringer).String()
	}
	return &admin.CheckpointResult{PipelineID: p.id, Epoch: p.epoch, Applied: applied, UpdatedAt: updated}, nil
}

// CheckpointRewind tua tập đã apply về `to` (kiểm gtid_purged), rồi dừng pipeline để
// supervisor khởi động lại và stream lại từ vị trí mới (02 §10).
func (h *adminHandler) CheckpointRewind(ctx context.Context, to string) (*admin.CheckpointResult, error) {
	p := h.p
	if err := h.ready(); err != nil {
		return nil, err
	}
	if p.srcEngine != model.EngineMySQL || p.dstEngine != model.EngineMySQL {
		return nil, fmt.Errorf("checkpoint rewind is supported for MySQL → MySQL pipelines only")
	}
	if p.posMode {
		return nil, rejectBinlogPos("checkpoint rewind")
	}
	set, err := checkpoint.ParseMySQLGTIDSet(to)
	if err != nil || set.String() == "" {
		return nil, fmt.Errorf("invalid GTID set %q: %v", to, err)
	}
	if err := p.checkLogAvailable(ctx, set); err != nil {
		return nil, err
	}
	wasPaused := p.paused.Load()
	p.paused.Store(true)
	p.routeMu.Lock()
	defer p.routeMu.Unlock()
	// A rewind that fails before its commit changes nothing: undo the pause (unless the
	// operator had paused) and restart the compactor, which otherwise stays stopped for
	// good, so the global checkpoint and fence detection stop advancing.
	compStopped, committed := false, false
	defer func() {
		if committed {
			return
		}
		if compStopped {
			p.comp.Start(p.runCtx)
		}
		if !wasPaused {
			p.pauseMu.Lock()
			p.paused.Store(false)
			p.pauseCond.Broadcast()
			p.pauseMu.Unlock()
		}
	}()
	if !p.drain(time.Minute) {
		return nil, fmt.Errorf("rewind: pipeline did not drain")
	}
	p.comp.Stop()
	compStopped = true
	tx, err := p.dst.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, "UPDATE _strand_checkpoint SET applied = ?, updated_at = NOW(6) WHERE pipeline_id = ? AND epoch = ?",
		set.String(), p.id, p.epoch)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return nil, exitcode.New(exitcode.ErrFenced, exitcode.Fenced, "rewind fenced: epoch changed", nil)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE _strand_worker_delta SET applied = '', batch_no = batch_no + 1 WHERE pipeline_id = ? AND epoch = ?",
		p.id, p.epoch); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		// The commit may have applied: neither resume nor restart the compactor on a
		// checkpoint that might already be rewound; restart the pipeline from what is stored.
		committed = true
		go p.fail(fmt.Errorf("checkpoint rewind: commit outcome unknown, restart required: %w", err))
		return nil, err
	}
	committed = true
	p.log.Warn("checkpoint rewound; restarting pipeline", "to", set.String())
	go p.fail(fmt.Errorf("checkpoint rewound to %s: restart required", set.String()))
	return &admin.CheckpointResult{PipelineID: p.id, Epoch: p.epoch, Applied: set.String(), RewoundTo: set.String(), UpdatedAt: time.Now()}, nil
}

// SnapshotAdd: `strand snapshot add --table <t>`.
func (h *adminHandler) SnapshotAdd(ctx context.Context, table string) error {
	if err := h.ready(); err != nil {
		return err
	}
	return h.p.SnapshotAdd(h.p.runCtx, table)
}

// VerifyDelta: `strand verify --mode delta`.
func (h *adminHandler) VerifyDelta(ctx context.Context) (string, error) {
	if err := h.ready(); err != nil {
		return "", err
	}
	return h.p.VerifyDelta(ctx)
}
