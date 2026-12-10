package promote

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"time"

	"strand/internal/exitcode"
)

var errCatchUpSourceUnavailable = errors.New("source unavailable for catch-up verification")

// Promoter điều khiển quy trình 6 bước promote theo spec/02 §8 và spec/05 §5.
type Promoter struct {
	cfg          Config
	stateStore   StateStore
	sourceDriver SourceDriver
	targetDriver TargetDriver
	logger       *slog.Logger
	sequences    []SequenceInfo
	autoInc      []AutoIncCounter // counter AUTO_INCREMENT của source MySQL, đọc sau fence ở bước 4
	beforeOpen   func(ctx context.Context) error
	cutover      WriteBaseline // cutover objects recorded by the before-open hook (Triggers, Events, SourceEventSchedulerOn)
}

// RecordCutoverObjects notes what the before-open hook changed outside the data (triggers created and events
// enabled on the target, the source event scheduler turned off), so a rollback can undo it.
func (p *Promoter) RecordCutoverObjects(triggers, events []string, sourceEventSchedulerOn bool) {
	p.cutover.Triggers = append([]string(nil), triggers...)
	p.cutover.Events = append([]string(nil), events...)
	p.cutover.SourceEventSchedulerOn = sourceEventSchedulerOn
}

// recordWriteBaseline saves the target's write counters (and the cutover objects) just before step 5 opens
// writes, for promote rollback. Failing to record it does not stop the promote: a later rollback then cannot
// prove the target took no writes and needs --force.
func (p *Promoter) recordWriteBaseline(ctx context.Context) {
	bs, ok := p.stateStore.(BaselineStore)
	if !ok {
		return
	}
	var b WriteBaseline
	if wt, ok := p.targetDriver.(WriteTracker); ok {
		var err error
		if b, err = wt.WriteBaseline(ctx); err != nil {
			b = WriteBaseline{Unavailable: err.Error()}
		}
	} else {
		b.Unavailable = "the target driver has no write counters"
	}
	b.CapturedAt = time.Now().UTC()
	b.Triggers, b.Events, b.SourceEventSchedulerOn = p.cutover.Triggers, p.cutover.Events, p.cutover.SourceEventSchedulerOn
	// A re-run without the hook (or before it ran) keeps what an earlier run recorded.
	if old, err := bs.LoadWriteBaseline(ctx, p.cfg.PipelineID); err == nil && old != nil {
		b.Triggers = unionStrings(old.Triggers, b.Triggers)
		b.Events = unionStrings(old.Events, b.Events)
		b.SourceEventSchedulerOn = b.SourceEventSchedulerOn || old.SourceEventSchedulerOn
	}
	if b.Unavailable != "" {
		p.logger.Warn("cannot read the target write counters: a later promote rollback will need --force", "reason", b.Unavailable)
	}
	if err := bs.SaveWriteBaseline(ctx, p.cfg.PipelineID, b); err != nil {
		p.logger.Warn("cannot record the target write baseline: a later promote rollback will need --force", "error", err)
	}
}

func unionStrings(a, b []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range append(append([]string(nil), a...), b...) {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// WithBeforeOpenWrites đăng ký hook chạy ngay trước khi mở quyền ghi ở bước 5 (sau catch-up và setval), ví dụ
// tạo trigger và bật event trên target. Hook lỗi thì promote dừng, target vẫn read-only, chạy lại sẽ tiếp từ bước 5.
func (p *Promoter) WithBeforeOpenWrites(fn func(ctx context.Context) error) *Promoter {
	p.beforeOpen = fn
	return p
}

// NewPromoter khởi tạo Promoter.
func NewPromoter(
	cfg Config,
	stateStore StateStore,
	sourceDriver SourceDriver,
	targetDriver TargetDriver,
	sequences []SequenceInfo,
	logger *slog.Logger,
) *Promoter {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.PeakRate <= 0 {
		cfg.PeakRate = 1000 // Mặc định r_peak
	}
	if cfg.SyncIntervalSec <= 0 {
		cfg.SyncIntervalSec = 5 // Mặc định Delta t_sync
	}
	if cfg.SequenceOverrides == nil {
		cfg.SequenceOverrides = make(map[string]int64)
	}
	return &Promoter{
		cfg:          cfg,
		stateStore:   stateStore,
		sourceDriver: sourceDriver,
		targetDriver: targetDriver,
		sequences:    sequences,
		logger:       logger,
	}
}

func findSequenceOverride(overrides map[string]int64, name string) (int64, bool) {
	if overrides == nil {
		return 0, false
	}
	if v, ok := overrides[name]; ok {
		return v, true
	}
	if idx := strings.Index(name, "."); idx != -1 {
		if v, ok := overrides[name[idx+1:]]; ok {
			return v, true
		}
	} else {
		if v, ok := overrides["public."+name]; ok {
			return v, true
		}
	}
	return 0, false
}

// mergeSequences lấy danh sách sequence vừa khám phá (fresh) làm chuẩn và giữ lại phần trạng thái
// đã lưu (LastSyncedValue, giá trị đã chốt, gợi ý) theo tên. fresh rỗng thì giữ nguyên danh sách đã lưu.
func mergeSequences(saved, fresh []SequenceInfo) []SequenceInfo {
	if len(fresh) == 0 {
		return saved
	}
	byName := make(map[string]SequenceInfo, len(saved))
	for _, s := range saved {
		byName[s.Name] = s
	}
	out := make([]SequenceInfo, len(fresh))
	for i, f := range fresh {
		if s, ok := byName[f.Name]; ok {
			// CacheSize: lấy giá trị lớn hơn (thận trọng). Bản đã lưu do đồng bộ định kỳ ghi đọc từ SOURCE,
			// bản vừa khám phá thường đọc từ target; margin phải theo CACHE của source (xem MergeSourceCache).
			if s.CacheSize > f.CacheSize {
				f.CacheSize = s.CacheSize
			}
			f.LastSyncedValue = further(f, f.LastSyncedValue, s.LastSyncedValue)
			f.FinalValue = further(f, f.FinalValue, s.FinalValue)
			f.Decided = f.Decided || s.Decided
			if f.SuggestedValue == 0 {
				f.SuggestedValue = s.SuggestedValue
			}
			if f.CurrentValue == 0 {
				f.CurrentValue = s.CurrentValue
			}
		}
		out[i] = f
	}
	return out
}

// sourceHasNoSequences: source không có sequence (MySQL), xem SequencelessSource.
func (p *Promoter) sourceHasNoSequences() bool {
	sl, ok := p.sourceDriver.(SequencelessSource)
	return ok && !sl.HasSequences()
}

// feedsBase trả giá trị xa nhất (theo chiều của sequence) đã dùng ở các cột target mà sequence độc lập
// cấp giá trị: max(cột) với sequence tăng, min(cột) với sequence giảm dần. found = false khi sequence
// không cấp cho cột nào (hoặc mọi cột đều rỗng với sequence giảm dần).
func (p *Promoter) feedsBase(ctx context.Context, seq SequenceInfo) (base int64, found bool, err error) {
	for _, f := range seq.Feeds {
		var v int64
		if isDescending(seq) {
			mf, ok := p.targetDriver.(ColumnMinFinder)
			if !ok {
				return 0, false, fmt.Errorf("target driver cannot read min(%s.%s) for descending sequence %s", f.Table, f.Column, seq.Name)
			}
			if v, err = mf.FindColumnMin(ctx, f.Table, f.Column); err != nil {
				return 0, false, fmt.Errorf("find min column for %s.%s: %w", f.Table, f.Column, err)
			}
		} else if v, err = p.targetDriver.FindColumnMax(ctx, f.Table, f.Column); err != nil {
			return 0, false, fmt.Errorf("find max column for %s.%s: %w", f.Table, f.Column, err)
		}
		if !found {
			base, found = v, true
			continue
		}
		base = further(seq, base, v)
	}
	return base, found, nil
}

// MergeSourceCache đặt CacheSize của từng sequence target thành max(CACHE ở target, CACHE ở source) theo
// tên. Margin (02 §8) bù cho các giá trị mà session ở SOURCE đã giữ trong cache nhưng chưa ghi xuống
// cột, nên phải dùng CACHE của source; lấy max với target cho thận trọng. Sequence không có bản cùng tên
// ở source giữ nguyên CACHE của target.
func MergeSourceCache(target, source []SequenceInfo) []SequenceInfo {
	cache := make(map[string]int64, len(source))
	for _, s := range source {
		cache[s.Name] = s.CacheSize
	}
	out := make([]SequenceInfo, len(target))
	for i, t := range target {
		if c, ok := cache[t.Name]; ok && c > t.CacheSize {
			t.CacheSize = c
		}
		out[i] = t
	}
	return out
}

// SortedSequenceNames trả tên các sequence trong m theo thứ tự tăng dần, để in gợi ý ổn định.
func SortedSequenceNames(m map[string]int64) []string {
	names := make([]string, 0, len(m))
	for n := range m {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// suggestion là giá trị gợi ý cho sequence độc lập khi phải hỏi người vận hành: lần đồng bộ cuối +
// margin, nhưng không bao giờ phía sau max (giảm dần: min) của các cột target mà sequence cấp giá trị
// + margin. Đồng bộ định kỳ last_value chỉ chạy với source PG (pipeline.startSequenceSync); với source
// MySQL LastSyncedValue luôn là 0, nên "lần đồng bộ cuối + margin" có thể thấp hơn giá trị đã dùng.
// Đọc cột target lỗi thì chỉ cảnh báo và giữ phần lần đồng bộ cuối.
func (p *Promoter) suggestion(ctx context.Context, seq SequenceInfo, margin int64) int64 {
	suggested := stepAhead(seq, seq.LastSyncedValue, margin)
	base, found, err := p.feedsBase(ctx, seq)
	if err != nil {
		p.logger.Warn("cannot read the target columns fed by an independent sequence; suggestion uses the last sync only",
			"sequence", seq.Name, "error", err)
		return suggested
	}
	if found {
		suggested = further(seq, suggested, stepAhead(seq, base, margin))
	}
	return suggested
}

// suggestIndependentSequences ghi giá trị gợi ý (xem suggestion) cho các sequence độc lập chưa có giá
// trị do người vận hành chỉ định, để in ra cùng lúc dừng hỏi. Source không có sequence (MySQL) thì bỏ
// qua: bước 4 tự lấy giá trị từ các cột target, người vận hành không cần chỉ định.
func (p *Promoter) suggestIndependentSequences(ctx context.Context, progress *Progress) {
	if p.sourceHasNoSequences() {
		return
	}
	for i, seq := range progress.Sequences {
		if seq.Type != SequenceTypeIndependent || seq.Decided {
			continue
		}
		if _, ok := findSequenceOverride(p.cfg.SequenceOverrides, seq.Name); ok {
			continue
		}
		margin := CalculateMargin(seq.CacheSize, seq.IncrementBy, p.cfg.PeakRate, p.cfg.SyncIntervalSec)
		suggested := p.suggestion(ctx, seq, margin)
		progress.SuggestedSequences[seq.Name] = suggested
		progress.Sequences[i].SuggestedValue = suggested
	}
}

// Run thực thi quy trình promote 6 bước theo spec/02 §8:
// 1. Fence source cũ
// 2. Giữ target read-only
// 3. Apply nốt phần log còn lại
// 4. Chạy setval cho mọi sequence và identity
// 5. Mở quyền ghi
// 6. Chuyển DNS hoặc VIP
func (p *Promoter) Run(ctx context.Context) (*Progress, error) {
	// Nạp hoặc khởi tạo tiến trình promote. Dry-run không được ghi vào target, kể cả CREATE TABLE
	// _strand_promote mà LoadProgress của DBStateStore làm (review R31): dùng bản nạp chỉ-đọc.
	load := p.stateStore.LoadProgress
	if ro, ok := p.stateStore.(ReadOnlyProgressLoader); ok && p.cfg.DryRun {
		load = ro.LoadProgressReadOnly
	}
	progress, err := load(ctx, p.cfg.PipelineID)
	if err != nil {
		return nil, fmt.Errorf("load promote progress: %w", err)
	}

	if progress == nil {
		progress = &Progress{
			PipelineID:         p.cfg.PipelineID,
			State:              StatePromoting,
			CurrentStep:        StepFenceSource,
			CompletedSteps:     make([]PromoteStep, 0),
			Sequences:          p.sequences,
			SuggestedSequences: make(map[string]int64),
			UpdatedAt:          time.Now(),
		}
	} else if progress.State == StateRolledBack {
		// Rolled back earlier: Rollback cleared the steps and the decided sequence values; start again.
		p.logger.Info("starting a new promote after a rollback", "pipeline", progress.PipelineID)
		progress.Sequences = mergeSequences(progress.Sequences, p.sequences)
		if progress.SuggestedSequences == nil {
			progress.SuggestedSequences = make(map[string]int64)
		}
		progress.State = StatePromoting
	} else {
		p.logger.Info("resuming promote from interrupted step",
			"pipeline", progress.PipelineID,
			"current_step", progress.CurrentStep,
			"completed_steps", progress.CompletedSteps,
		)
		// Danh sách sequence vừa khám phá là chuẩn; giữ lại phần đã lưu (lần đồng bộ cuối, giá trị đã chốt).
		progress.Sequences = mergeSequences(progress.Sequences, p.sequences)
		if progress.SuggestedSequences == nil {
			progress.SuggestedSequences = make(map[string]int64)
		}
		progress.State = StatePromoting
	}

	// Chế độ DryRun: chỉ in kế hoạch và kiểm tra, không thay đổi DB
	if p.cfg.DryRun {
		p.logger.Info("dry-run mode: plan promote without modifying databases")
		return progress, nil
	}

	wireFenceRecord(p.sourceDriver, p.stateStore, p.cfg.PipelineID)

	// Fence cần giữ khóa (MySQL FTWRL): bước fence đã đánh dấu xong ở lần chạy trước nhưng khóa đã nhả khi
	// tiến trình đó thoát → fence lại trước khi đi tiếp (Fence idempotent).
	if holder, ok := p.sourceDriver.(FenceHolder); ok && progress.IsStepCompleted(StepFenceSource) && !p.cfg.SourceFencedExternally {
		if herr := holder.FenceHeld(ctx); herr != nil {
			if !p.sourceDriver.IsReachable(ctx) {
				// Source gone: nothing to fence. Step 3 stops for the operator, and steps 4 and 5 refuse to open
				// the target while the fence cannot be confirmed (fail closed).
				p.logger.Warn("source unreachable on resume: cannot confirm or restore its fence", "reason", herr)
			} else {
				p.logger.Warn("source fence is not held (released or turned off since the last run); fencing again", "reason", herr)
				if err := p.sourceDriver.Fence(ctx); err != nil {
					return progress, fmt.Errorf("re-fence source on resume failed: %w", err)
				}
				// The source may have taken writes while unfenced: check the catch-up and the sequences again
				// (setval never lowers a sequence).
				if !progress.IsStepCompleted(StepOpenWrites) {
					progress.CompletedSteps = slices.DeleteFunc(progress.CompletedSteps, func(s PromoteStep) bool {
						return s == StepApplyRemaining || s == StepSetval
					})
				}
			}
		}
	}

	// spec: 02 §8 Bước 1: Fence source cũ
	if !progress.IsStepCompleted(StepFenceSource) {
		progress.CurrentStep = StepFenceSource
		_ = p.stateStore.SaveProgress(ctx, progress)

		fenced := false
		if p.sourceDriver != nil {
			err := p.sourceDriver.Fence(ctx)
			if err == nil {
				fenced = true
			} else if p.sourceDriver.IsReachable(ctx) {
				// Source còn truy cập được mà fence thất bại: lỗi thật, cờ xác nhận không thay được.
				return progress, fmt.Errorf("fence source failed: %w", err)
			} else {
				p.logger.Warn("source unreachable: cannot fence", "pipeline", p.cfg.PipelineID, "error", err)
			}
		}
		if !fenced {
			// Không fence được (không truy cập được, hoặc không có --fence). "Strand không thấy
			// source" không có nghĩa "source đã chết": mở ghi lúc này có thể sinh hai nơi nhận ghi.
			// Dừng hỏi người vận hành (quyết định P1-17, câu 2, hướng 1).
			if !p.cfg.SourceFencedExternally {
				p.suggestIndependentSequences(ctx, progress)
				// Đính kèm tóm tắt tập GTID đã apply ở target ngay ở lần dừng exit 10 để người vận hành
				// biết mức mất dữ liệu trước khi xác nhận (quyết định P1-17, câu 3 = "gộp").
				if summarizer, ok := p.targetDriver.(FailoverSummarizer); ok {
					summary, err := summarizer.FailoverSummary(ctx)
					if err != nil {
						summary = "unknown: " + err.Error()
					}
					progress.FailoverSummary = summary
				}
				progress.State, progress.DecisionReason = StateAwaitingOperator, DecisionFenceFailed
				_ = p.stateStore.SaveProgress(ctx, progress)
				msg := "source could not be fenced: isolate the old source by other means (power off, STONITH, block application traffic), then re-run with --source-fenced-externally"
				if progress.FailoverSummary != "" {
					msg += " (" + progress.FailoverSummary + ")"
				}
				return progress, exitcode.New(
					exitcode.ErrPromoteNeedsDecision,
					exitcode.NeedsDecision,
					msg,
					nil,
				)
			}
			p.logger.Warn("operator confirmed the old source is fenced externally", "pipeline", p.cfg.PipelineID)
		}
		progress.MarkStepCompleted(StepFenceSource)
		if err := p.stateStore.SaveProgress(ctx, progress); err != nil {
			return progress, err
		}
	}

	// spec: 02 §8 Bước 2: Giữ target read-only (chặn quyền ghi của ứng dụng trước khi setval)
	if !progress.IsStepCompleted(StepHoldReadOnly) {
		progress.CurrentStep = StepHoldReadOnly
		_ = p.stateStore.SaveProgress(ctx, progress)

		if err := p.targetDriver.HoldReadOnly(ctx); err != nil {
			return progress, fmt.Errorf("hold target read-only failed: %w", err)
		}
		progress.MarkStepCompleted(StepHoldReadOnly)
		if err := p.stateStore.SaveProgress(ctx, progress); err != nil {
			return progress, err
		}
	}

	// spec: 02 §8 Bước 3: Apply nốt phần log còn lại
	if !progress.IsStepCompleted(StepApplyRemaining) {
		progress.CurrentStep = StepApplyRemaining
		_ = p.stateStore.SaveProgress(ctx, progress)

		if err := p.targetDriver.ApplyRemaining(ctx); err != nil {
			if !p.cfg.SourceFencedExternally && errors.Is(err, errCatchUpSourceUnavailable) && ctx.Err() == nil {
				// spec 02 §8 (dòng 390): source mất sau fence → dừng hỏi người vận hành, kèm gợi ý sequence.
				// Không coi bước 3 là xong: chưa chứng minh được target đã apply hết log (444821e). Người vận
				// hành chờ source quay lại rồi chạy lại, hoặc xác nhận failover (--source-fenced-externally,
				// chấp nhận có thể thiếu giao dịch) kèm --override-sequences.
				p.suggestIndependentSequences(ctx, progress)
				if summarizer, ok := p.targetDriver.(FailoverSummarizer); ok {
					summary, serr := summarizer.FailoverSummary(ctx)
					if serr != nil {
						summary = "unknown: " + serr.Error()
					}
					progress.FailoverSummary = summary
				}
				progress.State, progress.DecisionReason = StateAwaitingOperator, DecisionSourceLostAfterFence
				_ = p.stateStore.SaveProgress(ctx, progress)
				msg := "the source became unreachable after it was fenced, so Strand cannot show that the target applied the remaining log. " +
					"Wait for the source and re-run promote, or confirm the failover with --source-fenced-externally (transactions not yet applied may be missing)"
				if len(progress.SuggestedSequences) > 0 {
					msg += fmt.Sprintf(" and set independent sequences with --override-sequences (suggested: %s)", formatSuggestions(progress.SuggestedSequences))
				}
				if progress.FailoverSummary != "" {
					msg += "; applied on the target: " + progress.FailoverSummary
				}
				return progress, exitcode.New(exitcode.ErrPromoteNeedsDecision, exitcode.NeedsDecision, msg, err)
			}
			if !p.cfg.SourceFencedExternally || !errors.Is(err, errCatchUpSourceUnavailable) || ctx.Err() != nil {
				return progress, fmt.Errorf("apply remaining log failed: %w", err)
			}
			const message = "Source fenced externally. Catch-up could not be verified; transactions may be missing."
			if progress.FailoverSummary == "" {
				progress.FailoverSummary = message
			} else if !strings.Contains(progress.FailoverSummary, message) {
				progress.FailoverSummary += " " + message
			}
			p.logger.Warn("continuing externally fenced failover without verified catch-up", "pipeline", p.cfg.PipelineID, "error", err)
		}
		progress.MarkStepCompleted(StepApplyRemaining)
		if err := p.stateStore.SaveProgress(ctx, progress); err != nil {
			return progress, err
		}
	}

	// spec: 02 §8 Bước 4: Chạy setval cho mọi sequence và identity
	if !progress.IsStepCompleted(StepSetval) {
		progress.CurrentStep = StepSetval
		_ = p.stateStore.SaveProgress(ctx, progress)
		if err := p.checkFenceHeld(ctx); err != nil {
			return progress, err
		}

		// Counter AUTO_INCREMENT của source (sau fence): target không được cấp lại id source đã giao
		// (dòng cao nhất có thể đã bị xóa nên counter > MAX(id)+1). MySQL target: ALTER TABLE ngay;
		// PG target: thành sàn setval của sequence gắn cột (bên dưới). Source không đọc được (failover):
		// bỏ qua, cảnh báo.
		if rd, ok := p.sourceDriver.(AutoIncrementReader); ok && p.sourceDriver.IsReachable(ctx) {
			counters, err := rd.ReadAutoIncrements(ctx)
			if err != nil {
				return progress, fmt.Errorf("read source AUTO_INCREMENT counters: %w", err)
			}
			p.autoInc = counters
			if ap, ok := p.targetDriver.(AutoIncrementApplier); ok {
				if err := ap.ApplyAutoIncrement(ctx, counters); err != nil {
					return progress, err
				}
			}
		}

		// Chốt giá trị cho từng sequence trước, lưu kế hoạch, rồi mới setval: nếu bị ngắt giữa chừng,
		// lần chạy lại dùng đúng các giá trị đã chốt (không hỏi lại, không hạ xuống).
		needsDecision := false
		for i := range progress.Sequences {
			seq := &progress.Sequences[i]
			margin := CalculateMargin(seq.CacheSize, seq.IncrementBy, p.cfg.PeakRate, p.cfg.SyncIntervalSec)

			if seq.Type == SequenceTypeColumn {
				if isDescending(*seq) {
					// Sequence giảm dần: giá trị kế tiếp phải THẤP hơn mọi giá trị đã dùng → min(cột) - margin
					// (max(cột) + margin sẽ đưa sequence quay lại vùng đã cấp → trùng khóa).
					mf, ok := p.targetDriver.(ColumnMinFinder)
					if !ok {
						return progress, exitcode.New(
							exitcode.ErrPromoteNeedsDecision,
							exitcode.NeedsDecision,
							fmt.Sprintf("sequence %s has negative increment %d (descending) but the target driver cannot read min(%s.%s): operator decision required",
								seq.Name, seq.IncrementBy, seq.Table, seq.Column),
							nil,
						)
					}
					minCol, err := mf.FindColumnMin(ctx, seq.Table, seq.Column)
					if err != nil {
						return progress, fmt.Errorf("find min column for %s.%s: %w", seq.Table, seq.Column, err)
					}
					seq.CurrentValue = minCol
					seq.FinalValue = further(*seq, seq.FinalValue, stepAhead(*seq, minCol, margin))
					continue
				}
				// spec: 02 §8: sequence gắn cột (pg_depend) lấy max(cột) + margin.
				maxCol, err := p.targetDriver.FindColumnMax(ctx, seq.Table, seq.Column)
				if err != nil {
					return progress, fmt.Errorf("find max column for %s.%s: %w", seq.Table, seq.Column, err)
				}
				seq.CurrentValue = maxCol
				seq.FinalValue = further(*seq, seq.FinalValue, stepAhead(*seq, maxCol, margin))
				if floor, ok := autoIncFloor(p.autoInc, seq.Table); ok {
					seq.FinalValue = further(*seq, seq.FinalValue, floor)
				}
				continue
			}

			// spec: 02 §8: sequence độc lập lấy last_value đọc từ source cộng margin.
			if _, ok := findSequenceOverride(p.cfg.SequenceOverrides, seq.Name); !ok && p.sourceHasNoSequences() {
				// Source MySQL: sequence độc lập chỉ tồn tại ở target, không có last_value nào ở source để đọc.
				// Giá trị đã dùng nằm trong các cột target mà nó cấp (sau bước 3 target đã có mọi row của
				// source), nên xử lý như sequence gắn cột: max(cột) + margin; không cấp cột nào thì chỉ cần
				// không lùi (Setval dùng GREATEST/LEAST với last_value hiện tại).
				base, _, err := p.feedsBase(ctx, *seq)
				if err != nil {
					return progress, fmt.Errorf("independent sequence %s: %w", seq.Name, err)
				}
				seq.CurrentValue = base
				seq.FinalValue = further(*seq, seq.FinalValue, stepAhead(*seq, base, margin))
				seq.Decided = true
				continue
			}
			if overrideVal, ok := findSequenceOverride(p.cfg.SequenceOverrides, seq.Name); ok {
				suggested := p.suggestion(ctx, *seq, margin)
				if behind(*seq, overrideVal, suggested) {
					p.logger.Warn("operator override is behind the suggested value (last sync / target column max + margin in the sequence direction)",
						"sequence", seq.Name, "override", overrideVal, "suggested", suggested, "increment_by", seq.IncrementBy)
				}
				seq.FinalValue = further(*seq, seq.FinalValue, overrideVal)
				seq.Decided = true
				continue
			}
			var readErr error
			if p.sourceDriver != nil && p.sourceDriver.IsReachable(ctx) {
				lastVal, err := p.sourceDriver.ReadSequenceLastValue(ctx, seq.Name)
				if err == nil {
					seq.CurrentValue = lastVal
					seq.FinalValue = further(*seq, seq.FinalValue, stepAhead(*seq, lastVal, margin))
					seq.Decided = true
					continue
				}
				readErr = err
			} else {
				readErr = fmt.Errorf("source unreachable")
			}
			if seq.Decided {
				// Giá trị đã chốt ở lần chạy trước (đọc từ source hoặc override): dùng tiếp.
				p.logger.Warn("cannot read independent sequence from source; using the value decided in a previous run",
					"sequence", seq.Name, "final_value", seq.FinalValue, "error", readErr)
				continue
			}
			// spec: 02 §8: "Nếu sau khi fence không đọc được source, promote dừng và hỏi người vận hành,
			// kèm giá trị gợi ý (lần đồng bộ cuối cộng margin)." — không thấp hơn max(cột cấp) + margin.
			p.logger.Warn("cannot read independent sequence from source after fence", "sequence", seq.Name, "error", readErr)
			suggested := p.suggestion(ctx, *seq, margin)
			progress.SuggestedSequences[seq.Name] = suggested
			seq.SuggestedValue = suggested
			needsDecision = true
		}

		if needsDecision {
			progress.State, progress.DecisionReason = StateAwaitingOperator, DecisionIndependentSequences
			_ = p.stateStore.SaveProgress(ctx, progress)
			return progress, exitcode.New(
				exitcode.ErrPromoteNeedsDecision,
				exitcode.NeedsDecision,
				"independent sequences could not be read from the source after fence: operator decision required (re-run with --override-sequences)",
				nil,
			)
		}
		if err := p.stateStore.SaveProgress(ctx, progress); err != nil {
			return progress, err
		}

		// Setval cho mọi sequence (cột và độc lập); driver không bao giờ hạ sequence xuống.
		for _, seq := range progress.Sequences {
			if err := p.targetDriver.Setval(ctx, seq, seq.FinalValue); err != nil {
				return progress, fmt.Errorf("setval failed for %s: %w", seq.Name, err)
			}
		}

		progress.MarkStepCompleted(StepSetval)
		if err := p.stateStore.SaveProgress(ctx, progress); err != nil {
			return progress, err
		}
	}

	// spec: 02 §8 Bước 5: Mở quyền ghi (chỉ mở sau khi Bước 4 setval đã hoàn thành)
	if !progress.IsStepCompleted(StepOpenWrites) {
		progress.CurrentStep = StepOpenWrites
		_ = p.stateStore.SaveProgress(ctx, progress)
		if err := p.checkFenceHeld(ctx); err != nil {
			return progress, err
		}

		if p.beforeOpen != nil {
			if err := p.beforeOpen(ctx); err != nil {
				return progress, fmt.Errorf("pre-open hook failed, target writes NOT opened (target stays read-only): %w", err)
			}
		}
		p.recordWriteBaseline(ctx)
		if err := p.targetDriver.OpenWrites(ctx); err != nil {
			return progress, fmt.Errorf("open target writes failed: %w", err)
		}
		progress.MarkStepCompleted(StepOpenWrites)
		if err := p.stateStore.SaveProgress(ctx, progress); err != nil {
			return progress, err
		}
	}

	// spec: 02 §8 Bước 6: Chuyển DNS hoặc VIP
	if !progress.IsStepCompleted(StepSwitchDNS) {
		progress.CurrentStep = StepSwitchDNS
		progress.MarkStepCompleted(StepSwitchDNS)
		progress.State = StatePromoted
		p.logger.Info("promote completed successfully: DNS/VIP switchover ready", "pipeline", p.cfg.PipelineID)
		if err := p.stateStore.SaveProgress(ctx, progress); err != nil {
			return progress, err
		}
	}

	return progress, nil
}

// formatSuggestions: {"a": 1, "b": 2} → `{"a":1,"b":2}` (sorted, the JSON --override-sequences takes).
func formatSuggestions(m map[string]int64) string {
	names := make([]string, 0, len(m))
	for n := range m {
		names = append(names, n)
	}
	sort.Strings(names)
	parts := make([]string, 0, len(names))
	for _, n := range names {
		parts = append(parts, fmt.Sprintf("%q:%d", n, m[n]))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

// checkFenceHeld (steps 4 and 5): the source must still be fenced before setval and before opening the
// target. A lifted fence, or one that cannot be read on a reachable source, stops promote (fail closed). A
// source that became unreachable after the catch-up was proven passes with a warning (spec 02 §8: resume
// without the source; the fence was confirmed when it was set).
func (p *Promoter) checkFenceHeld(ctx context.Context) error {
	holder, ok := p.sourceDriver.(FenceHolder)
	if !ok || p.cfg.SourceFencedExternally {
		return nil
	}
	err := holder.FenceHeld(ctx)
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrFenceUnconfirmed) && !p.sourceDriver.IsReachable(ctx) {
		p.logger.Warn("source unreachable: its fence cannot be checked again; continuing with the fence confirmed earlier", "reason", err)
		return nil
	}
	return fmt.Errorf("source fence not confirmed, target writes NOT opened (re-run promote to fence again; "+
		"if the source is down, isolate it and re-run with --source-fenced-externally): %w", err)
}
