package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	"strand/internal/admin"
	"strand/internal/exitcode"
	"strand/internal/model"
	pgreader "strand/internal/reader/pg"
	"strand/internal/snapshot"
	"strand/internal/typemap"
	"strand/internal/verify"
)

// Bên tiêu thụ khóa đã chạm (review N12): post-seed verify và `strand verify --mode delta` mỗi bên có
// tập riêng, take của bên này không lấy mất khóa của bên kia.
const (
	touchPostSeed = "postseed"
	touchDelta    = "delta"
)

// touchedSet: khóa đã chạm của một bên tiêu thụ.
type touchedSet struct {
	keys         map[model.TableID]map[int64]struct{}
	over         map[model.TableID]bool
	dirtyKeyless map[model.TableID]bool
	// gen: khóa đã chạm của bảng PK tổng quát (việc C), theo khóa mã hóa.
	gen map[model.TableID]map[snapshot.Key]snapshot.Bound
}

func newTouchedSet() *touchedSet {
	return &touchedSet{keys: map[model.TableID]map[int64]struct{}{}, over: map[model.TableID]bool{}, dirtyKeyless: map[model.TableID]bool{},
		gen: map[model.TableID]map[snapshot.Key]snapshot.Bound{}}
}

func (s *touchedSet) addInt(t model.TableID, k int64, limit int) {
	m := s.keys[t]
	if m == nil {
		m = map[int64]struct{}{}
		s.keys[t] = m
	}
	if _, ok := m[k]; ok {
		return
	}
	if len(m) >= limit {
		s.over[t] = true
		return
	}
	m[k] = struct{}{}
}

func (s *touchedSet) addBound(t model.TableID, b snapshot.Bound, limit int) {
	m := s.gen[t]
	if m == nil {
		m = map[snapshot.Key]snapshot.Bound{}
		s.gen[t] = m
	}
	if _, ok := m[b.K]; ok {
		return
	}
	if len(m) >= limit {
		s.over[t] = true
		return
	}
	m[b.K] = b
}

// touchedTake: kết quả take của một bên tiêu thụ. over = bảng có khóa bị bỏ do vượt giới hạn hoặc lỗi mã hóa.
type touchedTake struct {
	keys         map[model.TableID][]int64
	over         map[model.TableID]bool
	dirtyKeyless map[model.TableID]bool
	gen          map[model.TableID][]snapshot.Bound
}

// touchedKeys ghi lại PK mà CDC đã chạm tới, theo bảng nguồn, cho từng bên tiêu thụ đang bật
// (post-seed verify, verify delta — review N12).
type touchedKeys struct {
	mu    sync.Mutex
	limit int
	sets  map[string]*touchedSet // bên tiêu thụ đang bật → tập khóa riêng
}

func newTouchedKeys(limit int) *touchedKeys {
	return &touchedKeys{limit: limit, sets: map[string]*touchedSet{}}
}

// enable bật/tắt ghi khóa cho một bên tiêu thụ. Tắt thì bỏ tập của bên đó; bật lại bắt đầu tập rỗng.
func (tk *touchedKeys) enable(consumer string, on bool) {
	tk.mu.Lock()
	defer tk.mu.Unlock()
	if !on {
		delete(tk.sets, consumer)
		return
	}
	if tk.sets[consumer] == nil {
		tk.sets[consumer] = newTouchedSet()
	}
}

func (tk *touchedKeys) active(consumer string) bool {
	tk.mu.Lock()
	defer tk.mu.Unlock()
	return tk.sets[consumer] != nil
}

// addKey: như add; codec khác nil (bảng PK tổng quát) thì lưu khóa mã hóa.
func (tk *touchedKeys) addKey(t model.TableID, key []model.Value, codec *snapshot.PKCodec) {
	if codec == nil {
		tk.add(t, key)
		return
	}
	// Kiểm có bên tiêu thụ nào bật TRƯỚC khi mã hóa: codec PKWeight gọi WEIGHT_STRING trên source cho mỗi
	// khóa mới, không được chạy trên luồng CDC thường trực khi delta tracking tắt (review N05). BoundOf
	// chạy ngoài khóa (có thể là truy vấn mạng), rồi kiểm lại dưới khóa vì enable có thể đổi giữa chừng.
	tk.mu.Lock()
	on := len(tk.sets) > 0
	tk.mu.Unlock()
	if !on {
		return
	}
	b, err := codec.BoundOf(key)
	if err != nil {
		// Không đổi apply/checkpoint (CP-1..5, CO-1/2), nhưng verify phải biết phạm vi bị thiếu.
		// Không nuốt lỗi weight rồi báo sạch: dùng cùng đường incomplete như overflow cho từng consumer.
		tk.mu.Lock()
		for _, s := range tk.sets {
			s.over[t] = true
		}
		tk.mu.Unlock()
		return
	}
	tk.mu.Lock()
	defer tk.mu.Unlock()
	for _, s := range tk.sets {
		s.addBound(t, b, tk.limit)
	}
}

func (tk *touchedKeys) add(t model.TableID, key []model.Value) {
	tk.mu.Lock()
	defer tk.mu.Unlock()
	if len(tk.sets) == 0 || len(key) != 1 {
		return
	}
	k, ok := toInt64(key[0])
	if !ok {
		return
	}
	for _, s := range tk.sets {
		s.addInt(t, k, tk.limit)
	}
}

func (tk *touchedKeys) addKeyless(t model.TableID) {
	tk.mu.Lock()
	defer tk.mu.Unlock()
	for _, set := range tk.sets {
		set.dirtyKeyless[t] = true
	}
}

// Native cascades have no child row events, so a key-only verify must report incomplete coverage.
func (tk *touchedKeys) addUntrackedChanges(t model.TableID) {
	tk.mu.Lock()
	defer tk.mu.Unlock()
	for _, set := range tk.sets {
		set.over[t] = true
	}
}

// take trả về và xóa các khóa đã ghi của một bên tiêu thụ (khóa số + khóa PK tổng quát + cờ overflow,
// lấy cùng lúc dưới một khóa). Tập của bên khác không đổi.
func (tk *touchedKeys) take(consumer string) touchedTake {
	tk.mu.Lock()
	defer tk.mu.Unlock()
	out := touchedTake{keys: map[model.TableID][]int64{}, over: map[model.TableID]bool{}, dirtyKeyless: map[model.TableID]bool{}, gen: map[model.TableID][]snapshot.Bound{}}
	s := tk.sets[consumer]
	if s == nil {
		return out
	}
	for t, m := range s.keys {
		ks := make([]int64, 0, len(m))
		for k := range m {
			ks = append(ks, k)
		}
		sort.Slice(ks, func(i, j int) bool { return ks[i] < ks[j] })
		out.keys[t] = ks
	}
	for t, m := range s.gen {
		bs := make([]snapshot.Bound, 0, len(m))
		for _, b := range m {
			bs = append(bs, b)
		}
		sort.Slice(bs, func(i, j int) bool { return bs[i].K < bs[j].K })
		out.gen[t] = bs
	}
	out.over = s.over
	out.dirtyKeyless = s.dirtyKeyless
	tk.sets[consumer] = newTouchedSet()
	return out
}

// restore gộp lại khóa đã take khi verify lỗi (lỗi kết nối, hủy — không phải lệch) để lần sau verify
// lại, không mất (review N12). Bên tiêu thụ đã tắt thì bỏ qua.
func (tk *touchedKeys) restore(consumer string, tt touchedTake) {
	tk.mu.Lock()
	defer tk.mu.Unlock()
	s := tk.sets[consumer]
	if s == nil {
		return
	}
	for t, ks := range tt.keys {
		for _, k := range ks {
			s.addInt(t, k, tk.limit)
		}
	}
	for t, bs := range tt.gen {
		for _, b := range bs {
			s.addBound(t, b, tk.limit)
		}
	}
	for t, o := range tt.over {
		if o {
			s.over[t] = true
		}
	}
	for t := range tt.dirtyKeyless {
		s.dirtyKeyless[t] = true
	}
}

func toInt64(v model.Value) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case uint8:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint32:
		return int64(x), true
	case uint64:
		if x > 1<<63-1 {
			return 0, false
		}
		return int64(x), true
	}
	return 0, false
}

func (p *Pipeline) liveVerifier() *verify.LiveVerifier {
	return verify.NewLiveVerifier(verify.LiveConfig{
		Source: p.src, Target: p.dst, Meta: p.dst, PipelineID: p.id, TargetName: p.filter.Target,
	})
}

// liveMySQL: LiveVerifier (so ảnh MySQL nguyên văn) chỉ dùng được cho MySQL→MySQL; cặp khác so chuỗi
// chính tắc (canonicalVerifier).
func (p *Pipeline) liveMySQL() bool {
	return p.srcEngine == model.EngineMySQL && p.dstEngine == model.EngineMySQL
}

// canonicalVerifier so từng row bằng chuỗi chính tắc (mọi cặp engine) và kiểm lại row lệch, chờ target
// apply tới vị trí log của source (gtid_executed / WAL insert LSN + watermark) như LiveVerifier.
func (p *Pipeline) canonicalVerifier() *verify.MerkleVerifier {
	return verify.NewMerkleVerifier(verify.FullVerifyConfig{
		Source: p.src, Target: p.dst, Meta: p.dst, PipelineID: p.id,
		SourceEngine: p.srcEngine, TargetEngine: p.dstEngine, TargetName: p.filter.Target,
		ZeroDate: func(id model.TableID) string {
			return typemap.ZeroDateKind(p.cfg.Tables.ZeroDateFor(id.Schema, id.Table))
		},
		ApplyWaiter: &verify.LogApplyWaiter{Source: p.src, Meta: p.dst, PipelineID: p.id,
			SourceEngine: p.srcEngine, TargetEngine: p.dstEngine},
	})
}

// targetKeyCodec: codec PK của bảng đích, đã kiểm cùng thứ tự với source (như checkSnapshotKey, không
// ghi vào meta). exact: cặp MySQL→PG sắp khóa khác thứ tự nhưng thỏa snapshot.CrossEngineKeySet (Gate 2
// "_ci → C") — range theo khóa source không đọc được ở target, verify theo range/điểm không áp dụng.
func (p *Pipeline) targetKeyCodec(ctx context.Context, id model.TableID, m *tableMeta) (dc *snapshot.PKCodec, exact bool, err error) {
	p.tablesMu.RLock()
	dc, exact = m.TargetPKCodec, m.ExactKeys
	p.tablesMu.RUnlock()
	if dc != nil {
		return dc, exact, nil
	}
	tgt := p.filter.Target(id)
	if p.dstEngine == model.EnginePG {
		dc, err = pgPKCodec(ctx, p.dst, tgt, m.PK)
	} else {
		dc, err = mysqlPKCodec(ctx, p.dst, tgt, m.PK)
	}
	if err != nil {
		return nil, false, fmt.Errorf("verify %s: target primary key: %w", id, err)
	}
	if p.srcEngine == p.dstEngine {
		err = m.PKCodec.SameOrder(dc)
	} else {
		err = snapshot.CrossEngineSameOrder(m.PKCodec, dc)
		if err != nil && p.srcEngine == model.EngineMySQL && p.dstEngine == model.EnginePG && snapshot.CrossEngineKeySet(m.PKCodec, dc) == nil {
			return dc, true, nil
		}
	}
	if err != nil {
		return nil, false, fmt.Errorf("verify %s: target orders the primary key differently from the source: %w", id, err)
	}
	return dc, false, nil
}

// genVerifyMode: cách verify một bảng PK tổng quát (việc C) — "live" (LiveVerifier, MySQL→MySQL, so ảnh
// nguyên văn theo range tuple), "canonical" (MerkleVerifier.VerifyKeyRanges, PG→PG / MySQL→PG, so chuỗi
// chính tắc), "skip" (bảng khóa chính xác sắp khác thứ tự: chỉ `strand verify --mode full` so được).
func genVerifyMode(liveMySQL, exact bool) string {
	switch {
	case liveMySQL:
		return "live"
	case exact:
		return "skip"
	}
	return "canonical"
}

// tableVerdict là kết quả verify một bảng (chung cho LiveVerifier và canonicalVerifier).
type tableVerdict struct {
	ranges, rows    int
	mismatches, hot []string
	suspects        int // rows re-checked because the first read differed (LiveVerifier)
}

// verifyTables chạy sample (rate) cho mọi bảng và verify các khóa trong keys; trả lỗi
// verify_mismatch nếu có lệch thật. skipped: bảng không verify được theo range/khóa (genVerifyMode
// "skip") — bảng có khóa cần verify (hoặc có mẫu) bị bỏ.
func (p *Pipeline) verifyTables(ctx context.Context, rate float64, keys map[model.TableID][]int64) (skipped map[model.TableID]string, err error) {
	return p.verifyTablesKeys(ctx, rate, keys, nil, nil)
}

// verifyTablesKeys như verifyTables, kèm khóa đã chạm của bảng PK tổng quát (gen). full: bảng verify
// TOÀN BỘ (keyset walk theo chunk 1000 khóa, như rate = 1) thay cho mẫu + khóa đã chạm — dùng khi tập
// khóa đã chạm của bảng không đầy đủ (vượt giới hạn hoặc lỗi mã hóa).
func (p *Pipeline) verifyTablesKeys(ctx context.Context, rate float64, keys map[model.TableID][]int64, gen map[model.TableID][]snapshot.Bound, full map[model.TableID]bool) (skipped map[model.TableID]string, err error) {
	skipped = make(map[model.TableID]string)
	rateOf := func(id model.TableID) float64 {
		if full[id] {
			return 1
		}
		return rate
	}
	lv := p.liveVerifier()
	var cv *verify.MerkleVerifier
	if !p.liveMySQL() {
		cv = p.canonicalVerifier()
	}
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	p.tablesMu.RLock()
	ids := make([]model.TableID, 0, len(p.tables))
	var genIDs []model.TableID
	for id, m := range p.tables {
		switch {
		case m.PKNumeric:
			ids = append(ids, id)
		case m.PKCodec != nil:
			genIDs = append(genIDs, id) // việc C: verify theo tuple PK
		case m.Keyless:
			skipped[id] = "keyless table has no supported row key"
			// Không có khóa để chia range: verify trong lúc chạy bỏ qua; `strand verify --mode full` so số hàng + checksum.
			p.log.Info("keyed sampling and changed-key checks exclude this keyless table", "table", id.String())
		default:
			skipped[id] = "primary key type is not supported"
			p.log.Warn("verify skipped: primary key type is not supported", "table", id.String(), "reason", fmt.Sprint(m.PKCodecErr))
		}
	}
	p.tablesMu.RUnlock()
	sort.Slice(ids, func(i, j int) bool { return ids[i].String() < ids[j].String() })
	report, total, done := verifyProgress(ctx), len(ids)+len(genIDs), 0
	var bad []string
	for _, id := range ids {
		report(id.String(), done, total)
		done++
		started := time.Now()
		m := p.table(id)
		var ranges [][2]int64
		if rate := rateOf(id); rate > 0 {
			r, err := verify.SampleRangesEngine(ctx, p.src, p.srcEngine, id, m.PK[0], rate, 1000, rng)
			if err != nil {
				return skipped, err
			}
			ranges = append(ranges, r...)
		}
		ranges = append(ranges, verify.KeyRanges(keys[id])...)
		if len(ranges) == 0 {
			continue
		}
		var rep tableVerdict
		if cv != nil {
			r, err := cv.VerifyRanges(ctx, id, m.PK[0], ranges)
			if err != nil {
				return skipped, err
			}
			rep = tableVerdict{r.RangesChecked, r.RowsChecked, r.Mismatches, r.UnverifiableHot, 0}
		} else {
			r, err := lv.VerifyRanges(ctx, id, m.PK[0], ranges)
			if err != nil {
				return skipped, err
			}
			rep = tableVerdict{r.RangesChecked, r.RowsChecked, r.Mismatches, r.UnverifiableHot, r.Suspects}
		}
		p.log.Info("verify", "table", id.String(), "ranges", rep.ranges, "rows", rep.rows,
			"mismatches", len(rep.mismatches), "unverifiable_hot", len(rep.hot), "rechecked", rep.suspects,
			"seconds", math.Round(time.Since(started).Seconds()*10)/10)
		if n := len(rep.hot); n > 0 {
			skipped[id] = "rows continued changing during verification"
			p.metrics.VerifyUnverifiableHotTotal.WithLabelValues(p.id, id.String()).Add(float64(n))
		}
		if n := len(rep.mismatches); n > 0 {
			p.metrics.VerifyMismatchTotal.WithLabelValues(p.id, id.String()).Add(float64(n))
			pks := rep.mismatches
			if len(pks) > 10 {
				pks = pks[:10]
			}
			bad = append(bad, fmt.Sprintf("%s: %d rows (pk %s)", id, n, strings.Join(pks, ",")))
		}
	}
	sort.Slice(genIDs, func(i, j int) bool { return genIDs[i].String() < genIDs[j].String() })
	for _, id := range genIDs {
		report(id.String(), done, total)
		done++
		started := time.Now()
		m := p.table(id)
		rate := rateOf(id)
		if rate <= 0 && len(gen[id]) == 0 {
			continue
		}
		var dc *snapshot.PKCodec
		exact := false
		if cv != nil {
			if dc, exact, err = p.targetKeyCodec(ctx, id, m); err != nil {
				return skipped, err
			}
		}
		var ranges []verify.KeyRange
		var rep tableVerdict
		switch genVerifyMode(cv == nil, exact) {
		case "skip":
			p.log.Warn("verify skipped: the target orders the primary key differently from the source (exact-key table); run `strand verify --mode full` for it",
				"table", id.String(), "changed_keys", len(gen[id]))
			skipped[id] = "primary key order differs between source and target"
			continue
		case "live":
			if rate > 0 {
				r, err := verify.SampleKeyRanges(ctx, p.src, id, m.PKCodec, rate, 1000, rng)
				if err != nil {
					return skipped, err
				}
				ranges = append(ranges, r...)
			}
			ranges = append(ranges, verify.PointRanges(gen[id])...)
			if len(ranges) == 0 {
				continue
			}
			r, err := lv.VerifyKeyRanges(ctx, id, m.PKCodec, ranges)
			if err != nil {
				return skipped, err
			}
			rep = tableVerdict{r.RangesChecked, r.RowsChecked, r.Mismatches, r.UnverifiableHot, r.Suspects}
		default:
			// PG→PG, MySQL→PG: mẫu theo tuple PK của source (SampleKeyRangesEngine, chặn theo rate) + khóa
			// đã chạm, so chuỗi chính tắc và kiểm lại row lệch.
			if rate > 0 {
				r, err := verify.SampleKeyRangesEngine(ctx, p.src, p.srcEngine, id, m.PKCodec, rate, 1000, rng)
				if err != nil {
					return skipped, err
				}
				ranges = append(ranges, r...)
			}
			ranges = append(ranges, verify.PointRanges(gen[id])...)
			if len(ranges) == 0 {
				continue
			}
			r, err := cv.VerifyKeyRanges(ctx, id, m.PKCodec, dc, ranges)
			if err != nil {
				return skipped, err
			}
			rep = tableVerdict{r.RangesChecked, r.RowsChecked, r.Mismatches, r.UnverifiableHot, 0}
		}
		p.log.Info("verify", "table", id.String(), "ranges", rep.ranges, "rows", rep.rows,
			"mismatches", len(rep.mismatches), "unverifiable_hot", len(rep.hot), "rechecked", rep.suspects,
			"seconds", math.Round(time.Since(started).Seconds()*10)/10)
		if n := len(rep.hot); n > 0 {
			skipped[id] = "rows continued changing during verification"
			p.metrics.VerifyUnverifiableHotTotal.WithLabelValues(p.id, id.String()).Add(float64(n))
		}
		if n := len(rep.mismatches); n > 0 {
			p.metrics.VerifyMismatchTotal.WithLabelValues(p.id, id.String()).Add(float64(n))
			pks := rep.mismatches
			if len(pks) > 10 {
				pks = pks[:10]
			}
			bad = append(bad, fmt.Sprintf("%s: %d rows (key %s)", id, n, strings.Join(pks, "; ")))
		}
	}
	if len(bad) > 0 {
		return skipped, exitcode.New(exitcode.ErrVerifyMismatch, exitcode.DataError, "verify found mismatches: "+strings.Join(bad, "; "), nil)
	}
	return skipped, nil
}

// postSeedVerify (02 §9): sau seed / --start-at, chỉ chuyển sang synced khi checksum ngẫu nhiên
// ~1% range PK và verify mọi range xuất hiện trong cửa sổ CDC đầu tiên đều 0 lệch. Mọi cặp engine:
// MySQL→MySQL so bằng LiveVerifier, PG→PG / MySQL→PG so chuỗi chính tắc (canonicalVerifier, kiểm lại row
// lệch chờ target apply tới vị trí log của source). Lệch thật: dừng với verify_mismatch (exit 5).
func (p *Pipeline) postSeedVerify(ctx context.Context) {
	window := durationOr(p.cfg.Verify.PostSeedWindow, 30*time.Minute)
	defer p.touched.enable(touchPostSeed, false)
	defer p.seedProgress.clear()
	p.seedProgress.phase("waiting_catch_up", time.Time{})
	ctx = withVerifyProgress(ctx, p.seedProgress.table)
	// Verify chỉ có nghĩa khi target đã theo kịp phần log từ P (catch-up xong) và bảng không có trong
	// seed (seed PG một phần: snapshot logic) đã snapshot xong.
	// Catching up after a seed can take longer than the post-seed window (an
	// old backup, a busy source). Report that as incomplete evidence once the
	// window has passed, but keep waiting and keep the verify pending across
	// restarts: giving up here would leave a seed that is never verified.
	var catchUpDeadline time.Time
	reported := false
	for !postSeedReady(p.caughtUpWithSource(ctx), p.sched.Lwd(), p.admitted.Load(), p.bootstrap.Load()) {
		if !p.bootstrap.Load() && !reported {
			now := time.Now()
			if catchUpDeadline.IsZero() {
				catchUpDeadline = now.Add(window)
			} else if now.After(catchUpDeadline) {
				reported = true
				if err := p.postSeedWaiting(window); err != nil {
					p.fail(err)
					return
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
	version := p.state.verificationVersion()
	p.log.Info("post-seed verify started", "window", window.String(), "source", string(p.srcEngine), "target", string(p.dstEngine))
	// A clean full verify of every table (verify_external.go) replaces the sample pass and the window.
	p.seedProgress.phase("sampling", time.Time{})
	sampleCtx, stopSample := context.WithCancel(ctx)
	go func() {
		select {
		case <-p.fullVerify.signalled():
			stopSample()
		case <-sampleCtx.Done():
		}
	}()
	skipped, err := p.verifyTables(sampleCtx, 0.01, nil)
	stopSample()
	external := false
	select {
	case <-p.fullVerify.signalled():
		external = true
	default:
	}
	if err != nil && !(external && ctx.Err() == nil && errors.Is(err, context.Canceled)) {
		p.finishPostSeedError(ctx, err, version)
		return
	}
	if external {
		skipped = map[model.TableID]string{}
	} else {
		p.seedProgress.phase("window", time.Now().Add(window).UTC())
		select {
		case <-ctx.Done():
			return
		case <-time.After(window):
		case <-p.fullVerify.signalled():
		}
	}
	p.seedProgress.phase("changed_keys", time.Time{})
	keys, over, gen := p.takePostSeedKeys()
	// SD-1/CP-1 không thay đổi. Bảng có tập khóa đã chạm không đầy đủ (vượt giới hạn hoặc lỗi mã hóa):
	// mẫu + phần khóa còn lại không chứng minh đủ cửa sổ CDC, nên verify TOÀN BỘ bảng đó trước khi bỏ
	// VerifyPending. Trước đây pipeline giữ VerifyPending mãi (không bao giờ synced) dù dữ liệu đúng,
	// vì `strand verify --mode full` chạy ở process khác không gỡ được trạng thái này.
	full := map[model.TableID]bool{}
	for t, o := range over {
		if o {
			full[t] = true
			p.log.Warn("post-seed verify: changed-key tracking incomplete for this table (limit, encoding failure or implicit cascade); verifying the whole table",
				"table", t.String())
		}
	}
	more, err := p.verifyTablesKeys(ctx, 0, keys, gen, full)
	if err != nil {
		p.finishPostSeedError(ctx, err, version)
		return
	}
	maps.Copy(skipped, more)
	result := p.postSeedEvidence(ctx, skipped)
	if ctx.Err() != nil {
		return
	}
	result, err = p.state.recordVerification(result, p.verificationFingerprint(), result.Status == "mismatch", version)
	if err != nil {
		p.fail(err)
		return
	}
	if result.Status == "mismatch" {
		p.fail(exitcode.New(exitcode.ErrVerifyMismatch, exitcode.DataError, "post-seed keyless checksum found a mismatch", nil))
		return
	}
	if result.Status == "incomplete" {
		p.countVerifyIncomplete()
	}
	p.verifying.Store(false)
	p.log.Info("post-seed verification finished", "verification", result.Status, "tables", result.Tables)
}

// postSeedWaiting records that post-seed verification has not started yet
// because the target has not caught up, and keeps it pending.
func (p *Pipeline) postSeedWaiting(window time.Duration) error {
	reason := fmt.Sprintf("waiting for the target to catch up with the source before verifying (longer than the %s post-seed window)", window)
	result := &admin.VerificationEvidence{
		Status: "incomplete", Method: "sample-and-changed-keys", CheckedAt: time.Now().UTC(), Reason: reason,
	}
	for _, table := range p.verificationScope() {
		result.Tables = append(result.Tables, table.evidence)
	}
	if _, err := p.state.recordVerification(result, p.verificationFingerprint(), true, p.state.verificationVersion()); err != nil {
		return err
	}
	p.log.Warn("post-seed verification waits for catch-up", "window", window.String())
	return nil
}

func (p *Pipeline) finishPostSeedError(ctx context.Context, err error, version uint64) {
	if ctx.Err() != nil {
		return
	}
	result := &admin.VerificationEvidence{
		Status: "incomplete", Method: "sample-and-changed-keys", CheckedAt: time.Now().UTC(),
		Reason: err.Error(),
	}
	for _, table := range p.verificationScope() {
		result.Tables = append(result.Tables, table.evidence)
	}
	var verifyErr *exitcode.Error
	mismatch := errors.As(err, &verifyErr) && verifyErr.Code == exitcode.ErrVerifyMismatch
	if mismatch {
		result.Status = "mismatch"
	}
	result, saveErr := p.state.recordVerification(result, p.verificationFingerprint(), mismatch, version)
	if saveErr != nil {
		p.fail(saveErr)
		return
	}
	if result.Status == "mismatch" {
		p.fail(err)
		return
	}
	p.countVerifyIncomplete()
	p.verifying.Store(false)
	p.log.Warn("post-seed verification incomplete", "err", err)
}

// countVerifyIncomplete: one more verify (post-seed or delta) ended without covering every change.
func (p *Pipeline) countVerifyIncomplete() {
	if p.metrics != nil {
		p.metrics.VerifyIncompleteTotal.WithLabelValues(p.id).Inc()
	}
}

// Run at most one full keyless checksum at a time. A continually changing
// source or an unavailable check leaves explicit incomplete evidence.
func (p *Pipeline) postSeedEvidence(ctx context.Context, skipped map[model.TableID]string) *admin.VerificationEvidence {
	result := &admin.VerificationEvidence{Status: "checked"}
	scope := p.verificationScope()
	methods := make(map[string]bool)
	if len(scope) == 0 {
		result.Status, result.Reason = "incomplete", "no tables matched the pipeline"
	}
	for _, table := range scope {
		id, row := table.id, table.evidence
		methods[row.Method] = true
		result.Method = row.Method
		row.Status, row.Reason = "checked", ""
		if row.Method == "count-and-checksum" {
			checkCtx, stop := context.WithTimeout(ctx, time.Minute)
			rep, err := p.canonicalVerifier().VerifyTableKeyless(checkCtx, id)
			stop()
			switch {
			case err != nil:
				row.Status, row.Reason = "incomplete", "could not complete the keyless checksum"
			case !rep.StableOnSource:
				row.Status, row.Reason = "incomplete", "source changed while verifying"
			case !rep.Match:
				row.Status, row.Position = "mismatch", rep.Position
			default:
				row.Position = rep.Position
			}
		} else if reason := skipped[id]; reason != "" {
			row.Status, row.Reason = "incomplete", reason
		}
		if row.Status == "mismatch" || (row.Status == "incomplete" && result.Status != "mismatch") {
			result.Status = row.Status
		}
		result.Tables = append(result.Tables, row)
	}
	if len(methods) > 1 {
		result.Method = "sample-and-changed-keys, count-and-checksum"
	}
	if applied, err := p.store.LoadApplied(ctx); err == nil {
		result.EndCheckpoint = applied.Lwd().Label()
	}
	result.CheckedAt = time.Now().UTC()
	return result
}

type verificationScopeTable struct {
	id       model.TableID
	evidence admin.VerificationTable
}

// Include stable schema fields so that reopening the same configuration
// after an offline ALTER cannot reuse evidence for the old row projection.
func (p *Pipeline) verificationFingerprint() string {
	type tableSchema struct {
		Columns, Key    []string
		Types           map[string]string
		PGColumns       []pgreader.ColumnMeta
		TargetGenerated map[string]bool
		Keyless         bool
	}
	p.tablesMu.RLock()
	defer p.tablesMu.RUnlock()
	tables := make(map[string]tableSchema, len(p.tables))
	for id, meta := range p.tables {
		tables[id.String()] = tableSchema{meta.Columns, meta.PK, meta.ColTypes, meta.PGColumns, meta.TargetGenerated, meta.Keyless}
	}
	raw, _ := json.Marshal(tables)
	return fmt.Sprintf("%s:%x", configHash(p.cfg), sha256.Sum256(raw))
}

func (p *Pipeline) verificationScope() []verificationScopeTable {
	p.tablesMu.RLock()
	defer p.tablesMu.RUnlock()
	scope := make([]verificationScopeTable, 0, len(p.tables))
	for id, meta := range p.tables {
		row := admin.VerificationTable{Table: id.String(), Status: "not_checked", Method: "sample-and-changed-keys", Reason: "post-seed verification has no result for this table"}
		if meta.Keyless {
			row.Method = "count-and-checksum"
		}
		scope = append(scope, verificationScopeTable{id, row})
	}
	sort.Slice(scope, func(i, j int) bool { return scope[i].evidence.Table < scope[j].evidence.Table })
	return scope
}

// postSeedReady: điều kiện bắt đầu post-seed verify — reader đã theo kịp source, mọi Txn đã nhận đã
// apply (lwd ≥ admitted), và không còn bảng đang snapshot logic (bootstrap).
func postSeedReady(caughtUp bool, lwd, admitted uint64, bootstrapping bool) bool {
	return caughtUp && lwd >= admitted && !bootstrapping
}

// skippedNames: tên bảng (đã sắp, không trùng).
func skippedNames(ids []model.TableID) []string {
	seen := map[string]bool{}
	var out []string
	for _, id := range ids {
		if n := id.String(); !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

// takePostSeedKeys lấy khóa đã chạm trong cửa sổ post-seed rồi tắt ghi khóa của post-seed. Tập của
// verify delta (verify.delta: on) là tập riêng, không bị lấy hay tắt ở đây (review R21, N12).
func (p *Pipeline) takePostSeedKeys() (map[model.TableID][]int64, map[model.TableID]bool, map[model.TableID][]snapshot.Bound) {
	tt := p.touched.take(touchPostSeed)
	p.touched.enable(touchPostSeed, false)
	return tt.keys, tt.over, tt.gen
}

// VerifyDelta (strand verify --mode delta): verify các khóa CDC đã chạm từ lần gọi trước
// (cần verify.delta: on), trả báo cáo theo bảng. Verify lỗi (không phải lệch) thì gộp lại khóa đã lấy
// để lần sau verify lại; có bảng vượt giới hạn ghi khóa thì không báo sạch (review N12).
func (p *Pipeline) VerifyDelta(ctx context.Context) (string, error) {
	// MySQL→MySQL so bằng LiveVerifier; PG→PG, MySQL→PG so chuỗi chính tắc (canonicalVerifier) — cả hai
	// kiểm lại row lệch, row đổi liên tục báo unverifiable_hot.
	// Đang pause: router dừng nên không apply gì — kiểm lại row lệch chờ apply chỉ hết hạn rồi lỗi
	// "target did not apply". Báo ngay, trước khi lấy tập khóa đã đổi (giữ nguyên cho lần verify sau).
	if p.paused.Load() {
		return "", exitcode.New(exitcode.ErrPipelinePaused, exitcode.Fenced, fmt.Sprintf(
			"pipeline %s is paused: resume it (`strand resume`) or stop it before verify", p.id), nil)
	}
	if !p.touched.active(touchDelta) {
		return "", fmt.Errorf("verify --mode delta needs verify.delta: on in the pipeline config (no changed keys are being tracked)")
	}
	tt := p.touched.take(touchDelta)
	skipped, err := p.verifyTablesKeys(ctx, 0, tt.keys, tt.gen, nil)
	var keyedSkipped []model.TableID
	var keyedReasons []string
	var keylessSkipped []model.TableID
	for id, reason := range skipped {
		if meta := p.table(id); meta != nil && meta.Keyless {
			keylessSkipped = append(keylessSkipped, id)
		} else {
			keyedSkipped = append(keyedSkipped, id)
			keyedReasons = append(keyedReasons, id.String()+" ("+reason+")")
		}
	}
	scope := ""
	if names := skippedNames(keylessSkipped); len(names) != 0 {
		scope = "; keyless tables excluded (delta checks changed keys only): " + strings.Join(names, ", ")
	}
	if len(keyedReasons) != 0 {
		sort.Strings(keyedReasons)
		scope += "; tables skipped by key verification: " + strings.Join(keyedReasons, ", ")
	}
	if err != nil {
		var xe *exitcode.Error
		if !errors.As(err, &xe) || xe.Code != exitcode.ErrVerifyMismatch {
			p.touched.restore(touchDelta, tt)
		}
		if scope != "" {
			err = fmt.Errorf("delta verify%s: %w", scope, err)
		}
		return "", err
	}
	msg, err := deltaVerifyResult(tt, keyedSkipped...)
	if err != nil {
		p.countVerifyIncomplete()
		return "", fmt.Errorf("changed-key verification%s: %w", scope, err)
	}
	return msg + scope, nil
}

// deltaVerifyResult dựng kết quả verify delta sau khi các khóa đã lấy đều 0 lệch. Bảng vượt giới hạn
// ghi khóa chỉ được verify một phần (mẫu) nên kết quả là incomplete — lỗi verify_incomplete (exit 5),
// không phải "0 mismatches" cho toàn bộ tập thay đổi (review N12). Bảng skipped (khóa chính xác sắp khác
// thứ tự, genVerifyMode "skip"): khóa đã chạm không được verify — cũng incomplete.
func deltaVerifyResult(tt touchedTake, skipped ...model.TableID) (string, error) {
	n := 0
	tables := map[model.TableID]bool{}
	for t, ks := range tt.keys {
		n += len(ks)
		tables[t] = true
	}
	for t, ks := range tt.gen {
		n += len(ks)
		tables[t] = true
	}
	var over []string
	for t, o := range tt.over {
		if o {
			over = append(over, t.String())
			tables[t] = true
		}
	}
	var why []string
	if len(over) > 0 {
		sort.Strings(over)
		why = append(why, fmt.Sprintf("%d tables have incomplete changed-key tracking (limit, encoding failure or implicit cascade): %s", len(over), strings.Join(over, ", ")))
	}
	if sk := skippedNames(skipped); len(sk) > 0 {
		why = append(why, fmt.Sprintf("%d tables cannot be verified by key: %s", len(sk), strings.Join(sk, ", ")))
	}
	var dirty []model.TableID
	for id := range tt.dirtyKeyless {
		dirty = append(dirty, id)
	}
	if names := skippedNames(dirty); len(names) != 0 {
		why = append(why, "keyless tables changed and cannot be verified by delta: "+strings.Join(names, ", "))
	}
	if len(why) > 0 {
		return "", exitcode.New(exitcode.ErrVerifyIncomplete, exitcode.DataError,
			fmt.Sprintf("delta verify incomplete: %s; %d changed keys in %d tables verified, 0 mismatches; run `strand verify --mode sample` or `--mode full` on those tables",
				strings.Join(why, "; "), n, len(tables)), nil)
	}
	return fmt.Sprintf("delta verify: %d changed keys in %d tables, 0 mismatches", n, len(tables)), nil
}
