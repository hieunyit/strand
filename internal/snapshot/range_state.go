package snapshot

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"sync"
	"time"

	"strand/internal/checkpoint"
	"strand/internal/model"
)

// spec: 02 §5, design §6.1
// Invariant: RS-1 (Target không bao giờ hiển thị một row cũ hơn trạng thái nó đã có)

// DefaultMaxPendingCrossRange: mặc định của max_pending_cross_range (02 §6).
const DefaultMaxPendingCrossRange = 1024

// DefaultPendingMaxWait: thao tác xuyên range chờ quá mức này thì được đẩy lên đầu hàng đợi đọc (02 §6).
const DefaultPendingMaxWait = 30 * time.Second

// RangeStateManager điều phối trạng thái range cho các bảng trong quá trình snapshot song song với stream.
type RangeStateManager struct {
	mu     sync.RWMutex
	tables map[string]*TableRanges // schema.table -> TableRanges

	// MaxPendingCrossRange (max_pending_cross_range, 02 §6): số khóa chờ đọc lại của một bảng mà khi
	// đạt tới thì chúng được đọc ngay ở ranh giới chunk kế tiếp (đầu hàng đợi đọc), và cũng là số khóa
	// tối đa của một chunk re-read. ≤ 0 = DefaultMaxPendingCrossRange.
	MaxPendingCrossRange int
	// PendingMaxWait: khóa chờ lâu hơn mức này thì được đọc ngay ở ranh giới chunk kế tiếp.
	// ≤ 0 = DefaultPendingMaxWait.
	PendingMaxWait time.Duration
}

// TableRanges quản lý tập các chunk/range của một bảng.
type TableRanges struct {
	Table        model.TableID
	PKCol        string
	TailBLast    int64 // b_last: max(pk) sau khi đọc low (bản sao int64; xem Tail)
	HasTailBLast bool
	Chunks       []*Chunk
	// Codec: mã hóa PK của bảng (việc C); nil = PK một cột số nguyên. Tail: khóa b_last đã mã hóa —
	// khóa > Tail thuộc range "Xong" ngay từ đầu.
	Codec *PKCodec
	Tail  Bound

	// PendingDiscards: GTID của các event stream đã BỎ vì range còn "Chưa đọc". Ở MySQL, event
	// có trong binlog (stream thấy) TRƯỚC khi InnoDB commit xong (2PC: flush/sync binlog rồi mới
	// commit engine), nên SELECT của chunk đọc ngay sau đó có thể chưa thấy nó. Trước SELECT phải
	// chờ WAIT_FOR_EXECUTED_GTID_SET(tập này) để mọi event đã bỏ chắc chắn nằm trong read view.
	PendingDiscards *checkpoint.MySQLAppliedSet

	// Reread (chỉ source PG, 02 §8): khóa phải đọc lại từ source vì một UPDATE đổi PK mà cột TOAST
	// không đổi đã chuyển row tới khóa đó khi range của nó không còn "Chưa đọc". Giá trị là chunk
	// re-read hiện hành của khóa: rereadPending (đang gom khóa, "Chưa đọc") hoặc chunk đang đọc.
	// FindChunk tra map này TRƯỚC các chunk chính, nên khóa đang chờ đọc lại được xử lý như một range
	// "Chưa đọc" (event bị bỏ) dù range chính của nó đã "Xong".
	Reread map[Key]*Chunk
	// BoundSnap (source PG, plan mới): snapshot mà lần đọc biên [min, max] của plan nhìn thấy. Tại snapshot
	// đó bảng KHÔNG có row nào ngoài [min, max]. Txn visible với nó mà router chưa xử lý (nó đứng sau điểm
	// router lúc đăng ký — lag) vẫn sẽ đi qua router SAU ClearTarget; ở khóa ngoài mọi chunk ("Xong" tức
	// thì) mọi UPDATE thiếu cột TOAST của Txn đó nhắm vào row đã vắng ở snapshot (do Txn visible khác xóa/đổi
	// khóa), còn row nền tạo bởi Txn đã qua router thì ClearTarget đã xóa — apply sẽ ra ToastRowMissing.
	// Các event đó phải bị bỏ (staleOutside). nil = không áp dụng (MySQL, plan cũ chưa lưu snapshot).
	BoundSnap     *PGSnapshot
	rereadPending *Chunk
	rereadSince   []time.Time // thời điểm đánh dấu từng khóa, song song rereadPending.Keys
}

// NewRangeStateManager khởi tạo RangeStateManager mới.
func NewRangeStateManager() *RangeStateManager {
	return &RangeStateManager{
		tables: make(map[string]*TableRanges),
	}
}

// RegisterTable đăng ký bảng có PK một cột số nguyên với các chunk tạo theo StartPK/EndPK (API cũ).
func (m *RangeStateManager) RegisterTable(table model.TableID, pkCol string, chunks []*Chunk, tailBLast ...int64) {
	var tail *Bound
	if len(tailBLast) > 0 {
		b := IntBound(tailBLast[0])
		tail = &b
	}
	m.RegisterTableKeys(table, pkCol, nil, chunks, tail)
}

// RegisterTableKeys đăng ký bảng với codec PK (nil = số nguyên) và các chunk; tail (nếu có) là b_last.
func (m *RangeStateManager) RegisterTableKeys(table model.TableID, pkCol string, codec *PKCodec, chunks []*Chunk, tail *Bound) {
	m.mu.Lock()
	defer m.mu.Unlock()

	tr := &TableRanges{
		Table:  table,
		PKCol:  pkCol,
		Chunks: chunks,
		Reread: map[Key]*Chunk{},
		Codec:  codec,
	}
	if tail != nil {
		tr.Tail, tr.HasTailBLast = *tail, true
		if len(tail.V) == 1 {
			if v, err := toInt64(tail.V[0]); err == nil && codecOrInt(codec).IsSingleInt() {
				tr.TailBLast = v
			}
		}
	}
	for _, c := range chunks {
		c.codec = codec
		c.fillFromIntFields()
		c.syncIntFields()
		if c.BufferedChanges == nil {
			c.BufferedChanges = make(map[Key]*model.RowChange)
		}
	}
	sort.Slice(tr.Chunks, func(i, j int) bool { return tr.Chunks[i].Lo.K < tr.Chunks[j].Lo.K })
	m.tables[table.String()] = tr
}

// SetBoundSnapshot đặt TableRanges.BoundSnap cho bảng vừa đăng ký (gọi trong barrier, router dừng).
func (m *RangeStateManager) SetBoundSnapshot(table model.TableID, snap *PGSnapshot) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if tr, ok := m.tables[table.String()]; ok {
		tr.BoundSnap = snap
	}
}

// staleOutside: khóa k nằm ngoài mọi chunk (kể cả chunk re-read) và Txn xid visible với BoundSnap — row
// ở k đã vắng ở snapshot đăng ký, ClearTarget đã xóa row nền (xem BoundSnap).
func (tr *TableRanges) staleOutside(c *Chunk, pos model.Pos, xid uint64) bool {
	return c == nil && tr.BoundSnap != nil &&
		(tr.BoundSnap.BoundsLSN == 0 || (pos.Engine == model.EnginePG && pos.LSN != 0 && pos.LSN <= tr.BoundSnap.BoundsLSN)) &&
		tr.BoundSnap.Visible(xid)
}

// encodeKey mã hóa PK của bảng.
func (tr *TableRanges) encodeKey(vals []model.Value) (Key, error) {
	return codecOrInt(tr.Codec).Encode(vals)
}

// keyBound: cận gồm khóa vals của bảng.
func (tr *TableRanges) keyBound(vals []model.Value) (Bound, error) {
	k, err := tr.encodeKey(vals)
	if err != nil {
		return Bound{}, err
	}
	if codecOrInt(tr.Codec).IsSingleInt() {
		v, _ := toInt64(vals[0])
		return IntBound(v), nil // giá trị bind chuẩn hóa thành int64
	}
	return Bound{K: k, V: append([]model.Value(nil), vals...)}, nil
}

// RemoveTable gỡ bảng khỏi range-state sau khi snapshot xong (mọi event apply bình thường).
func (m *RangeStateManager) RemoveTable(table model.TableID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.tables, table.String())
}

// CarveChunk cắt chunk [start, end] ra khỏi range "Chưa đọc" bắt đầu đúng ở start (API số nguyên).
func (m *RangeStateManager) CarveChunk(table model.TableID, start, end int64) (*Chunk, error) {
	return m.CarveChunkKeys(table, IntBound(start), IntBound(end))
}

// CarveChunkKeys cắt chunk [lo, hi] ra khỏi range "Chưa đọc" bắt đầu đúng ở cận lo (phần còn lại — sau
// hi — vẫn "Chưa đọc"). Dùng cho keyset walk.
func (m *RangeStateManager) CarveChunkKeys(table model.TableID, lo, hi Bound) (*Chunk, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr, ok := m.tables[table.String()]
	if !ok {
		return nil, fmt.Errorf("table %s not registered", table)
	}
	for i, c := range tr.Chunks {
		if c.Lo.K != lo.K || c.Lo.Excl != lo.Excl {
			continue
		}
		if c.State != StatePending || !geLo(hi.K, c.Lo) || hi.K > c.Hi.K {
			return nil, fmt.Errorf("cannot carve [%s, %s] from chunk %s in state %s", boundLabel(tr.Codec, lo), boundLabel(tr.Codec, hi), c.KeyRange(), c.State)
		}
		if hi.K == c.Hi.K {
			return c, nil
		}
		restLo, ok := after(codecOrInt(tr.Codec), hi)
		if !ok {
			return c, nil
		}
		rest := &Chunk{ID: c.ID + 1, Table: c.Table, PKCol: c.PKCol, Lo: restLo, Hi: c.Hi,
			State: StatePending, BufferedChanges: map[Key]*model.RowChange{}, codec: tr.Codec}
		rest.syncIntFields()
		c.Hi = hi
		c.syncIntFields()
		if codecOrInt(tr.Codec).IsSingleInt() {
			c.EstimatedRows = SpanRows(c.StartPK, c.EndPK)
		}
		tr.Chunks = append(tr.Chunks[:i+1], append([]*Chunk{rest}, tr.Chunks[i+1:]...)...)
		return c, nil
	}
	return nil, fmt.Errorf("no pending chunk starts at %s in %s", boundLabel(tr.Codec, lo), table)
}

// StateCounts trả về số range theo trạng thái của từng bảng đang snapshot (metric).
func (m *RangeStateManager) StateCounts() map[string]map[string]int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := map[string]map[string]int{}
	for name, tr := range m.tables {
		c := map[string]int{}
		for _, ch := range tr.Chunks {
			c[ch.State.String()]++
		}
		out[name] = c
	}
	return out
}

// TableCount trả về số bảng đang snapshot.
func (m *RangeStateManager) TableCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.tables)
}

// IsRegistered cho biết bảng có đang được snapshot không.
func (m *RangeStateManager) IsRegistered(table model.TableID) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.tables[table.String()]
	return ok
}

// SetTailBLast thiết lập mốc max(pk) cho chunk đuôi [b_last, +inf) (API số nguyên).
func (m *RangeStateManager) SetTailBLast(table model.TableID, bLast int64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	tr, ok := m.tables[table.String()]
	if ok {
		tr.TailBLast = bLast
		tr.HasTailBLast = true
		tr.Tail = IntBound(bLast)
	}
}

// extractInt64PK trích xuất giá trị int64 của PK từ slice model.Value.
// Giá trị không biểu diễn chính xác được bằng int64 thì trả lỗi (không làm tròn, không tràn).
func extractInt64PK(key []model.Value) (int64, error) {
	if len(key) == 0 || key[0] == nil {
		return 0, fmt.Errorf("empty key")
	}
	switch v := key[0].(type) {
	case int:
		return int64(v), nil
	case int8:
		return int64(v), nil
	case int16:
		return int64(v), nil
	case int32:
		return int64(v), nil
	case int64:
		return v, nil
	case uint:
		if uint64(v) > math.MaxInt64 {
			return 0, fmt.Errorf("pk %d overflows int64", v)
		}
		return int64(v), nil
	case uint8:
		return int64(v), nil
	case uint16:
		return int64(v), nil
	case uint32:
		return int64(v), nil
	case uint64:
		if v > math.MaxInt64 {
			return 0, fmt.Errorf("pk %d overflows int64", v)
		}
		return int64(v), nil
	case float64:
		if v != math.Trunc(v) || v > math.MaxInt64 || v < math.MinInt64 {
			return 0, fmt.Errorf("pk %v is not an exact integer", v)
		}
		return int64(v), nil
	case string:
		return strconv.ParseInt(v, 10, 64)
	case []byte:
		return strconv.ParseInt(string(v), 10, 64)
	default:
		return 0, fmt.Errorf("unsupported pk type %T", key[0])
	}
}

// FindChunk tìm chunk chứa khóa số nguyên pk (API số nguyên, xem FindChunkKey).
func (tr *TableRanges) FindChunk(pk int64) *Chunk {
	return tr.FindChunkKey(EncodeInt64(pk))
}

// FindChunkKey tìm chunk chứa khóa k: chunk re-read của khóa nếu có (xem Reread), ngược lại chunk chính
// (tìm kiếm nhị phân; Chunks được sắp theo Lo, các range không giao nhau).
func (tr *TableRanges) FindChunkKey(k Key) *Chunk {
	if c := tr.Reread[k]; c != nil {
		return c
	}
	return tr.findMain(k)
}

// findMain tìm chunk chính (keyset walk) chứa k; nil = "Xong".
func (tr *TableRanges) findMain(k Key) *Chunk {
	// Quy tắc chunk đuôi: khóa > b_last thuộc range "Xong" ngay từ đầu.
	if tr.HasTailBLast && k > tr.Tail.K {
		return nil
	}
	i := sort.Search(len(tr.Chunks), func(n int) bool { return tr.Chunks[n].Hi.K >= k })
	if i < len(tr.Chunks) && tr.Chunks[i].contains(k) {
		return tr.Chunks[i]
	}
	return nil
}

// HandleStreamEvent quyết định hành vi (Discard, Buffer, Apply) đối với một stream row change.
// spec: 02 §5, design §6.1
func (m *RangeStateManager) HandleStreamEvent(event *model.RowChange, pos model.Pos) (Action, *Chunk) {
	return m.HandleStreamEventXID(event, pos, 0)
}

// HandleStreamEventXID như HandleStreamEvent, kèm xid top-level của Txn (source PG; 0 với MySQL).
// Chunk có LowSnapshot (PG) bỏ event khi Txn visible với snapshot đó, ngược lại gộp theo PK.
func (m *RangeStateManager) HandleStreamEventXID(event *model.RowChange, pos model.Pos, xid uint64) (Action, *Chunk) {
	m.mu.Lock()
	defer m.mu.Unlock()

	tr, ok := m.tables[event.Table.String()]
	if !ok {
		// Bảng không nằm trong snapshot -> Apply trực tiếp
		return ActionApply, nil
	}
	return m.handleLocked(tr, event, pos, xid)
}

// handleLocked: phần chung của HandleStreamEventXID (đã giữ m.mu, bảng đã đăng ký).
func (m *RangeStateManager) handleLocked(tr *TableRanges, event *model.RowChange, pos model.Pos, xid uint64) (Action, *Chunk) {
	pk, err := tr.encodeKey(event.Key)
	if err != nil {
		// Bảng đang snapshot nhưng không xác định được range: KHÔNG được apply thẳng (RS-1).
		return ActionReject, nil
	}

	chunk := tr.FindChunkKey(pk)
	if chunk == nil {
		// Không thuộc bất kỳ chunk snapshot nào (ví dụ nằm sau b_last hoặc đã xong) -> Apply bình thường,
		// trừ UPDATE thiếu cột TOAST của Txn đã nằm trong snapshot đăng ký (staleOutside): row nền không còn.
		if tr.staleOutside(chunk, pos, xid) && hasUnchanged(event) {
			return ActionDiscard, nil
		}
		return ActionApply, nil
	}

	switch chunk.State {
	case StatePending:
		// spec: 02 §5 "Chưa đọc: Bỏ. Chunk đọc sau đó có read view mới hơn, nên đã thấy event này".
		// Điều này chỉ đúng khi event đã commit ở engine: ghi lại GTID để BeginReading/chờ (xem PendingDiscards).
		if pos.GTID != "" {
			if tr.PendingDiscards == nil {
				tr.PendingDiscards = checkpoint.NewMySQLAppliedSet()
			}
			tr.PendingDiscards.Add(pos)
		}
		return ActionDiscard, chunk

	case StateFlushing:
		if chunk.unlockedFlush {
			// Chunk đang được ghi xuống target ngoài khóa: flush đã merge buffer, event mới mà buffer vào đây
			// sẽ mất khi MarkDone. Chỉ xảy ra khi router chạy trong lúc Barrier đáng lẽ đã dừng nó — dừng
			// pipeline (RS-1) thay vì mất event âm thầm.
			return ActionReject, chunk
		}
		fallthrough
	case StateReading, StateRendezvous:
		// spec: 02 §5 "Đang đọc / Chờ điểm hẹn: GTID ∈ low: bỏ. Ngược lại: gộp theo PK vào buffer có thứ tự, chỉ giữ image cuối"
		// Source PG: "∈ low" là "Txn visible với snapshot S0 của chunk" (pg_watermark.go).
		if inLow(chunk, pos, xid) {
			// Read view của chunk (sau low) đã phản ánh event này hoặc trạng thái mới hơn, nên mọi
			// ảnh CŨ HƠN của cùng PK còn trong buffer (vd. buffer lúc chunk chưa có low) đã lỗi thời:
			// phải bỏ cả nó, nếu không flush sẽ ghi ảnh cũ đè lên snapshot (vd. INSERT rồi DELETE ∈ low
			// → row "hồi sinh" ở target).
			delete(chunk.BufferedChanges, pk)
			return ActionDiscard, chunk
		}
		// Gộp theo PK vào buffer
		if chunk.BufferedChanges == nil {
			chunk.BufferedChanges = make(map[Key]*model.RowChange)
		}
		if prev, ok := chunk.BufferedChanges[pk]; ok && prev.Op != model.OpDelete && hasUnchanged(event) {
			// UPDATE của PG không gửi cột TOAST không đổi: giá trị của nó là giá trị của ảnh trước
			// (ảnh đang nằm trong buffer). Ảnh cuối phải đầy đủ để flush thay cả row.
			event = fillUnchanged(event, prev)
		}
		chunk.BufferedChanges[pk] = event
		return ActionBuffer, chunk

	case StateDone:
		// Range đã hoàn thành -> Apply bình thường
		return ActionApply, chunk

	default:
		return ActionApply, chunk
	}
}

// inLow: event (Txn pos/xid) đã được phản ánh trong read view của chunk đang đọc — GTID ∈ low (MySQL)
// hoặc Txn visible với S0 (PG).
func inLow(chunk *Chunk, pos model.Pos, xid uint64) bool {
	in := chunk.LowWatermark != nil && chunk.LowWatermark.Contains(pos)
	if chunk.LowSnapshot != nil {
		in = chunk.LowSnapshot.Visible(xid)
	}
	return in
}

// StreamActionResult chứa kết quả xử lý của một stream event hoặc sub-event (sau khi tách đổi PK).
type StreamActionResult struct {
	Action Action
	Chunk  *Chunk
	Event  *model.RowChange
}

// SplitStreamEvent tách một row change thành hai nửa độc lập nếu đây là UPDATE đổi PK (OldKey != nil):
// 1. Tombstone (OpDelete) cho OldKey
// 2. Upsert (OpInsert) cho Key mới
// spec: 02 §5, §8, design §6.1
func SplitStreamEvent(event *model.RowChange) []*model.RowChange {
	if event == nil {
		return nil
	}
	if len(event.OldKey) == 0 {
		return []*model.RowChange{event}
	}

	tombstone := &model.RowChange{
		Table: event.Table,
		Op:    model.OpDelete,
		Key:   event.OldKey,
	}

	upsert := &model.RowChange{
		Table:       event.Table,
		Op:          model.OpInsert,
		Key:         event.Key,
		UniqueKeys:  event.UniqueKeys,
		ForeignKeys: event.ForeignKeys,
		Cols:        event.Cols,
	}

	return []*model.RowChange{tombstone, upsert}
}

// HandleStreamEventWithPKSplit xử lý một stream event, tự động tách thành tombstone và upsert nếu là UPDATE đổi PK.
func (m *RangeStateManager) HandleStreamEventWithPKSplit(event *model.RowChange, pos model.Pos) []StreamActionResult {
	return m.HandleStreamEventWithPKSplitXID(event, pos, 0)
}

// HandleStreamEventWithPKSplitXID như HandleStreamEventWithPKSplit, kèm xid top-level (source PG).
func (m *RangeStateManager) HandleStreamEventWithPKSplitXID(event *model.RowChange, pos model.Pos, xid uint64) []StreamActionResult {
	subEvents := SplitStreamEvent(event)
	results := make([]StreamActionResult, 0, len(subEvents))
	for _, sub := range subEvents {
		action, chunk := m.HandleStreamEventXID(sub, pos, xid)
		results = append(results, StreamActionResult{
			Action: action,
			Chunk:  chunk,
			Event:  sub,
		})
	}
	return results
}

// BeginReading chuyển chunk sang "Đang đọc" khi CHƯA có low watermark (mọi event sau đó được
// buffer, không bỏ) và trả về tập GTID các event đã bị bỏ của bảng. Bên đọc phải chờ tập đó
// visible trên kết nối đọc chunk (WAIT_FOR_EXECUTED_GTID_SET) trước SELECT, rồi gọi
// ConfirmVisible để thu gọn tập.
func (m *RangeStateManager) BeginReading(chunk *Chunk) *checkpoint.MySQLAppliedSet {
	m.mu.Lock()
	defer m.mu.Unlock()
	chunk.LowWatermark = nil
	chunk.State = StateReading
	if tr, ok := m.tables[chunk.Table.String()]; ok && tr.PendingDiscards != nil {
		return tr.PendingDiscards.Clone().(*checkpoint.MySQLAppliedSet)
	}
	return checkpoint.NewMySQLAppliedSet()
}

// ConfirmVisible loại khỏi PendingDiscards các GTID đã được xác nhận visible (đã commit nên
// visible với mọi read view sau này).
func (m *RangeStateManager) ConfirmVisible(table model.TableID, visible *checkpoint.MySQLAppliedSet) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if tr, ok := m.tables[table.String()]; ok && tr.PendingDiscards != nil && visible != nil {
		tr.PendingDiscards.Subtract(visible)
	}
}

// SplitReading cắt chunk đang "Đang đọc" ở cut (review R10: lần đọc chạm max_chunk_bytes): chunk giữ
// [StartPK, cut]; phần [cut+1, EndPK] thành chunk mới cũng "Đang đọc", cùng low watermark / snapshot S0,
// nhận phần buffer có khóa > cut, và được đọc tiếp sau khi chunk đầu flush.
//
// Vì sao đọc phần đuôi muộn hơn vẫn đúng (RS-1/2): buffer giữ ảnh CUỐI của mỗi khóa trong (low, high]
// và ghi đè row snapshot khi merge, nên với khóa có event trong khoảng đó kết quả là ảnh cuối, không
// phụ thuộc lúc SELECT; khóa không có event thì row SELECT ở bất kỳ thời điểm nào trong (low, high] đều
// bằng nhau. Chỉ cần SELECT sau low (visible mọi Txn ∈ low) và high lấy sau SELECT — như chia đôi theo
// timeout vẫn làm. Event của phần đuôi tiếp tục được buffer (không bị bỏ).
func (m *RangeStateManager) SplitReading(chunk *Chunk, cut Bound) (*Chunk, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if chunk.State != StateReading || chunk.KeySet != nil || !geLo(cut.K, chunk.Lo) || cut.K >= chunk.Hi.K {
		return nil, fmt.Errorf("cannot split chunk %s (state %s) at %s", chunk.KeyRange(), chunk.State, boundLabel(chunk.codec, cut))
	}
	tr, ok := m.tables[chunk.Table.String()]
	if !ok {
		return nil, fmt.Errorf("table %s not registered", chunk.Table)
	}
	idx := -1
	for i, c := range tr.Chunks {
		if c == chunk {
			idx = i
			break
		}
	}
	if idx < 0 {
		return nil, fmt.Errorf("chunk %s of %s is not a main range", chunk.KeyRange(), chunk.Table)
	}
	restLo, ok := after(codecOrInt(tr.Codec), cut)
	if !ok {
		return nil, fmt.Errorf("cannot split chunk of %s after the largest key", chunk.Table)
	}
	rest := &Chunk{ID: chunk.ID*10 + 3, Table: chunk.Table, PKCol: chunk.PKCol, Lo: restLo, Hi: chunk.Hi,
		IsTail: chunk.IsTail, EstimatedRows: chunk.EstimatedRows, State: StateReading,
		LowWatermark: chunk.LowWatermark, LowSnapshot: chunk.LowSnapshot,
		BufferedChanges: map[Key]*model.RowChange{}, Continuation: true, codec: tr.Codec, readLimit: chunk.readLimit}
	for pk, rc := range chunk.BufferedChanges {
		if pk > cut.K {
			rest.BufferedChanges[pk] = rc
			delete(chunk.BufferedChanges, pk)
		}
	}
	chunk.Hi, chunk.IsTail = cut, false
	chunk.syncIntFields()
	rest.syncIntFields()
	if codecOrInt(tr.Codec).IsSingleInt() {
		chunk.EstimatedRows = SpanRows(chunk.StartPK, chunk.EndPK)
		rest.EstimatedRows = SpanRows(rest.StartPK, rest.EndPK)
	}
	tr.Chunks = append(tr.Chunks[:idx+1], append([]*Chunk{rest}, tr.Chunks[idx+1:]...)...)
	return rest, nil
}

// StartReading chuyển trạng thái chunk sang StateReading kèm low watermark.
func (m *RangeStateManager) StartReading(chunk *Chunk, low checkpoint.AppliedSet) {
	m.mu.Lock()
	defer m.mu.Unlock()

	chunk.LowWatermark = low
	chunk.State = StateReading
}

// StartReadingPG gắn low = snapshot S0 (source PG) cho chunk đang "Đang đọc".
func (m *RangeStateManager) StartReadingPG(chunk *Chunk, low *PGSnapshot) {
	m.mu.Lock()
	defer m.mu.Unlock()
	chunk.LowSnapshot = low
	chunk.State = StateReading
}

// FinishReading chuyển trạng thái chunk sang StateRendezvous kèm high watermark và rows snapshot.
func (m *RangeStateManager) FinishReading(chunk *Chunk, high checkpoint.AppliedSet, rows []*model.RowChange) {
	m.mu.Lock()
	defer m.mu.Unlock()

	chunk.SnapshotRows = rows
	chunk.HighWatermark = high
	chunk.State = StateRendezvous
}

// MergeLocked thực hiện merge có thứ tự snapshot và buffer trong khi đã giữ lock.
func (m *RangeStateManager) MergeLocked(chunk *Chunk) []*model.RowChange {
	chunk.State = StateFlushing

	// Khóa đang chờ một lần đọc lại KHÁC (Reread trỏ tới chunk khác chunk này) không được ghi ở flush
	// này: flush xóa nó ở target (DELETE cả range/tập khóa), và lần đọc lại sau đó — luôn chạy sau flush
	// này vì chunk được đọc tuần tự — mang về trạng thái đúng (xem HandleToastPKChangeXID).
	var tr *TableRanges
	if t, ok := m.tables[chunk.Table.String()]; ok && len(t.Reread) > 0 {
		tr = t
	}
	codec := intCodec
	if t, ok := m.tables[chunk.Table.String()]; ok {
		codec = codecOrInt(t.Codec)
	}
	skip := func(pk Key) bool {
		if tr == nil {
			return false
		}
		c := tr.Reread[pk]
		return c != nil && c != chunk
	}

	mergedMap := make(map[Key]*model.RowChange)

	// 1. Nạp snapshot rows. Khóa không mã hóa được thì ghi lỗi vào chunk (FlushChunk dừng) — không bỏ
	// row âm thầm: flush sẽ xóa/không ghi nó ở target dù nó còn ở source.
	encoded, encErr := chunk.preKeys, chunk.preKeysErr
	if encoded == nil && encErr == nil {
		encoded, encErr = encodeSnapshotKeys(codec, chunk.SnapshotRows)
	}
	chunk.preKeys, chunk.preKeysErr = nil, nil
	chunk.mergeErr = encErr
	if encErr == nil {
		for i, row := range chunk.SnapshotRows {
			if pk := encoded[i]; !skip(pk) {
				mergedMap[pk] = row
			}
		}
	}

	// 2. Gộp buffer (buffer override snapshot)
	for pk, bufChange := range chunk.BufferedChanges {
		if skip(pk) {
			continue
		}
		if bufChange.Op == model.OpDelete {
			// Tombstone: xóa khỏi tập merge
			delete(mergedMap, pk)
		} else {
			if base, ok := mergedMap[pk]; ok && hasUnchanged(bufChange) {
				// Cột TOAST không đổi từ ảnh đầu tiên trong buffer trở đi: giá trị = giá trị của row
				// trước ảnh đó, mà row snapshot phản ánh (đọc sau S0, xem pg_snapshot.go).
				bufChange = fillUnchanged(bufChange, base)
			}
			// Update hoặc Insert mới: override giá trị snapshot
			mergedMap[pk] = bufChange
		}
	}

	// 3. Sắp xếp kết quả theo thứ tự PK
	var keys []Key
	for k := range mergedMap {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		return keys[i] < keys[j]
	})

	var result []*model.RowChange
	for _, k := range keys {
		result = append(result, mergedMap[k])
	}

	return result
}

// encodeSnapshotKeys mã hóa khóa của các row snapshot (thuần: chỉ phụ thuộc codec và rows). PKWeight
// có WeighMany thì tính theo lô (một truy vấn WEIGHT_STRING mỗi lô thay vì mỗi row). Không cần
// RangeStateManager.mu: FlushChunk gọi TRƯỚC khi lấy khóa (precomputeKeys), để truy vấn source của
// weight không nằm trong đoạn găng mà router và các reader bảng khác cũng cần.
func encodeSnapshotKeys(codec *PKCodec, rows []*model.RowChange) ([]Key, error) {
	if len(rows) == 0 {
		return []Key{}, nil
	}
	if codec.WeighMany != nil {
		// PKWeight normally asks MySQL for WEIGHT_STRING. Precompute those values in batches;
		// encoding each row individually would otherwise issue one source query per row.
		tuples := make([][]model.Value, len(rows))
		for i, row := range rows {
			tuples[i] = row.Key
		}
		out, err := codec.EncodeMany(tuples)
		if err != nil {
			return nil, fmt.Errorf("encode snapshot primary keys in batch: %w", err)
		}
		return out, nil
	}
	out := make([]Key, len(rows))
	for i, row := range rows {
		pk, err := codec.Encode(row.Key)
		if err != nil {
			return nil, fmt.Errorf("primary key of a snapshot row: %w", err)
		}
		out[i] = pk
	}
	return out, nil
}

// precomputeKeys mã hóa trước khóa của row snapshot của chunk (ngoài RangeStateManager.mu); MergeLocked
// dùng kết quả này thay vì tự mã hóa trong đoạn găng.
func (c *Chunk) precomputeKeys() {
	c.preKeys, c.preKeysErr = encodeSnapshotKeys(codecOrInt(c.codec), c.SnapshotRows)
}

// HasUnchanged: row có cột TOAST không đổi (giá trị vắng mặt, chỉ source PG).
func HasUnchanged(rc *model.RowChange) bool { return hasUnchanged(rc) }

func hasUnchanged(rc *model.RowChange) bool {
	for _, c := range rc.Cols {
		if c.Unchanged {
			return true
		}
	}
	return false
}

// fillUnchanged trả bản sao rc với cột Unchanged lấy giá trị từ base (cùng tên cột); cột base không có
// thì giữ nguyên dấu Unchanged (bên flush sẽ từ chối).
func fillUnchanged(rc, base *model.RowChange) *model.RowChange {
	vals := make(map[string]model.ColValue, len(base.Cols))
	for _, c := range base.Cols {
		vals[c.Name] = c
	}
	out := *rc
	out.Cols = make([]model.ColValue, len(rc.Cols))
	for i, c := range rc.Cols {
		out.Cols[i] = c
		if c.Unchanged {
			if b, ok := vals[c.Name]; ok && !b.Unchanged {
				out.Cols[i] = model.ColValue{Name: c.Name, Value: b.Value}
			}
		}
	}
	return &out
}

// MarkDoneLocked đánh dấu hoàn thành cho chunk và chuyển sang StateDone trong khi đã giữ lock.
func (m *RangeStateManager) MarkDoneLocked(chunk *Chunk) {
	if chunk.KeySet != nil {
		// Chunk re-read xong: khóa của nó về lại range chính (đã "Xong"), trừ khóa đã được đánh dấu
		// đọc lại lần nữa trong lúc chunk này đang đọc.
		if tr, ok := m.tables[chunk.Table.String()]; ok {
			for _, b := range chunk.KeySet {
				if tr.Reread[b.K] == chunk {
					delete(tr.Reread, b.K)
				}
			}
		}
	}
	chunk.State = StateDone
	chunk.unlockedFlush = false
	chunk.SnapshotRows = nil
	chunk.BufferedChanges = make(map[Key]*model.RowChange)
}

// MergeAndFlush thực hiện merge có thứ tự row snapshot với buffer theo PK (phiên bản thread-safe).
func (m *RangeStateManager) MergeAndFlush(chunk *Chunk) []*model.RowChange {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.MergeLocked(chunk)
}

// MarkDone đánh dấu hoàn thành flush cho chunk và giải phóng bộ nhớ tạm (phiên bản thread-safe).
func (m *RangeStateManager) MarkDone(chunk *Chunk) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.MarkDoneLocked(chunk)
}
