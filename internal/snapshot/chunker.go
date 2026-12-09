package snapshot

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"strand/internal/model"
)

// spec: 02 §5, design §6.1

// Chunker cung cấp các tiện ích chia chunk, xử lý timeout và giới hạn byte theo spec.
type Chunker struct {
	splitCounter atomic.Int64 // Đếm số lần chia chunk do timeout hoặc byte vượt ngưỡng
}

// NewChunker tạo Chunker mới.
func NewChunker() *Chunker {
	return &Chunker{}
}

// SplitCount trả về số lần chia chunk đã diễn ra.
func (c *Chunker) SplitCount() int64 {
	return c.splitCounter.Load()
}

// PlanChunks tạo danh sách các chunk có độ lớn defaultRows trong khoảng [minPK, maxPK].
func (c *Chunker) PlanChunks(table model.TableID, pkCol string, minPK, maxPK int64, defaultRows int64) []*Chunk {
	if defaultRows <= 0 {
		defaultRows = 5000
	}
	if minPK > maxPK {
		return nil
	}

	var chunks []*Chunk
	var chunkID int64 = 1
	curr := minPK
	for curr <= maxPK {
		// Không tính curr+defaultRows-1 trực tiếp: tràn int64 khi curr gần MaxInt64.
		end := maxPK
		if uint64(maxPK)-uint64(curr) >= uint64(defaultRows) {
			end = curr + defaultRows - 1
		}
		chunks = append(chunks, &Chunk{
			ID:              chunkID,
			Table:           table,
			PKCol:           pkCol,
			StartPK:         curr,
			EndPK:           end,
			EstimatedRows:   SpanRows(curr, end),
			State:           StatePending,
			BufferedChanges: make(map[Key]*model.RowChange),
		})
		chunkID++
		if end >= maxPK {
			break // end == maxPK có thể là MaxInt64: end+1 tràn thành MinInt64 và lặp vô hạn
		}
		curr = end + 1
	}
	return chunks
}

// SplitChunk chia đôi một chunk thành hai sub-chunks [Start, Mid] và [Mid+1, End].
// Trả về false nếu không thể chia thêm (ví dụ chunk chỉ có <= MinChunkRows hàng).
func (c *Chunker) SplitChunk(chunk *Chunk, minRows int64) (*Chunk, *Chunk, bool) {
	if minRows <= 0 {
		minRows = 1
	}
	if !codecOrInt(chunk.codec).IsSingleInt() {
		// Khóa tổng quát không có "điểm giữa" tính được trong Go: không chia đôi theo khóa (chunk của
		// keyset walk đã giới hạn theo số row; byte được giới hạn bằng cắt chunk, xem ReadChunkAdaptive).
		return nil, nil, false
	}
	if chunk.RowCount() <= minRows || chunk.EndPK <= chunk.StartPK {
		return nil, nil, false
	}

	mid := MidPK(chunk.StartPK, chunk.EndPK)
	if mid >= chunk.EndPK {
		mid = chunk.StartPK
	}

	left := &Chunk{
		ID:              chunk.ID*10 + 1,
		Table:           chunk.Table,
		PKCol:           chunk.PKCol,
		StartPK:         chunk.StartPK,
		EndPK:           mid,
		EstimatedRows:   SpanRows(chunk.StartPK, mid),
		State:           chunk.State,
		LowWatermark:    chunk.LowWatermark,
		HighWatermark:   chunk.HighWatermark,
		BufferedChanges: make(map[Key]*model.RowChange),
	}

	right := &Chunk{
		ID:              chunk.ID*10 + 2,
		Table:           chunk.Table,
		PKCol:           chunk.PKCol,
		StartPK:         mid + 1,
		EndPK:           chunk.EndPK,
		EstimatedRows:   SpanRows(mid+1, chunk.EndPK),
		State:           chunk.State,
		LowWatermark:    chunk.LowWatermark,
		HighWatermark:   chunk.HighWatermark,
		BufferedChanges: make(map[Key]*model.RowChange),
	}

	left.codec, right.codec = chunk.codec, chunk.codec
	left.fillFromIntFields()
	right.fillFromIntFields()
	c.splitCounter.Add(1)
	return left, right, true
}

// QueryChunkFunc là hàm thực hiện query SELECT cho một chunk, theo thứ tự PK tăng dần. Khi maxBytes > 0,
// hàm PHẢI dừng quét ngay sau row làm tổng byte đạt maxBytes (các row đã trả phủ trọn [StartPK, pk của
// row cuối]) — để RAM giữ cho một chunk không vượt trần (review R10). maxBytes ≤ 0: không giới hạn.
// Trả về rows, tổng byte ước tính của rows, và lỗi.
type QueryChunkFunc func(ctx context.Context, chunk *Chunk, maxBytes int64) ([]*model.RowChange, int64, error)

// ChunkRead là kết quả ReadChunkAdaptive. Truncated: chỉ đọc được [chunk.StartPK, Cut] trong ngân sách
// max_chunk_bytes; phần [Cut+1, chunk.EndPK] chưa đọc và phải được tách thành chunk riêng
// (RangeStateManager.SplitReading) rồi đọc tiếp — KHÔNG ghép lại trong RAM.
type ChunkRead struct {
	Rows      []*model.RowChange
	Bytes     int64
	Cut       Bound
	CutPK     int64 // Cut của PK số nguyên (bản sao int64)
	Truncated bool
}

// ReadChunkAdaptive đọc dữ liệu của một chunk và tự động thích ứng theo các quy tắc trong spec/02 §5:
//  1. Timeout SELECT của chunk (mặc định 5s): Hủy, chia nhỏ, chạy lại. PK một cột số nguyên: chia đôi
//     theo khóa. Khóa tổng quát (chuỗi, tuple — không có "điểm giữa"): đọc lại với giới hạn số row
//     (ORDER BY khóa LIMIT n, n giảm một nửa mỗi lần hết giờ); kết quả bị cắt ở khóa cuối đã đọc
//     (Truncated) và phần còn lại đọc tiếp như khi chạm max_chunk_bytes, bắt đầu từ cỡ n vừa đọc được.
//     QUY TẮC BẮT BUỘC: Không áp timeout khi chunk (hoặc giới hạn) chỉ còn 1 row (min_chunk_rows = 1) —
//     một lần đọc chậm không bao giờ làm hỏng pipeline, chỉ làm snapshot chậm lại.
//  2. max_chunk_bytes (mặc định 64MB) là trần RAM của phần đã đọc (review R10): truy vấn dừng khi chạm
//     trần và kết quả bị cắt ở khóa cuối đã đọc (Truncated). Trần vượt tối đa một row: row lớn hơn
//     max_chunk_bytes vẫn được đọc (một mình), không gây vòng lặp.
func (c *Chunker) ReadChunkAdaptive(
	ctx context.Context,
	chunk *Chunk,
	opts ChunkOptions,
	queryFn QueryChunkFunc,
) (ChunkRead, error) {
	if opts.MinChunkRows <= 0 {
		opts.MinChunkRows = 1
	}
	if opts.MaxChunkBytes <= 0 {
		opts.MaxChunkBytes = 64 * 1024 * 1024
	}
	chunk.fillFromIntFields() // chunk dựng bằng API int64 (không qua range-state)
	return c.readBounded(ctx, chunk, opts, queryFn, opts.MaxChunkBytes)
}

// isQueryTimeout: lần SELECT hỏng vì hết opts.Timeout của chính nó (không phải vì ctx cha bị hủy). Driver
// có thể trả lỗi khác (ví dụ kết nối bị đóng giữa chừng) khi deadline cắt ngang lúc đang đọc row, nên xét
// cả trạng thái của queryCtx.
func isQueryTimeout(ctx, queryCtx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(queryCtx.Err(), context.DeadlineExceeded)
}

// selectStats: what a QueryChunkFunc measured around its SELECT alone (not the connection or the wait for
// the low watermark that come before it), so the chunker sizes the next read and recognises a timeout of
// the SELECT itself. A QueryChunkFunc that does not record it falls back to the whole call.
type selectStats struct {
	measured bool
	elapsed  time.Duration
	timedOut bool
}

type selectStatsKey struct{}

// RecordSelect is called by a QueryChunkFunc right after its SELECT: start is when the SELECT was sent,
// selectCtx the context it ran under (ctx is the one the chunker passed in).
func RecordSelect(ctx context.Context, start time.Time, selectCtx context.Context) {
	if st, ok := ctx.Value(selectStatsKey{}).(*selectStats); ok {
		st.measured, st.elapsed = true, time.Since(start)
		st.timedOut = errors.Is(selectCtx.Err(), context.DeadlineExceeded)
	}
}

func (c *Chunker) readBounded(ctx context.Context, chunk *Chunk, opts ChunkOptions, queryFn QueryChunkFunc, budget int64) (ChunkRead, error) {
	splittable := codecOrInt(chunk.codec).IsSingleInt()
	// limit > 0: chỉ đọc tối đa limit row đầu của chunk (khóa tổng quát sau khi hết giờ, xem ReadChunkAdaptive).
	limit := chunk.readLimit
	if splittable {
		limit = 0
	}
	defer func() { chunk.queryLimit = 0 }()
	for {
		rowsWanted := chunk.RowCount()
		if limit > 0 && limit < rowsWanted {
			rowsWanted = limit
		} else {
			limit = 0
		}
		chunk.queryLimit = limit
		// "Không áp khi chunk chỉ còn 1 row" -> Chạy trực tiếp với parent ctx (không áp opts.Timeout)
		isSingleRow := rowsWanted <= opts.MinChunkRows

		st := &selectStats{}
		base := context.WithValue(ctx, selectStatsKey{}, st)
		var queryCtx context.Context
		var cancel context.CancelFunc
		if !isSingleRow && opts.Timeout > 0 {
			queryCtx, cancel = context.WithTimeout(base, opts.Timeout)
		} else {
			queryCtx, cancel = context.WithCancel(base) // spec 02 §5: no timeout once the chunk is one row
		}
		start := time.Now()
		rows, totalBytes, err := queryFn(queryCtx, chunk, budget)
		elapsed := time.Since(start)
		timedOut := err != nil && !isSingleRow && isQueryTimeout(ctx, queryCtx, err)
		if st.measured {
			// Only the SELECT counts: a slow wait for the watermark is neither a timeout nor a slow read.
			elapsed = st.elapsed
			timedOut = err != nil && !isSingleRow && ctx.Err() == nil && st.timedOut
		}
		cancel()
		if err != nil {
			if timedOut && splittable {
				// Timeout của câu SELECT chunk: chia đôi, đọc nửa trái rồi nửa phải với phần ngân sách còn lại.
				if left, right, ok := c.SplitChunk(chunk, opts.MinChunkRows); ok {
					l, err := c.readBounded(ctx, left, opts, queryFn, budget)
					if err != nil {
						return ChunkRead{}, err
					}
					if l.Truncated {
						return l, nil
					}
					if l.Bytes >= budget {
						return ChunkRead{Rows: l.Rows, Bytes: l.Bytes, Cut: left.Hi, CutPK: left.EndPK, Truncated: true}, nil
					}
					r, err := c.readBounded(ctx, right, opts, queryFn, budget-l.Bytes)
					if err != nil {
						return ChunkRead{}, err
					}
					return ChunkRead{Rows: append(l.Rows, r.Rows...), Bytes: l.Bytes + r.Bytes, Cut: r.Cut, CutPK: r.CutPK, Truncated: r.Truncated}, nil
				}
			}
			if timedOut && !splittable {
				// Khóa tổng quát: không chia đôi theo khóa được — đọc lại phần đầu của chunk với nửa số row.
				next := rowsWanted / 2
				if rowsWanted == math.MaxInt64 { // không có ước lượng: bắt đầu từ cỡ chunk mặc định
					next = opts.DefaultChunkRows
					if next <= 0 {
						next = 5000
					}
				}
				if next < opts.MinChunkRows {
					next = opts.MinChunkRows
				}
				limit = next
				c.splitCounter.Add(1)
				continue
			}
			return ChunkRead{}, fmt.Errorf("chunk read query failed (chunk %s): %w", chunk.KeyRange(), err)
		}
		out := ChunkRead{Rows: rows, Bytes: totalBytes, Cut: chunk.Hi, CutPK: chunk.EndPK}
		limited := limit > 0 && int64(len(rows)) >= limit
		if len(rows) > 0 && (limited || (budget > 0 && totalBytes >= budget)) {
			codec := codecOrInt(chunk.codec)
			vals := rows[len(rows)-1].Key
			k, err := codec.Encode(vals)
			if err != nil {
				return ChunkRead{}, fmt.Errorf("chunk %s: %w", chunk.KeyRange(), err)
			}
			if k < chunk.Hi.K {
				out.Cut, out.Truncated = Bound{K: k, V: append([]model.Value(nil), vals...)}, true
				if codec.IsSingleInt() {
					out.CutPK, _ = toInt64(vals[0])
					out.Cut = IntBound(out.CutPK)
				}
			}
		}
		if limit > 0 {
			// Cỡ cho phần còn lại (SplitReading chép sang chunk tiếp): tăng gấp đôi khi lần đọc nhanh hẳn so với
			// timeout, để snapshot quay lại cỡ chunk bình thường khi source hết chậm.
			if opts.Timeout > 0 && elapsed < opts.Timeout/4 {
				limit *= 2
			}
			chunk.readLimit = limit
		}
		return out, nil
	}
}
