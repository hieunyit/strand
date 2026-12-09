package snapshot

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"

	"strand/internal/checkpoint"
	"strand/internal/model"
)

// spec: 02 §5, design §6.1
// invariant: RS-1, RS-2

// WaitExecutedGTIDTimeoutSeconds là timeout (giây) của WAIT_FOR_EXECUTED_GTID_SET trước SELECT
// của chunk (02 §2 RS-2, §5 Watermark).
const WaitExecutedGTIDTimeoutSeconds = 30

// waitGTIDMaxAttempts giới hạn số lần chờ lại khi WAIT_FOR_EXECUTED_GTID_SET hết giờ (replica trễ).
const waitGTIDMaxAttempts = 10

// ChunkConn là một kết nối đọc chunk. WAIT_FOR_EXECUTED_GTID_SET và SELECT của chunk phải
// chạy trên CÙNG kết nối (cùng server) thì kết quả chờ mới có nghĩa với read view của SELECT (RS-2).
type ChunkConn interface {
	WaitForExecutedGTIDSet(ctx context.Context, gtidSet string, timeoutSeconds int) (sql.NullInt64, error)
	// QueryChunk: SELECT chunk theo PK; maxBytes > 0 thì dừng ngay sau row làm tổng byte đạt maxBytes
	// (xem QueryChunkFunc).
	QueryChunk(ctx context.Context, query string, args []any, columnNames []string, pkIdxs []int, table model.TableID, maxBytes int64) ([]*model.RowChange, int64, error)
	Close() error
}

// PosWatermarks là watermark của snapshot ở chế độ vị trí binlog (source MySQL không GTID): thay
// gtid_executed + WAIT_FOR_EXECUTED_GTID_SET bằng vị trí binlog (file, end_log_pos). Tập trả về là
// checkpoint.MySQLPosAppliedSet mốc base = vị trí đó, nên range-state dùng lại nguyên Contains(pos) của
// "GTID ∈ low": event có vị trí KẾT THÚC ≤ low bị bỏ.
//
// Lập luận (mirror RS-1/RS-2 của đường GTID):
//   - RS-2' (low ⊆ read view): Low(table) phải bảo đảm MỌI Txn có vị trí kết thúc ≤ low và chạm table đã
//     commit ở engine TRƯỚC khi SELECT của chunk lấy read view. SHOW MASTER STATUS một mình không đủ
//     (Txn đã ghi binlog nhưng chưa commit InnoDB ở giai đoạn commit nhóm; GTID path dùng
//     WAIT_FOR_EXECUTED_GTID_SET chính vì vậy, 5.5/5.6 không có GTID để chờ). Cách dùng ở đây: giữ metadata
//     lock READ của table (LOCK TABLES t READ) khi đọc vị trí. MDL đòi mọi Txn đang ghi table đã commit xong
//     (kể cả giai đoạn commit, MDL chỉ nhả sau đó) và chặn Txn mới chạm table trong lúc giữ; do đó mọi Txn
//     chạm table có kết thúc ≤ low (đã vào binlog trước lúc đọc) đã commit. SELECT sau đó (statement mới →
//     read view mới, về sau) thấy chúng. Txn của bảng khác không liên quan tới chunk của table.
//   - RS-1' (high ⊇ read view): High đọc SAU SELECT. Txn visible với SELECT đã ghi binlog (ghi binlog đứng
//     trước commit engine) nên kết thúc ≤ high; rendezvous chờ router xử lý mọi Txn ≤ high ⇒ mọi Txn mà
//     rows phản ánh đã đi qua range-state (đã bị bỏ do ≤ low, hoặc nằm trong buffer).
//   - Event nằm trong (low, high] hoặc đến trước khi StartReading được gộp vào buffer theo PK: idempotent
//     (ảnh cuối của PK trong buffer luôn là ảnh cuối ≤ high, đè lên row đọc được dù row đã phản ánh nó).
type PosWatermarks interface {
	// Low: vị trí binlog đọc dưới MDL READ của table (xem RS-2').
	Low(ctx context.Context, table model.TableID) (checkpoint.AppliedSet, error)
	// High: vị trí binlog hiện tại của source (gọi sau SELECT của chunk).
	High(ctx context.Context) (checkpoint.AppliedSet, error)
}

// SourceQuerier là seam truy vấn watermark và mở kết nối đọc chunk trên source/replica.
type SourceQuerier interface {
	GetGlobalGTIDExecuted(ctx context.Context) (string, error)
	OpenChunkConn(ctx context.Context) (ChunkConn, error)
}

// WaitForExecutedGTIDSet chạy WAIT_FOR_EXECUTED_GTID_SET(low, timeout) trên conn (RS-2):
//   - 0: mọi GTID trong low đã visible ở server này -> nil.
//   - 1: hết giờ -> lỗi bọc MySQL 1205 (lock wait timeout), để đường retry 1213/1205 xử lý.
//   - NULL hoặc giá trị khác: lỗi.
//
// low rỗng thì không có gì phải chờ.
func WaitForExecutedGTIDSet(ctx context.Context, conn ChunkConn, gtidSet string, timeoutSeconds int) error {
	if strings.TrimSpace(gtidSet) == "" {
		return nil
	}
	if timeoutSeconds <= 0 {
		timeoutSeconds = WaitExecutedGTIDTimeoutSeconds
	}
	res, err := conn.WaitForExecutedGTIDSet(ctx, gtidSet, timeoutSeconds)
	if err != nil {
		return fmt.Errorf("wait for executed gtid set: %w", err)
	}
	if !res.Valid {
		return fmt.Errorf("WAIT_FOR_EXECUTED_GTID_SET(%q, %d) returned NULL", gtidSet, timeoutSeconds)
	}
	switch res.Int64 {
	case 0:
		return nil
	case 1:
		return fmt.Errorf("WAIT_FOR_EXECUTED_GTID_SET(%q, %d) timed out: %w", gtidSet, timeoutSeconds,
			&drivermysql.MySQLError{Number: 1205, Message: "WAIT_FOR_EXECUTED_GTID_SET timed out"})
	default:
		return fmt.Errorf("WAIT_FOR_EXECUTED_GTID_SET(%q, %d) returned unexpected result %d", gtidSet, timeoutSeconds, res.Int64)
	}
}

// isRetryableMySQLError: lỗi khóa của InnoDB (1213 deadlock, 1205 lock wait timeout).
func isRetryableMySQLError(err error) bool {
	var me *drivermysql.MySQLError
	return errors.As(err, &me) && (me.Number == 1213 || me.Number == 1205)
}

// sqlSourceQuerier là SourceQuerier mặc định trên *sql.DB của source (hoặc replica).
type sqlSourceQuerier struct {
	db *sql.DB
}

func (q *sqlSourceQuerier) GetGlobalGTIDExecuted(ctx context.Context) (string, error) {
	var gtid string
	if err := q.db.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&gtid); err != nil {
		return "", err
	}
	return gtid, nil
}

func (q *sqlSourceQuerier) OpenChunkConn(ctx context.Context) (ChunkConn, error) {
	conn, err := q.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	return &sqlChunkConn{conn: conn}, nil
}

type sqlChunkConn struct {
	conn *sql.Conn
}

func (c *sqlChunkConn) WaitForExecutedGTIDSet(ctx context.Context, gtidSet string, timeoutSeconds int) (sql.NullInt64, error) {
	var res sql.NullInt64
	err := c.conn.QueryRowContext(ctx, "SELECT WAIT_FOR_EXECUTED_GTID_SET(?, ?)", gtidSet, timeoutSeconds).Scan(&res)
	return res, err
}

func (c *sqlChunkConn) QueryChunk(ctx context.Context, query string, args []any, columnNames []string, pkIdxs []int, table model.TableID, maxBytes int64) ([]*model.RowChange, int64, error) {
	// Hủy query khi dừng sớm vì đủ ngân sách: đóng rows mà không hủy thì driver vẫn đọc (và bỏ) phần
	// còn lại của kết quả. Kết nối bị hủy không dùng lại (kết nối đọc chunk mở riêng cho mỗi lần đọc).
	qctx, cancel := context.WithCancel(ctx)
	defer cancel()
	rows, err := c.conn.QueryContext(qctx, query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	columnTypes, err := rows.ColumnTypes()
	if err != nil {
		return nil, 0, err
	}

	var result []*model.RowChange
	var totalBytes int64

	for rows.Next() {
		// Quét các cột
		colVals := make([]any, len(columnNames))
		colValPtrs := make([]any, len(columnNames))
		for i := range colVals {
			colValPtrs[i] = &colVals[i]
		}
		if err := rows.Scan(colValPtrs...); err != nil {
			return nil, 0, err
		}

		// Tạo row change
		key := make([]model.Value, len(pkIdxs)) // mọi cột PK, theo thứ tự PK (việc C)
		for i, idx := range pkIdxs {
			key[i] = colVals[idx]
		}
		rc := &model.RowChange{
			Table: table,
			Op:    model.OpInsert,
			Key:   key,
		}
		for i, colName := range columnNames {
			var rawBytes []byte
			if b, ok := colVals[i].([]byte); ok {
				rawBytes = b
				rc.Cols = append(rc.Cols, model.ColValue{
					Name:  colName,
					Value: snapshotColumnValue(b, columnTypes[i].DatabaseTypeName()),
				})
			} else {
				rc.Cols = append(rc.Cols, model.ColValue{
					Name:  colName,
					Value: colVals[i],
				})
				rawBytes = []byte(fmt.Sprintf("%v", colVals[i]))
			}
			totalBytes += int64(len(rawBytes))
		}
		result = append(result, rc)
		if maxBytes > 0 && totalBytes >= maxBytes {
			cancel()
			return result, totalBytes, nil // dừng sớm: phủ trọn [startPK, PK của row cuối]
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return result, totalBytes, nil
}

func (c *sqlChunkConn) Close() error {
	return c.conn.Close()
}

// chunkSelect: SELECT của chunk theo tuple PK (cùng thứ tự với range-state); LIMIT khi ReadChunkAdaptive
// giới hạn số row của lần đọc (khóa tổng quát sau khi hết giờ, xem Chunk.QueryLimit).
func chunkSelect(kq keySQL, c *Chunk, colsStr string, table model.TableID) (string, []any, error) {
	cond, args, err := kq.rangeCond(c.Lo, c.Hi)
	if err != nil {
		return "", nil, err
	}
	query := fmt.Sprintf("SELECT %s FROM %s WHERE %s ORDER BY %s", colsStr, quoteTable(table), cond, kq.orderBy(false))
	if n := c.QueryLimit(); n > 0 {
		query += fmt.Sprintf(" LIMIT %d", n)
	}
	return query, args, nil
}

// readChunkWatermarked đọc một chunk theo đúng thứ tự RS-2 (02 §5): low = gtid_executed →
// WAIT_FOR_EXECUTED_GTID_SET(low) → SELECT → high. Chờ và SELECT chạy trên cùng một kết nối;
// mỗi lần SELECT (kể cả sub-chunk sau khi chia đôi vì timeout) mở kết nối mới và chờ lại,
// vì kết nối bị hủy giữa chừng không dùng lại được. Chờ hết giờ (1205) thì chờ lại có giới hạn.
func (s *MySQLSnapshotter) readChunkWatermarked(
	ctx context.Context,
	src SourceQuerier,
	chunk *Chunk,
	kq keySQL,
	colsStr string,
	columnNames []string,
	pkIdxs []int,
	table model.TableID,
) (ChunkRead, checkpoint.AppliedSet, error) {
	var discarded *checkpoint.MySQLAppliedSet
	var waitStr string
	if s.Pos != nil {
		return s.readChunkPos(ctx, src, chunk, kq, colsStr, columnNames, pkIdxs, table)
	}
	if chunk.Continuation {
		// Phần đuôi tách ra khi chạm max_chunk_bytes (SplitReading): giữ low của chunk gốc; tập event đã
		// bỏ đã được xác nhận visible ở lần đọc đầu, nên chỉ cần chờ low.
		waitStr = chunk.LowWatermark.(fmt.Stringer).String()
	} else {
		// Event bị bỏ khi range còn "Chưa đọc" có thể chưa commit ở engine (2PC): chuyển chunk sang
		// "Đang đọc" (buffer mọi event mới) rồi chờ các GTID đó visible trên kết nối đọc chunk.
		discarded = s.Manager.BeginReading(chunk)
		chunkLowStr, err := src.GetGlobalGTIDExecuted(ctx)
		if err != nil {
			return ChunkRead{}, nil, fmt.Errorf("failed to read chunk low watermark: %w", err)
		}
		chunkLow := ParseMySQLGTIDSet(chunkLowStr)
		s.Manager.StartReading(chunk, chunkLow)
		waitSet := chunkLow.Clone().(*checkpoint.MySQLAppliedSet)
		waitSet.Merge(discarded)
		waitStr = waitSet.String()
	}

	queryFn := func(qCtx context.Context, c *Chunk, maxBytes int64) ([]*model.RowChange, int64, error) {
		// Timeout của SELECT (opts.Timeout) chỉ tính cho chính câu SELECT: mở kết nối và chờ GTID dùng ctx
		// cha, rồi SELECT nhận lại trọn thời hạn (selectCtx), không bị phần chờ replica ăn mất.
		limit, hasLimit := time.Duration(0), false
		if dl, ok := qCtx.Deadline(); ok {
			limit, hasLimit = time.Until(dl), true
		}
		conn, err := src.OpenChunkConn(ctx)
		if err != nil {
			return nil, 0, err
		}
		defer conn.Close()
		// Chờ dùng ctx cha: timeout của SELECT (5 s) không áp cho bước chờ replica.
		for attempt := 1; ; attempt++ {
			err = WaitForExecutedGTIDSet(ctx, conn, waitStr, WaitExecutedGTIDTimeoutSeconds)
			if err == nil {
				break
			}
			if !isRetryableMySQLError(err) || attempt >= waitGTIDMaxAttempts || ctx.Err() != nil {
				return nil, 0, err
			}
			time.Sleep(time.Duration(attempt*attempt) * 5 * time.Millisecond)
		}
		selectCtx := qCtx
		if hasLimit {
			var cancel context.CancelFunc
			selectCtx, cancel = context.WithTimeout(ctx, limit)
			defer cancel()
		}
		// Watermark (RS-2): SELECT chunk theo tuple PK, cùng thứ tự với range-state (pkey.go, keysql.go).
		query, args, err := chunkSelect(kq, c, colsStr, table)
		if err != nil {
			return nil, 0, err
		}
		start := time.Now()
		rows, n, err := conn.QueryChunk(selectCtx, query, args, columnNames, pkIdxs, table, maxBytes)
		RecordSelect(qCtx, start, selectCtx)
		return rows, n, err
	}

	// Đọc chunk có cơ chế adaptive split, timeout và trần byte (spec 02 §5)
	read, err := s.Chunker.ReadChunkAdaptive(ctx, chunk, s.opts, queryFn)
	if err != nil {
		return ChunkRead{}, nil, fmt.Errorf("adaptive read failed for chunk %s: %w", chunk.KeyRange(), err)
	}

	if discarded != nil {
		s.Manager.ConfirmVisible(chunk.Table, discarded)
	}

	chunkHighStr, err := src.GetGlobalGTIDExecuted(ctx)
	if err != nil {
		return ChunkRead{}, nil, fmt.Errorf("failed to read chunk high watermark: %w", err)
	}
	return read, ParseMySQLGTIDSet(chunkHighStr), nil
}

// readChunkPos là readChunkWatermarked ở chế độ vị trí binlog: BeginReading → low (dưới MDL READ) →
// StartReading → SELECT (kết nối mới, không cần chờ gì: read view mới ⊇ lúc đọc low) → high.
// Sub-chunk sau khi chia đôi / phần đuôi Continuation giữ low của chunk gốc: SELECT sau luôn có read
// view không cũ hơn nên vẫn thấy mọi Txn ≤ low (RS-2').
func (s *MySQLSnapshotter) readChunkPos(
	ctx context.Context,
	src SourceQuerier,
	chunk *Chunk,
	kq keySQL,
	colsStr string,
	columnNames []string,
	pkIdxs []int,
	table model.TableID,
) (ChunkRead, checkpoint.AppliedSet, error) {
	if !chunk.Continuation {
		// Chế độ vị trí không ghi PendingDiscards (Pos.GTID rỗng): event bị bỏ lúc "Chưa đọc" đã vào binlog
		// trước low, nên nằm trong phần RS-2' bảo đảm commit.
		s.Manager.BeginReading(chunk)
		low, err := s.Pos.Low(ctx, table)
		if err != nil {
			return ChunkRead{}, nil, fmt.Errorf("failed to read chunk low position: %w", err)
		}
		s.Manager.StartReading(chunk, low)
	}
	queryFn := func(qCtx context.Context, c *Chunk, maxBytes int64) ([]*model.RowChange, int64, error) {
		conn, err := src.OpenChunkConn(ctx)
		if err != nil {
			return nil, 0, err
		}
		defer conn.Close()
		query, args, err := chunkSelect(kq, c, colsStr, table)
		if err != nil {
			return nil, 0, err
		}
		return conn.QueryChunk(qCtx, query, args, columnNames, pkIdxs, table, maxBytes)
	}
	read, err := s.Chunker.ReadChunkAdaptive(ctx, chunk, s.opts, queryFn)
	if err != nil {
		return ChunkRead{}, nil, fmt.Errorf("adaptive read failed for chunk %s: %w", chunk.KeyRange(), err)
	}
	high, err := s.Pos.High(ctx)
	if err != nil {
		return ChunkRead{}, nil, fmt.Errorf("failed to read chunk high position: %w", err)
	}
	return read, high, nil
}

// MySQLSnapshotter điều phối quá trình snapshot chunking và range-state cho MySQL source sang MySQL target.
type MySQLSnapshotter struct {
	Manager *RangeStateManager
	Chunker *Chunker
	opts    ChunkOptions

	// Source (tùy chọn) thay srcDB cho bước đọc watermark và SELECT của chunk (seam kiểm thử RS-2).
	// Khi nil, dùng srcDB; WAIT_FOR_EXECUTED_GTID_SET luôn chạy cùng kết nối với SELECT.
	Source SourceQuerier

	// SeenGTIDs (tùy chọn, chế độ GTID): tập GTID router đã xử lý. Gọi trong Barrier (router đứng yên).
	// Xem waitRoutedVisible.
	SeenGTIDs func() string
	// OnRead (tùy chọn): số row và byte của mỗi chunk đọc xong (strand_snapshot_read_rows_total,
	// strand_snapshot_read_bytes_total).
	OnRead func(rows int, bytes int64)
	// Pos (tùy chọn): watermark theo vị trí binlog thay cho GTID (source MySQL không GTID, xem PosWatermarks).
	// Khác nil thì readChunkWatermarked không chờ GTID.
	Pos PosWatermarks

	// Barrier (tùy chọn) bao quanh bước đọc biên + đăng ký range + dọn target, và mỗi lần flush chunk.
	// Pipeline truyền vào hàm dừng router và chờ mọi Txn đã nhận được apply xong, để không Txn cũ
	// nào của bảng còn nằm trong hàng đợi khi range-state bắt đầu có hiệu lực.
	// Hợp đồng: trong lúc fn chạy, router KHÔNG gọi range-state (HandleStreamEvent...) — FlushChunk dựa vào
	// đó để ghi target ngoài RangeStateManager.mu (xem FlushChunk). Barrier có thể chạy đồng thời nhiều fn
	// của các BẢNG KHÁC NHAU trong cùng một lần dừng router (snapshot song song, max_parallel); fn của cùng
	// một bảng luôn tuần tự (mỗi bảng một reader).
	Barrier func(ctx context.Context, fn func() error) error

	// TargetName (tùy chọn) ánh xạ tên bảng nguồn sang tên bảng đích (tables.rename).
	TargetName func(model.TableID) model.TableID

	// LoadPlan / SavePlan (tùy chọn) lưu tiến độ snapshot của bảng, để restart làm tiếp
	// thay vì đọc lại từ đầu. Plan gồm biên [Min, Max], cỡ chunk và khóa bắt đầu của
	// chunk chưa flush kế tiếp (chunk được đọc tuần tự theo PK nên một con trỏ là đủ).
	LoadPlan func(table model.TableID) (SnapshotPlan, bool)
	SavePlan func(table model.TableID, plan SnapshotPlan) error

	// Pace (tùy chọn) được gọi giữa các chunk; governor dùng để giãn khoảng cách chunk. chunkBytes:
	// số byte row thật của chunk vừa đọc (chi phí đọc dùng để giãn nhịp; ≤ 0 nếu không biết); readStart:
	// lúc bắt đầu đọc chunk đó (thời gian đọc + flush được trừ vào khoảng giãn).
	// table: bảng của chunk (nhiều bảng có thể giãn nhịp đồng thời, cùng chia một token bucket).
	Pace func(ctx context.Context, table model.TableID, chunkBytes int64, readStart time.Time) error

	// NextChunkRows (tùy chọn) chọn cỡ (số hàng) của chunk chính kế tiếp từ số liệu đọc của chunk chính
	// vừa xong — luật 250 ms và trần chi phí R · 0,25 s của governor (02 §7). nil = cố định ChunkRows của plan.
	NextChunkRows func(table model.TableID, st ChunkStat) int64
	// OnChunk reports phase timings for operational diagnosis; credentials and row values are never included.
	OnChunk func(ChunkDiagnostic)
	// keys: Chunk.KeyRange (cận thật, kể cả với khóa tổng quát mà startPK/endPK = 0).
	OnPhase func(table model.TableID, startPK, endPK int64, keys, phase string, elapsed time.Duration)
	// OnTargetFlush reports MySQL target transaction timing without SQL arguments or row data.
	OnTargetFlush func(table model.TableID, d TargetFlushDiagnostic)

	// FlushRows / ClearTarget (tùy chọn) thay phần ghi target khi target không phải MySQL
	// (MySQL→PG). FlushRows phải thay nguyên range [startPK, endPK] của bảng đích bằng rows trong
	// MỘT transaction (RS-1) và tự retry lỗi tạm thời; ClearTarget xóa mọi row của bảng đích.
	// table là tên bảng ĐÍCH (đã qua TargetName). Khi nil: ghi MySQL như cũ.
	FlushRows   func(ctx context.Context, table model.TableID, pkCol string, columnNames []string, rows []*model.RowChange, startPK, endPK int64) error
	ClearTarget func(ctx context.Context, table model.TableID) error
	// ClearUnread (tùy chọn, target không phải MySQL) xóa ở bảng đích các row PK trong [lo, hi] (khi
	// hasRange) và các khóa keys — phần CHƯA ĐỌC của plan dở khi chạy tiếp. Khi nil: DELETE trên MySQL
	// với FOREIGN_KEY_CHECKS=0 (không cascade sang bảng con).
	ClearUnread func(ctx context.Context, table model.TableID, pkCol string, lo, hi int64, hasRange bool, keys []int64) error
	// FlushKeys (tùy chọn) như FlushRows cho chunk re-read (Chunk.Keys): thay đúng tập khóa keys của bảng
	// đích bằng rows trong MỘT transaction. Bắt buộc khi source có thể sinh chunk re-read (PG, 02 §8).
	FlushKeys func(ctx context.Context, table model.TableID, pkCol string, columnNames []string, rows []*model.RowChange, keys []int64) error

	// planMu tuần tự hóa đọc-sửa-ghi plan giữa router (lưu khóa re-read) và vòng snapshot (NextPK).
	planMu sync.Mutex
	// RereadKeysTotal: tổng số khóa đã được đọc lại (chunk re-read đã flush, 02 §8), để ghi log.
	RereadKeysTotal atomic.Int64
	// RowsFlushed: tổng số row snapshot đã ghi xuống target (strand top: tiến độ, tốc độ).
	RowsFlushed atomic.Int64
	// OnFlushed (tùy chọn): số row của một chunk vừa flush xong, theo bảng (tiến độ/tốc độ từng bảng khi
	// nhiều bảng snapshot song song). Có thể được gọi đồng thời từ nhiều bảng.
	OnFlushed func(table model.TableID, rows int64)

	// FlushRange / FlushKeySet / ClearUnreadRange (việc C): như FlushRows / FlushKeys / ClearUnread cho
	// bảng có PK tổng quát, với cận khóa thay vì int64. Bắt buộc khi target không phải MySQL.
	FlushRange       func(ctx context.Context, table model.TableID, columnNames []string, rows []*model.RowChange, lo, hi Bound) error
	FlushKeySet      func(ctx context.Context, table model.TableID, columnNames []string, rows []*model.RowChange, keys []Bound) error
	ClearUnreadRange func(ctx context.Context, table model.TableID, lo, hi Bound, hasRange bool, keys []Bound) error
	// ExactKeys / FlushExact (Gate 2, cross_order.go): ExactKeys(table nguồn) = true khi target sắp PK
	// khác thứ tự source (CrossEngineKeySet) — chunk chính khi đó được flush bằng FlushExact: upsert rows và
	// DELETE đúng các khóa deletes (tombstone, giá trị chính xác) trong MỘT transaction, không xóa range.
	// ClearUnreadRange của bảng như vậy phải tự xóa theo khóa source (không theo range ở target).
	ExactKeys  func(table model.TableID) bool
	FlushExact func(ctx context.Context, table model.TableID, columnNames []string, rows []*model.RowChange, deletes []Bound) error

	// OnTruncatedRead (tùy chọn) được gọi mỗi lần đọc chunk dừng ở max_chunk_bytes (metric / test).
	OnTruncatedRead func()

	// Chunks (tùy chọn) thay phần đọc source khi source không phải MySQL (PG: PGChunkSource).
	// Khi nil: đọc MySQL như cũ (srcDB, Source).
	Chunks ChunkSource
}

// ChunkDiagnostic summarizes one chunk without logging row data or connection details.
type ChunkDiagnostic struct {
	Table                              model.TableID
	StartPK, EndPK                     int64
	Keys                               string // Chunk.KeyRange: cận thật của chunk (khóa tổng quát: StartPK/EndPK = 0)
	Rows                               int
	Bytes                              int64
	Read, Rendezvous, Flush, Pace      time.Duration
	BarrierWait, TargetFlush, PlanSave time.Duration
	Reread                             bool
}

// TargetFlushDiagnostic separates MySQL target-side work for a snapshot chunk.
type TargetFlushDiagnostic struct {
	ManagerLockWait, Merge, PoolWait, SessionSetup, Begin, Fence, Delete, Upsert, Commit time.Duration
	Rows, Batches, Attempts                                                              int
}

// ChunkSource là phần phụ thuộc engine của SOURCE khi snapshot một bảng: biên PK, keyset walk và đọc
// một chunk kèm watermark (02 §5). Range-state, barrier, rendezvous, flush và plan là phần chung.
type ChunkSource interface {
	// BeforeRegister chạy trong barrier (router đã dừng, mọi Txn đã nhận đã commit ở target), trước khi
	// đọc biên và đăng ký range của bảng.
	BeforeRegister(ctx context.Context) error
	Bounds(ctx context.Context, table model.TableID, pkCol string) (*TableBounds, error)
	KeysetEnd(ctx context.Context, table model.TableID, pkCol string, start, max, rows int64) (int64, error)
	// ReadChunk chuyển chunk qua "Đang đọc" (low), đọc rows của chunk và trả high watermark: khi
	// stream đã xử lý hết high thì mọi Txn mà rows phản ánh đều đã đi qua range-state.
	// Chunk.Continuation: phần đuôi của SplitReading — đã "Đang đọc" với low của chunk gốc, không lấy low
	// mới. Kết quả có thể bị cắt theo max_chunk_bytes (ChunkRead.Truncated).
	ReadChunk(ctx context.Context, s *MySQLSnapshotter, chunk *Chunk, columnNames []string, pkIdxs []int, table model.TableID) (ChunkRead, checkpoint.AppliedSet, error)
}

// NewMySQLSnapshotter tạo mới MySQLSnapshotter.
func NewMySQLSnapshotter(opts ChunkOptions) *MySQLSnapshotter {
	return &MySQLSnapshotter{
		Manager: NewRangeStateManager(),
		Chunker: NewChunker(),
		opts:    opts,
	}
}

// SnapshotPlan là tiến độ snapshot của một bảng.
type SnapshotPlan struct {
	// Original bounds visibility must survive restart while delayed stream events remain.
	BoundSnapshot *PGSnapshot `json:"bound_snapshot,omitempty"`
	Empty         bool        `json:"empty"`
	MinPK         int64       `json:"min_pk"`
	MaxPK         int64       `json:"max_pk"`
	ChunkRows     int64       `json:"chunk_rows"`
	NextPK        int64       `json:"next_pk"` // mọi chunk có EndPK < NextPK đã flush
	// Finished: đã flush tới MaxPK. Cần cờ riêng vì khi MaxPK == MaxInt64 thì NextPK = MaxPK+1
	// không biểu diễn được (tràn thành MinInt64 → resume đọc lại cả bảng).
	Finished bool `json:"finished,omitempty"`
	// Reread: khóa phải đọc lại (UPDATE đổi PK mà cột TOAST không đổi, 02 §8; xem toast_pk.go). Được lưu
	// bền trước khi Txn sinh ra nó được Admit, gỡ sau khi chunk re-read của khóa đã flush.
	Reread []int64 `json:"reread_keys,omitempty"`

	// Khóa tổng quát (việc C; PK không phải một cột số nguyên): các trường int64 ở trên không dùng.
	// MinKey/MaxKey: biên bảng; LastKey: khóa cuối đã flush (nil = chưa flush gì); RereadKeyVals: khóa
	// chờ đọc lại.
	GenericKey    bool       `json:"generic_key,omitempty"`
	MinKey        []KeyVal   `json:"min_key,omitempty"`
	MaxKey        []KeyVal   `json:"max_key,omitempty"`
	LastKey       []KeyVal   `json:"last_key,omitempty"`
	RereadKeyVals [][]KeyVal `json:"reread_key_vals,omitempty"`
}

// KeyVal là giá trị một cột PK lưu bền trong plan (giữ kiểu để bind lại đúng).
type KeyVal struct {
	I *int64  `json:"i,omitempty"`
	U *uint64 `json:"u,omitempty"`
	S *string `json:"s,omitempty"`
	B []byte  `json:"b,omitempty"`
	// Bin: B là chuỗi byte (kể cả rỗng) — phân biệt với "không có giá trị".
	Bin bool `json:"bin,omitempty"`
}

func toKeyVals(vals []model.Value) []KeyVal {
	out := make([]KeyVal, len(vals))
	for i, v := range vals {
		switch x := v.(type) {
		case int64:
			out[i].I = &x
		case uint64:
			out[i].U = &x
		case []byte:
			out[i].B, out[i].Bin = append([]byte{}, x...), true
		default:
			str, _ := toText(x)
			out[i].S = &str
		}
	}
	return out
}

func fromKeyVals(kv []KeyVal) []model.Value {
	out := make([]model.Value, len(kv))
	for i, v := range kv {
		switch {
		case v.I != nil:
			out[i] = *v.I
		case v.U != nil:
			out[i] = *v.U
		case v.Bin:
			out[i] = append([]byte{}, v.B...)
		case v.S != nil:
			out[i] = *v.S
		}
	}
	return out
}

// Pending trả về true nếu key thuộc phần chưa flush [NextPK, MaxPK] của plan.
func (p SnapshotPlan) Pending(key int64) bool {
	return !p.Empty && !p.Finished && key >= p.NextPK && key <= p.MaxPK
}

// FlushedEnd trả khóa cuối đã flush (ok=false nếu chưa flush gì).
func (p SnapshotPlan) FlushedEnd() (int64, bool) {
	if p.Empty {
		return 0, false
	}
	if p.Finished {
		return p.MaxPK, true
	}
	if p.NextPK > p.MinPK {
		return p.NextPK - 1, true
	}
	return 0, false
}

// updatePlan đọc-sửa-ghi plan của bảng dưới planMu (không có plan / không lưu plan thì bỏ qua).
func (s *MySQLSnapshotter) updatePlan(table model.TableID, fn func(*SnapshotPlan)) error {
	if s.SavePlan == nil || s.LoadPlan == nil {
		return nil
	}
	s.planMu.Lock()
	defer s.planMu.Unlock()
	plan, ok := s.LoadPlan(table)
	if !ok {
		return nil
	}
	fn(&plan)
	return s.SavePlan(table, plan)
}

// PersistReread lưu bền tập khóa chờ đọc lại hiện tại của bảng (đang snapshot) vào plan. Router gọi
// trước khi Admit Txn đã đánh dấu khóa (HandleToastPKChangeXID); tập được đọc từ range-state dưới
// planMu nên lần ghi sau cùng luôn chứa mọi khóa chưa flush.
func (s *MySQLSnapshotter) PersistReread(table model.TableID) error {
	return s.updatePlan(table, func(p *SnapshotPlan) {
		if p.GenericKey { // việc C: khóa tổng quát lưu theo giá trị có kiểu
			p.RereadKeyVals = nil
			for _, b := range s.Manager.RereadBounds(table) {
				p.RereadKeyVals = append(p.RereadKeyVals, toKeyVals(b.V))
			}
			return
		}
		p.Reread = s.Manager.RereadKeys(table)
	})
}

// AddPlanReread thêm khóa vào plan của bảng CHƯA đăng ký range (chờ tới lượt snapshot); đăng ký sẽ nạp
// lại thành chunk re-read. Trả false nếu bảng không có plan (cả bảng sẽ được đọc, không cần ghi gì).
func (s *MySQLSnapshotter) AddPlanReread(table model.TableID, key int64) (bool, error) {
	found := false
	err := s.updatePlan(table, func(p *SnapshotPlan) {
		found = true
		for _, k := range p.Reread {
			if k == key {
				return
			}
		}
		p.Reread = append(p.Reread, key)
	})
	return found, err
}

// TableBounds chứa thông tin biên khóa chính của bảng.
type TableBounds struct {
	MinPK int64
	MaxPK int64
	Count int64
}

// GetTableBounds truy vấn min(pk), max(pk) và count(*) của bảng nguồn.
func GetTableBounds(ctx context.Context, db *sql.DB, table model.TableID, pkCol string) (*TableBounds, error) {
	// Chỉ MIN/MAX (đọc đầu/cuối index, O(1)); COUNT(*) trên bảng TB tốn IO source không cần thiết.
	query := fmt.Sprintf("SELECT MIN(%s), MAX(%s) FROM %s", quoteIdent(pkCol), quoteIdent(pkCol), quoteTable(table))
	var b TableBounds
	var minV, maxV sql.NullInt64
	err := db.QueryRowContext(ctx, query).Scan(&minV, &maxV)
	if err == nil && minV.Valid && maxV.Valid {
		b.MinPK, b.MaxPK, b.Count = minV.Int64, maxV.Int64, SpanRows(minV.Int64, maxV.Int64)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query table bounds: %w", err)
	}
	return &b, nil
}

// unlockedFlush: FlushChunk ghi target mà không giữ RangeStateManager.mu. Chỉ khi (1) có Barrier — hợp
// đồng của Barrier: fn chạy khi router đã dừng, nên không event stream nào chạm range-state trong lúc ghi —
// và (2) source MySQL (Chunks == nil). Source PG giữ khóa suốt flush như trước: chunk re-read (TOAST, 02 §8)
// và AddReread đi cùng router PG, và snapshot PG vẫn tuần tự (bootstrap.logical.max_parallel không áp dụng).
func (s *MySQLSnapshotter) unlockedFlush() bool { return s.Barrier != nil && s.Chunks == nil }

// FlushChunk thực hiện merge và ghi vào target DB trong một thao tác đồng bộ nguyên tử.
//
// Khóa (RangeStateManager.mu): trước đây giữ suốt cả lần ghi target (merge + DELETE range + upsert +
// commit, ~giây), nên mọi việc cần range-state — router, và reader của BẢNG KHÁC (BeginReading,
// StartReading, CarveChunk...) — đứng chờ: snapshot song song nhiều bảng sẽ bị tuần tự hóa ở đây. Nay
// (unlockedFlush) khóa chỉ bao: merge (chuyển chunk sang "Flush", lấy ảnh buffer) và MarkDone. Phần ghi
// target chạy ngoài khóa vẫn đúng RS-1/RS-2 vì:
//   - Router dừng suốt Barrier (hợp đồng của Barrier), nên buffer của chunk không đổi giữa merge và MarkDone,
//     và không event nào của range được apply thẳng trong lúc ghi; vi phạm (router chạy) bị bắt ở
//     handleLocked (chunk.unlockedFlush → ActionReject), không mất event âm thầm.
//   - DELETE range + upsert vẫn trong MỘT transaction ở target (flushRowsRangeTimed / FlushRows...).
//   - Chunk chỉ thành "Xong" (event sau đó apply thẳng) SAU khi transaction đó commit.
//
// Mã hóa khóa row snapshot (WEIGHT_STRING có thể hỏi source) cũng chuyển ra trước khi lấy khóa.
func (s *MySQLSnapshotter) FlushChunk(
	ctx context.Context,
	dstDB *sql.DB,
	chunk *Chunk,
	table model.TableID,
	pkCol string,
	columnNames []string,
) (retErr error) {
	var targetDiag TargetFlushDiagnostic
	targetMeasured := false
	if s.OnTargetFlush != nil {
		defer func() {
			if targetMeasured {
				s.OnTargetFlush(s.target(table), targetDiag)
			}
		}()
	}
	unlocked := s.unlockedFlush()
	mergeStart := time.Now()
	if unlocked {
		chunk.precomputeKeys() // ngoài khóa: row snapshot bất biến sau FinishReading
	}
	encodeDur := time.Since(mergeStart)
	managerLockStart := time.Now()
	targetMeasured = s.OnTargetFlush != nil
	s.Manager.mu.Lock()
	locked := true
	unlock := func() {
		if locked {
			locked = false
			s.Manager.mu.Unlock()
		}
	}
	defer unlock()
	targetDiag.ManagerLockWait = time.Since(managerLockStart)

	mergeStart = time.Now()
	mergedRows := s.Manager.MergeLocked(chunk)
	targetDiag.Merge = encodeDur + time.Since(mergeStart)
	defer func() {
		if retErr == nil {
			s.RowsFlushed.Add(int64(len(mergedRows)))
			if s.OnFlushed != nil {
				s.OnFlushed(table, int64(len(mergedRows)))
			}
		}
	}()
	if chunk.mergeErr != nil {
		// Row snapshot không mã hóa được khóa (vd. WEIGHT_STRING lỗi/timeout): trước đây bị bỏ âm thầm
		// khỏi tập merge — đường range rồi XÓA nó ở target, đường tập khóa không ghi nó (mất row, RS-1).
		// Dừng: chunk được đọc lại khi chạy tiếp (plan chưa qua chunk này).
		return fmt.Errorf("snapshot flush of %s: %w", table, chunk.mergeErr)
	}
	// Tập tombstone của đường ExactKeys đọc buffer: lấy trong khóa, cùng lúc với merge.
	exact := !codecOrInt(chunk.codec).IsSingleInt() && s.FlushRows != nil && chunk.KeySet == nil &&
		s.ExactKeys != nil && s.ExactKeys(table)
	var dels []Bound
	var delsErr error
	if exact && s.FlushExact != nil {
		dels, delsErr = exactDeletes(chunk, codecOrInt(chunk.codec))
	}
	markDone := func() {
		if locked {
			s.Manager.MarkDoneLocked(chunk)
			return
		}
		s.Manager.MarkDone(chunk)
	}
	if unlocked {
		chunk.unlockedFlush = true
		unlock()
	}
	if !codecOrInt(chunk.codec).IsSingleInt() && s.FlushRows != nil {
		// Khóa tổng quát, target không phải MySQL (việc C).
		var err error
		switch {
		case chunk.KeySet != nil:
			err = s.FlushKeySet(ctx, s.target(table), columnNames, mergedRows, chunk.KeySet)
		case exact:
			// Target sắp khóa khác thứ tự source: flush theo tập khóa (cross_order.go).
			if s.FlushExact == nil {
				return fmt.Errorf("snapshot flush of %s: the target orders the primary key differently and needs FlushExact", table)
			}
			if err = delsErr; err == nil {
				err = s.FlushExact(ctx, s.target(table), columnNames, mergedRows, dels)
			}
		default:
			err = s.FlushRange(ctx, s.target(table), columnNames, mergedRows, chunk.Lo, chunk.Hi)
		}
		if err != nil {
			return err
		}
		markDone()
		return nil
	}
	if chunk.KeySet != nil {
		if s.FlushKeys == nil {
			return fmt.Errorf("snapshot flush: re-read chunk of %s needs FlushKeys", table)
		}
		if err := s.FlushKeys(ctx, s.target(table), pkCol, columnNames, mergedRows, chunk.Keys); err != nil {
			return err
		}
		markDone()
		return nil
	}
	if s.FlushRows != nil {
		if err := s.FlushRows(ctx, s.target(table), pkCol, columnNames, mergedRows, chunk.StartPK, chunk.EndPK); err != nil {
			return err
		}
		markDone()
		return nil
	}
	codec := chunk.codec
	if codec == nil { // PK một cột số nguyên: codec theo tên cột thật
		codec = &PKCodec{Cols: []PKColumn{{Name: pkCol, Kind: PKInt}}}
	}
	tq := keySQL{table: s.target(table), codec: codec}
	cond, condArgs, err := tq.rangeCond(chunk.Lo, chunk.Hi)
	if err != nil {
		return err
	}
	targetMeasured = true
	for attempt := 1; ; attempt++ {
		one := TargetFlushDiagnostic{Rows: len(mergedRows)}
		err := flushRowsRangeTimed(ctx, dstDB, s.target(table), pkCol, columnNames, mergedRows, cond, condArgs, &one)
		targetDiag.PoolWait += one.PoolWait
		targetDiag.SessionSetup += one.SessionSetup
		targetDiag.Begin += one.Begin
		targetDiag.Fence += one.Fence
		targetDiag.Delete += one.Delete
		targetDiag.Upsert += one.Upsert
		targetDiag.Commit += one.Commit
		targetDiag.Rows = one.Rows
		targetDiag.Batches += one.Batches
		targetDiag.Attempts++
		if err == nil {
			break
		}
		if !isRetryableMySQLError(err) || attempt >= 20 {
			return err
		}
		time.Sleep(time.Duration(attempt*attempt) * 5 * time.Millisecond)
	}
	markDone()
	return nil
}

// SnapshotAdd thực hiện thêm và snapshot một bảng vào pipeline đang chạy song song với stream.
// spec: 02 §5, design §6.1, bất biến RS-1, RS-2.
func (s *MySQLSnapshotter) SnapshotAdd(
	ctx context.Context,
	srcDB, dstDB *sql.DB,
	table model.TableID,
	pkCol string,
	columnNames []string,
	rendezvousWaitFn func(ctx context.Context, high checkpoint.AppliedSet) error,
) error {
	return s.SnapshotAddKeys(ctx, srcDB, dstDB, table, &PKCodec{Cols: []PKColumn{{Name: pkCol, Kind: PKInt}}}, columnNames, rendezvousWaitFn)
}

// SnapshotAddKeys như SnapshotAdd với PK tổng quát (việc C): codec mô tả các cột PK theo thứ tự PK.
// PK một cột số nguyên có dấu đi đúng đường int64 cũ (plan, SQL); PK khác dùng cận khóa mã hóa, plan
// GenericKey và SQL theo tuple — hiện chỉ cho source MySQL và target MySQL (FlushRows/Chunks nil).
func (s *MySQLSnapshotter) SnapshotAddKeys(
	ctx context.Context,
	srcDB, dstDB *sql.DB,
	table model.TableID,
	codec *PKCodec,
	columnNames []string,
	rendezvousWaitFn func(ctx context.Context, high checkpoint.AppliedSet) error,
) error {
	codec = codecOrInt(codec)
	generic := !codec.IsSingleInt()
	pkCol := codec.Cols[0].Name
	if generic {
		if _, ok := s.Chunks.(KeyChunkSource); s.Chunks != nil && !ok {
			return fmt.Errorf("snapshot add %s: the source does not support a primary key that is not a single integer column", table)
		}
		if s.FlushRows != nil && (s.FlushRange == nil || s.FlushKeySet == nil || s.ClearUnreadRange == nil) {
			return fmt.Errorf("snapshot add %s: the target does not support a primary key that is not a single integer column", table)
		}
	}
	kq := newKeySQL(table, codec)
	pkIdxs := make([]int, len(codec.Cols))
	for j, c := range codec.Cols {
		pkIdxs[j] = -1
		for i, n := range columnNames {
			if n == c.Name {
				pkIdxs[j] = i
			}
		}
		if pkIdxs[j] < 0 {
			return fmt.Errorf("snapshot add %s: pk column %q not in column list", table, c.Name)
		}
	}
	var err error
	if rendezvousWaitFn == nil {
		// Thiếu điểm hẹn thì chunk được flush trước khi stream xử lý hết high watermark (RS-1).
		return fmt.Errorf("snapshot add %s: rendezvous wait function is required", table)
	}
	var chunks []*Chunk
	var cur SnapshotPlan
	// stat: số liệu đọc của chunk đang xử lý (cộng cả phần đuôi tách ra khi chạm max_chunk_bytes).
	var stat ChunkStat
	register := func() error {
		var plan SnapshotPlan
		resumed := false
		if s.LoadPlan != nil {
			plan, resumed = s.LoadPlan(table)
		}
		if s.Chunks != nil {
			if err := s.Chunks.BeforeRegister(ctx); err != nil {
				return err
			}
		} else if err := s.waitRoutedVisible(ctx, srcDB, table); err != nil {
			return err
		}
		boundSnap := plan.BoundSnapshot // original bounds visibility on resume
		if !resumed {
			// 1. Biên đọc sau khi barrier giữ router: khóa > b_last thuộc range "Xong" ngay từ đầu.
			plan = SnapshotPlan{ChunkRows: s.opts.DefaultChunkRows}
			if generic {
				lo, hi, ok, err := s.keyBounds(ctx, srcDB, kq)
				if err != nil {
					return err
				}
				plan.GenericKey = true
				if !ok {
					plan.Empty = true
				} else {
					plan.MinKey, plan.MaxKey = toKeyVals(lo.V), toKeyVals(hi.V)
				}
			} else {
				var bounds *TableBounds
				var err error
				if s.Chunks != nil {
					bounds, err = s.Chunks.Bounds(ctx, table, pkCol)
				} else {
					bounds, err = GetTableBounds(ctx, srcDB, table, pkCol)
				}
				if err != nil {
					return err
				}
				if bounds.Count == 0 || bounds.MaxPK < bounds.MinPK {
					plan.Empty = true
				} else {
					plan.MinPK, plan.MaxPK, plan.NextPK = bounds.MinPK, bounds.MaxPK, bounds.MinPK
				}
			}
			if bs, ok := s.Chunks.(interface {
				BoundSnapshotOf(model.TableID) *PGSnapshot
			}); ok {
				// The snapshot of THIS table's bounds read (other tables register concurrently). Txn visible
				// to it that the router has not routed yet: see TableRanges.BoundSnap.
				boundSnap = bs.BoundSnapshotOf(table)
				plan.BoundSnapshot = boundSnap
			}
			// Snapshot mới của bảng bắt đầu từ target rỗng: row cũ còn sót (lần chạy trước,
			// hoặc dữ liệu có sẵn khi snapshot add) có thể giữ giá trị unique key mà row mới
			// cần, và không bao giờ được dọn nếu range của nó bị DELETE ở source.
			if s.ClearTarget != nil {
				if err := s.ClearTarget(ctx, s.target(table)); err != nil {
					return err
				}
			} else if err := clearMySQLTable(ctx, dstDB, s.target(table)); err != nil {
				return err
			}
			if s.SavePlan != nil {
				if err := s.SavePlan(table, plan); err != nil {
					return err
				}
			}
		}
		if resumed && generic != plan.GenericKey {
			return fmt.Errorf("saved snapshot plan of %s was made for a different primary key shape: clear the pipeline state to snapshot it again", table)
		}
		if generic {
			err := s.registerGeneric(ctx, dstDB, table, pkCol, kq, &plan, resumed, &cur)
			if err == nil {
				s.Manager.SetBoundSnapshot(table, boundSnap)
			}
			return err
		}
		if resumed && (!plan.Empty || len(plan.Reread) > 0) {
			// Chạy tiếp plan dở: flush chunk và lưu plan là hai bước (target commit rồi mới fsync plan).
			// Crash ở giữa để lại ở target row của phần plan còn coi là "Chưa đọc" — ảnh tại high watermark
			// CŨ. Event của phần đó bị bỏ (chờ chunk đọc lại) nên các row cũ không bao giờ được cập nhật
			// trước lần flush, mà vẫn giữ giá trị unique key: event của range "Xong" nhận lại giá trị đó
			// (source đã giải phóng nó) → 1062 (kill -9 e2e, 2026-11-04). Xóa phần chưa đọc trước khi
			// đăng ký: chunk walk sẽ đọc lại toàn bộ phần này, nên không mất gì (RS-1/2, CP-5).
			lo, hi := plan.NextPK, plan.MaxPK
			hasRange := !plan.Empty && !plan.Finished && lo <= hi
			if hasRange || len(plan.Reread) > 0 {
				if err := s.clearUnread(ctx, dstDB, table, pkCol, lo, hi, hasRange, plan.Reread); err != nil {
					return fmt.Errorf("clear unread part of resumed snapshot of %s: %w", table, err)
				}
			}
		}
		cur = plan
		if plan.Empty {
			s.Manager.RegisterTable(table, pkCol, nil, math.MinInt64)
			s.Manager.SetBoundSnapshot(table, boundSnap)
			if len(plan.Reread) > 0 {
				s.Manager.AddReread(table, plan.Reread, time.Now())
			}
			return nil
		}
		// 2. Keyset walk (02 §5): chỉ đăng ký phần đã xong [Min, Next-1] và phần chưa đọc
		// [Next, Max]; chunk kế tiếp được cắt động theo khóa thật ngay trước khi đọc, nên PK
		// thưa hay lệch không sinh ra hàng nghìn chunk rỗng.
		chunks = nil
		if doneEnd, ok := plan.FlushedEnd(); ok {
			chunks = append(chunks, &Chunk{ID: 0, Table: table, PKCol: pkCol, StartPK: plan.MinPK,
				EndPK: doneEnd, State: StateDone, BufferedChanges: map[Key]*model.RowChange{}})
		}
		if !plan.Finished && plan.NextPK <= plan.MaxPK {
			chunks = append(chunks, &Chunk{ID: 1, Table: table, PKCol: pkCol, StartPK: plan.NextPK,
				EndPK: plan.MaxPK, State: StatePending, BufferedChanges: map[Key]*model.RowChange{}})
		}
		s.Manager.RegisterTable(table, pkCol, chunks, plan.MaxPK)
		s.Manager.SetBoundSnapshot(table, boundSnap)
		if len(plan.Reread) > 0 {
			// Khóa chờ đọc lại từ lần chạy trước (hoặc từ lúc bảng chờ đăng ký): nghĩa vụ vẫn còn.
			s.Manager.AddReread(table, plan.Reread, time.Now())
		}
		return nil
	}
	// savePlan ghi tiến độ sau mỗi flush: NextPK/Finished (chỉ chunk chính) và tập khóa còn chờ đọc lại.
	// Không tính EndPK+1 khi EndPK == MaxInt64 (tràn); Finished đánh dấu đã flush tới MaxPK.
	savePlan := func(c *Chunk) error {
		return s.updatePlan(table, func(p *SnapshotPlan) {
			if generic {
				if c.KeySet == nil {
					p.LastKey = toKeyVals(c.Hi.V)
					if maxK, err := codec.Encode(fromKeyVals(p.MaxKey)); err == nil && c.Hi.K >= maxK {
						p.Finished = true
					}
				}
				p.RereadKeyVals = nil
				for _, b := range s.Manager.RereadBounds(table) {
					p.RereadKeyVals = append(p.RereadKeyVals, toKeyVals(b.V))
				}
				return
			}
			if c.KeySet == nil {
				if c.EndPK >= p.MaxPK {
					p.Finished = true
				}
				if c.EndPK < math.MaxInt64 {
					p.NextPK = c.EndPK + 1
				} else {
					p.NextPK = c.EndPK
				}
			}
			p.Reread = s.Manager.RereadKeys(table)
		})
	}
	if s.Barrier != nil {
		err = s.Barrier(ctx, register)
	} else {
		err = register()
	}
	if err != nil {
		return fmt.Errorf("snapshot add %s: register ranges: %w", table, err)
	}
	finish := func() error {
		if source, ok := s.Chunks.(interface {
			CompletionWatermark(context.Context) (checkpoint.AppliedSet, error)
		}); ok {
			high, err := source.CompletionWatermark(ctx)
			if err != nil {
				return fmt.Errorf("snapshot %s completion watermark: %w", table, err)
			}
			// Never wait under Barrier: the router must run to reach high.
			if err := rendezvousWaitFn(ctx, high); err != nil {
				return fmt.Errorf("snapshot %s completion rendezvous: %w", table, err)
			}
		}
		return nil
	}

	// 3. Xử lý lần lượt từng chunk
	quotedSel := make([]string, len(columnNames))
	for i, c := range columnNames {
		quotedSel[i] = quoteIdent(c)
	}
	colsStr := strings.Join(quotedSel, ", ")
	src := s.Source
	if src == nil {
		src = &sqlSourceQuerier{db: srcDB}
	}

	// processChunk: đọc (low → SELECT → high), điểm hẹn, flush trong barrier, lưu plan, giãn nhịp.
	processOne := func(chunk *Chunk) (*Chunk, error) {
		var read ChunkRead
		var chunkHigh checkpoint.AppliedSet
		var err error
		diag := ChunkDiagnostic{Table: table, StartPK: chunk.StartPK, EndPK: chunk.EndPK, Reread: chunk.KeySet != nil}
		readStart := time.Now()
		if s.Chunks != nil {
			read, chunkHigh, err = s.Chunks.ReadChunk(ctx, s, chunk, columnNames, pkIdxs, table)
		} else if chunk.KeySet != nil {
			return nil, fmt.Errorf("snapshot %s: re-read chunks need a PostgreSQL chunk source", table)
		} else {
			// Watermark (RS-2): low → WAIT_FOR_EXECUTED_GTID_SET(low) → SELECT → high, cùng server.
			read, chunkHigh, err = s.readChunkWatermarked(ctx, src, chunk, kq, colsStr, columnNames, pkIdxs, table)
		}
		if err != nil {
			return nil, err
		}
		diag.Read = time.Since(readStart)
		if s.OnPhase != nil {
			s.OnPhase(table, chunk.StartPK, chunk.EndPK, chunk.KeyRange(), "read", diag.Read)
		}
		stat.Elapsed += diag.Read
		stat.Bytes += read.Bytes
		stat.ReadRows += int64(len(read.Rows))
		if s.OnRead != nil {
			s.OnRead(len(read.Rows), read.Bytes)
		}
		diag.Rows, diag.Bytes = len(read.Rows), read.Bytes
		rows := read.Rows
		var rest *Chunk
		if read.Truncated {
			// Chạm max_chunk_bytes: flush phần đã đọc như một chunk, phần còn lại đọc tiếp ngay sau
			// (cùng low, xem SplitReading) — RAM của chunk không vượt trần (review R10).
			if rest, err = s.Manager.SplitReading(chunk, read.Cut); err != nil {
				return nil, err
			}
			if s.OnTruncatedRead != nil {
				s.OnTruncatedRead()
			}
		}
		s.Manager.FinishReading(chunk, chunkHigh, rows)

		// Rendezvous: chờ stream xử lý hết high watermark
		rendezvousStart := time.Now()
		if err := rendezvousWaitFn(ctx, chunkHigh); err != nil {
			return nil, fmt.Errorf("rendezvous wait failed: %w", err)
		}
		diag.Rendezvous = time.Since(rendezvousStart)
		if s.OnPhase != nil {
			s.OnPhase(table, chunk.StartPK, chunk.EndPK, chunk.KeyRange(), "rendezvous", diag.Rendezvous)
		}

		// Flush: merge có thứ tự snapshot và buffer trong 1 transaction ở target và chuyển sang StateDone
		// Flush trong barrier: mọi Txn router đã nhận phải commit xong trước, để cả bảng ở
		// target nhất quán tại đúng vị trí của router (không xung đột unique key giữa row
		// của chunk và row ở range khác do Txn còn trong hàng đợi).
		var targetFlush time.Duration
		flush := func() error {
			targetStart := time.Now()
			err := s.FlushChunk(ctx, dstDB, chunk, table, pkCol, columnNames)
			targetFlush = time.Since(targetStart)
			return err
		}
		flushStart := time.Now()
		if s.Barrier != nil {
			err = s.Barrier(ctx, flush)
		} else {
			err = flush()
		}
		diag.TargetFlush = targetFlush
		if elapsed := time.Since(flushStart); elapsed > targetFlush {
			diag.BarrierWait = elapsed - targetFlush
		}
		if err == nil {
			// Plan lưu ở file state local, không cùng transaction với flush ở target: crash giữa hai bước
			// để range này "Chưa đọc" trong plan, lần chạy sau dọn rồi đọc lại nó (xem register) — ghi lại
			// các phiên bản đã có, dữ liệu vẫn đúng (RS-1/RS-2). Chấp nhận có chủ ý; test e2e phân biệt ghi
			// lại của snapshot với Txn bị apply hai lần (applyLogDup, tests/e2e).
			planStart := time.Now()
			err = savePlan(chunk)
			diag.PlanSave = time.Since(planStart)
		}
		diag.Flush = time.Since(flushStart)
		if s.OnPhase != nil {
			s.OnPhase(table, chunk.StartPK, chunk.EndPK, chunk.KeyRange(), "flush", diag.Flush)
		}
		if err == nil && chunk.KeySet != nil {
			s.RereadKeysTotal.Add(int64(len(chunk.KeySet)))
		}
		if err != nil {
			return nil, fmt.Errorf("failed to flush chunk %s to target: %w", chunk.KeyRange(), err)
		}

		// Throttling nếu có
		paceStart := time.Now()
		if s.Pace != nil {
			if err := s.Pace(ctx, table, read.Bytes, readStart); err != nil {
				return nil, err
			}
		} else if s.opts.SleepBetweenChunks > 0 {
			time.Sleep(s.opts.SleepBetweenChunks)
		}
		diag.Pace = time.Since(paceStart)
		if s.OnPhase != nil {
			s.OnPhase(table, chunk.StartPK, chunk.EndPK, chunk.KeyRange(), "pace", diag.Pace)
		}
		if s.OnChunk != nil {
			diag.Keys = chunk.KeyRange()
			s.OnChunk(diag)
		}
		return rest, nil
	}
	// processChunk xử lý chunk và mọi phần đuôi tách ra khi chạm max_chunk_bytes, tuần tự.
	processChunk := func(chunk *Chunk) error {
		stat = ChunkStat{}
		for chunk != nil {
			rest, err := processOne(chunk)
			if err != nil {
				return err
			}
			chunk = rest
		}
		return nil
	}

	if generic {
		if err := s.walkGeneric(ctx, srcDB, table, kq, cur, processChunk, func(rows int64) int64 {
			stat.Rows = rows
			return s.nextChunkRows(table, stat)
		}); err != nil {
			return err
		}
		return finish()
	}
	// mainDone: walk chính đã xong. Theo dõi bằng cờ thay vì next > MaxPK (tràn khi MaxPK == MaxInt64).
	mainDone := cur.Empty || cur.Finished || cur.NextPK > cur.MaxPK
	// chunkRows: cỡ chunk chính hiện hành; bắt đầu từ plan, sau mỗi chunk chính do NextChunkRows chọn.
	chunkRows := cur.ChunkRows
	for next := cur.NextPK; ; {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		// Chunk re-read (02 §8) đến hạn — đạt max_pending_cross_range, chờ quá 30 s, hoặc walk chính đã
		// xong — được đọc trước chunk chính kế tiếp (đầu hàng đợi đọc).
		if k := s.Manager.TakeReread(table, time.Now(), mainDone); k != nil {
			if err := processChunk(k); err != nil {
				return err
			}
			continue
		}
		if mainDone {
			// Không còn khóa chờ đọc lại và mọi range đã "Xong": từ đây không thể phát sinh khóa mới
			// (HandleToastPKChangeXID chỉ đánh dấu khi có range chưa xong), bảng snapshot xong.
			break
		}
		var end int64
		if s.Chunks != nil {
			end, err = s.Chunks.KeysetEnd(ctx, table, pkCol, next, cur.MaxPK, chunkRows)
		} else {
			end, err = keysetEnd(ctx, srcDB, table, pkCol, next, cur.MaxPK, chunkRows)
		}
		if err != nil {
			return fmt.Errorf("keyset walk %s from %d: %w", table, next, err)
		}
		chunk, err := s.Manager.CarveChunk(table, next, end)
		if err != nil {
			return err
		}
		if end >= cur.MaxPK {
			mainDone = true
		} else {
			next = end + 1
		}
		if err := processChunk(chunk); err != nil {
			return err
		}
		stat.Rows = chunkRows
		chunkRows = s.nextChunkRows(table, stat)
	}

	return finish()
}

// ChunkStat là số liệu đọc của một chunk chính vừa xong, đầu vào của luật cỡ chunk (02 §7).
type ChunkStat struct {
	Rows     int64         // cỡ chunk (số hàng) đã dùng khi cắt chunk
	ReadRows int64         // số hàng thực đọc được
	Bytes    int64         // số byte row thực đọc được
	Elapsed  time.Duration // thời gian đọc chunk (gồm watermark), không gồm điểm hẹn / flush / giãn nhịp
}

// nextChunkRows: cỡ chunk chính kế tiếp. Không có NextChunkRows thì giữ nguyên; kết quả không nhỏ hơn
// min_chunk_rows.
func (s *MySQLSnapshotter) nextChunkRows(table model.TableID, st ChunkStat) int64 {
	if s.NextChunkRows == nil {
		return st.Rows
	}
	n := s.NextChunkRows(table, st)
	if minRows := s.opts.MinChunkRows; n < minRows {
		n = minRows
	}
	if n < 1 {
		n = 1
	}
	return n
}

// keysetEnd trả về khóa cuối của chunk bắt đầu ở start: khóa thứ `rows` tính từ start
// (SELECT pk ... LIMIT 1 OFFSET rows-1), hoặc max nếu không còn đủ khóa.
func keysetEnd(ctx context.Context, db *sql.DB, table model.TableID, pkCol string, start, max, rows int64) (int64, error) {
	if rows <= 0 {
		rows = 5000
	}
	q := fmt.Sprintf("SELECT %s FROM %s WHERE %s >= ? AND %s <= ? ORDER BY %s LIMIT 1 OFFSET %d",
		quoteIdent(pkCol), quoteTable(table), quoteIdent(pkCol), quoteIdent(pkCol), quoteIdent(pkCol), rows-1)
	var end int64
	err := db.QueryRowContext(ctx, q, start, max).Scan(&end)
	if err == sql.ErrNoRows {
		return max, nil
	}
	if err != nil {
		return 0, err
	}
	return end, nil
}

// flushRowsToTarget ghi các row đã merge vào target database trong một transaction duy nhất.
func flushRowsToTarget(
	ctx context.Context,
	dstDB *sql.DB,
	table model.TableID,
	pkCol string,
	columnNames []string,
	rows []*model.RowChange,
	startPK, endPK int64,
) error {
	return flushRowsRange(ctx, dstDB, table, pkCol, columnNames, rows,
		fmt.Sprintf("%s >= ? AND %s <= ?", quoteIdent(pkCol), quoteIdent(pkCol)), []any{startPK, endPK})
}

// flushRowsRange như flushRowsToTarget với điều kiện range bất kỳ (tuple PK, việc C).
func flushRowsRange(
	ctx context.Context,
	dstDB *sql.DB,
	table model.TableID,
	pkCol string,
	columnNames []string,
	rows []*model.RowChange,
	rangeCond string,
	rangeArgs []any,
) error {
	return flushRowsRangeTimed(ctx, dstDB, table, pkCol, columnNames, rows, rangeCond, rangeArgs, nil)
}

func flushRowsRangeTimed(
	ctx context.Context,
	dstDB *sql.DB,
	table model.TableID,
	pkCol string,
	columnNames []string,
	rows []*model.RowChange,
	rangeCond string,
	rangeArgs []any,
	diag *TargetFlushDiagnostic,
) error {
	// Kết nối riêng: tắt kiểm tra FK chỉ trong phiên flush (bảng con có thể được flush trước khi
	// Txn của row cha còn trong hàng đợi được apply; thứ tự stream vẫn do writeset bảo đảm).
	phaseStart := time.Now()
	conn, err := dstDB.Conn(ctx)
	if diag != nil {
		diag.PoolWait += time.Since(phaseStart)
	}
	if err != nil {
		return err
	}
	// Kết nối trở lại pool với foreign_key_checks=0, đúng mặc định phiên ghi của pipeline
	// (DSN target). Không đặt lại 1, vì writer dùng chung pool.
	defer conn.Close()
	phaseStart = time.Now()
	if _, err := conn.ExecContext(ctx, "SET SESSION foreign_key_checks = 0"); err != nil {
		if diag != nil {
			diag.SessionSetup += time.Since(phaseStart)
		}
		return err
	}
	if diag != nil {
		diag.SessionSetup += time.Since(phaseStart)
	}
	phaseStart = time.Now()
	tx, err := conn.BeginTx(ctx, nil)
	if diag != nil {
		diag.Begin += time.Since(phaseStart)
	}
	if err != nil {
		return err
	}
	defer tx.Rollback()
	phaseStart = time.Now()
	if err := checkpoint.CheckFence(ctx, tx, false); err != nil { // SG-1, review R07
		if diag != nil {
			diag.Fence += time.Since(phaseStart)
		}
		return err
	}
	if diag != nil {
		diag.Fence += time.Since(phaseStart)
	}

	// Range [startPK, endPK] ở target phải đúng bằng ảnh đã merge: xóa row không còn ở source
	// (bị DELETE trong lúc range "Chưa đọc", hoặc còn sót từ lần snapshot trước khi crash),
	// cùng transaction với upsert nên target không bao giờ hiển thị trạng thái lùi (RS-1).
	phaseStart = time.Now()
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("DELETE FROM %s WHERE %s", quoteTable(table), rangeCond), rangeArgs...); err != nil {
		if diag != nil {
			diag.Delete += time.Since(phaseStart)
		}
		return fmt.Errorf("clear chunk range on target: %w", err)
	}
	if diag != nil {
		diag.Delete += time.Since(phaseStart)
	}
	if len(rows) == 0 {
		phaseStart = time.Now()
		err := tx.Commit()
		if diag != nil {
			diag.Commit += time.Since(phaseStart)
		}
		return err
	}

	// Ghi theo batch multi-row upsert, cắt theo số row VÀ theo byte (≤ max_allowed_packet/4 của target,
	// chừa chỗ cho escape khi interpolate): trước đây cố định 1000 row — row lớn thì câu lệnh vượt
	// max_allowed_packet (server cắt kết nối), row nhỏ thì quá nhiều round-trip tới target ở xa.
	maxPacket, err := snapshotTargetMaxPacket(ctx, tx, dstDB)
	if err != nil {
		return err
	}
	bounds, err := snapshotUpsertBatches(rows, snapshotUpsertBudget(maxPacket), snapshotUpsertMaxRows, maxPacket)
	if err != nil {
		return fmt.Errorf("table %s: %w", table, err)
	}
	phaseStart = time.Now()
	for _, bd := range bounds {
		batch := rows[bd[0]:bd[1]]

		var valPlaceholders []string
		var args []any
		for _, row := range batch {
			var phs []string
			colMap := make(map[string]any)
			for _, c := range row.Cols {
				colMap[c.Name] = c.Value
			}
			for _, col := range columnNames {
				phs = append(phs, "?")
				args = append(args, colMap[col])
			}
			valPlaceholders = append(valPlaceholders, "("+strings.Join(phs, ", ")+")")
		}

		var updateExprs []string
		for _, col := range columnNames {
			if col != pkCol {
				updateExprs = append(updateExprs, fmt.Sprintf("%s = VALUES(%s)", quoteIdent(col), quoteIdent(col)))
			}
		}

		if len(updateExprs) == 0 {
			updateExprs = append(updateExprs, fmt.Sprintf("%s = %s", quoteIdent(pkCol), quoteIdent(pkCol)))
		}
		quotedCols := make([]string, len(columnNames))
		for i, c := range columnNames {
			quotedCols[i] = quoteIdent(c)
		}
		query := fmt.Sprintf(
			"INSERT INTO %s (%s) VALUES %s ON DUPLICATE KEY UPDATE %s",
			quoteTable(table),
			strings.Join(quotedCols, ", "),
			strings.Join(valPlaceholders, ", "),
			strings.Join(updateExprs, ", "),
		)

		if _, err := tx.ExecContext(ctx, query, args...); err != nil {
			if diag != nil {
				diag.Upsert += time.Since(phaseStart)
			}
			return fmt.Errorf("upsert flush batch failed: %w", err)
		}
		if diag != nil {
			diag.Batches++
		}
	}
	if diag != nil {
		diag.Upsert += time.Since(phaseStart)
	}

	phaseStart = time.Now()
	err = tx.Commit()
	if diag != nil {
		diag.Commit += time.Since(phaseStart)
	}
	return err
}

func quoteIdent(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func quoteTable(t model.TableID) string {
	if t.Schema == "" {
		return quoteIdent(t.Table)
	}
	return quoteIdent(t.Schema) + "." + quoteIdent(t.Table)
}

func (s *MySQLSnapshotter) target(t model.TableID) model.TableID {
	if s.TargetName != nil {
		return s.TargetName(t)
	}
	return t
}

// clearMySQLTable xóa mọi row của bảng đích MySQL trong một transaction có kiểm fence (SG-1, R07).
func clearMySQLTable(ctx context.Context, dstDB *sql.DB, t model.TableID) error {
	tx, err := dstDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := checkpoint.CheckFence(ctx, tx, false); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("DELETE FROM %s", quoteTable(t))); err != nil {
		return err
	}
	return tx.Commit()
}

// clearUnread xóa phần "Chưa đọc" của plan dở ở bảng đích (xem SnapshotAdd, nhánh resumed).
func (s *MySQLSnapshotter) clearUnread(ctx context.Context, dstDB *sql.DB, table model.TableID, pkCol string, lo, hi int64, hasRange bool, keys []int64) error {
	t := s.target(table)
	if s.ClearUnread != nil {
		return s.ClearUnread(ctx, t, pkCol, lo, hi, hasRange, keys)
	}
	if dstDB == nil {
		return fmt.Errorf("no target to clear (set ClearUnread when FlushRows replaces the MySQL target)")
	}
	conn, err := dstDB.Conn(ctx)
	if err != nil {
		return err
	}
	// FOREIGN_KEY_CHECKS=0: không cascade xóa/đổi row con ở bảng khác (giống flushRowsToTarget). Trả
	// kết nối về pool với ĐÚNG giá trị cũ của phiên: kết nối ghi của pipeline mặc định
	// foreign_key_checks=0 (pipeline.targetDSN); để lại 1 thì writer dùng lại kết nối này sẽ bị 1452
	// khi row cha còn ở phần chưa đọc (đã gặp ở e2e kill -9). Không khôi phục được thì bỏ kết nối.
	var prev int
	if err := conn.QueryRowContext(ctx, "SELECT @@SESSION.foreign_key_checks").Scan(&prev); err != nil {
		conn.Close()
		return err
	}
	restored := false
	defer func() {
		if !restored {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn }) // loại khỏi pool
		}
		conn.Close()
	}()
	if _, err := conn.ExecContext(ctx, "SET SESSION FOREIGN_KEY_CHECKS = 0"); err != nil {
		return err
	}
	restore := func() error {
		_, err := conn.ExecContext(context.Background(), fmt.Sprintf("SET SESSION FOREIGN_KEY_CHECKS = %d", prev))
		restored = err == nil
		return err
	}
	if err := func() error {
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := checkpoint.CheckFence(ctx, tx, false); err != nil { // SG-1, review R07
			return err
		}
		if hasRange {
			q := fmt.Sprintf("DELETE FROM %s WHERE %s >= ? AND %s <= ?", quoteTable(t), quoteIdent(pkCol), quoteIdent(pkCol))
			if _, err := tx.ExecContext(ctx, q, lo, hi); err != nil {
				return err
			}
		}
		for i := 0; i < len(keys); i += 1000 {
			end := i + 1000
			if end > len(keys) {
				end = len(keys)
			}
			ph := strings.TrimSuffix(strings.Repeat("?,", end-i), ",")
			args := make([]any, 0, end-i)
			for _, k := range keys[i:end] {
				args = append(args, k)
			}
			q := fmt.Sprintf("DELETE FROM %s WHERE %s IN (%s)", quoteTable(t), quoteIdent(pkCol), ph)
			if _, err := tx.ExecContext(ctx, q, args...); err != nil {
				return err
			}
		}
		return tx.Commit()
	}(); err != nil {
		return err
	}
	return restore()
}

// MySQL BIT values are packed bytes; textual columns keep the established string representation.
func snapshotColumnValue(b []byte, databaseType string) model.Value {
	if databaseType == "BIT" {
		return append([]byte(nil), b...)
	}
	return string(b)
}

const (
	// snapshotUpsertMaxRows / snapshotUpsertMaxBytes: trần một câu INSERT ... ON DUPLICATE KEY UPDATE của flush
	// snapshot. Ngân sách byte thực = min(snapshotUpsertMaxBytes, max_allowed_packet/4).
	snapshotUpsertMaxRows  = 5000
	snapshotUpsertMaxBytes = 8 << 20
	snapshotPacketSlack    = 64 << 10
)

// snapshotMaxPacket: @@max_allowed_packet đã đọc của mỗi pool target (giá trị toàn cục, đọc một lần).
var snapshotMaxPacket sync.Map // *sql.DB → int64

func snapshotTargetMaxPacket(ctx context.Context, tx *sql.Tx, db *sql.DB) (int64, error) {
	if v, ok := snapshotMaxPacket.Load(db); ok {
		return v.(int64), nil
	}
	var mp int64
	if err := tx.QueryRowContext(ctx, "SELECT @@max_allowed_packet").Scan(&mp); err != nil {
		return 0, fmt.Errorf("read target max_allowed_packet: %w", err)
	}
	snapshotMaxPacket.Store(db, mp)
	return mp, nil
}

func snapshotUpsertBudget(maxPacket int64) int64 {
	b := int64(snapshotUpsertMaxBytes)
	if maxPacket > 0 && maxPacket/4 < b {
		b = maxPacket / 4
	}
	if b < 1 {
		b = 1
	}
	return b
}

// snapshotRowBytes ước lượng payload của một row khi gửi (độ dài chuỗi/byte, số cố định cho kiểu khác).
func snapshotRowBytes(r *model.RowChange) int64 {
	var n int64
	for _, c := range r.Cols {
		switch v := c.Value.(type) {
		case string:
			n += int64(len(v)) + 4
		case []byte:
			n += int64(len(v)) + 4
		default:
			n += 24
		}
	}
	return n
}

// snapshotUpsertBatches chia rows thành các đoạn [i, j): mỗi đoạn ≤ maxRows row và ≤ budget byte (một row
// lớn hơn budget đi một mình). Row mà riêng nó (tính cả escape ~2x) không vừa max_allowed_packet: lỗi rõ.
func snapshotUpsertBatches(rows []*model.RowChange, budget int64, maxRows int, maxPacket int64) ([][2]int, error) {
	var out [][2]int
	start, bytes := 0, int64(0)
	for i, r := range rows {
		rb := snapshotRowBytes(r)
		if maxPacket > 0 && 2*rb+snapshotPacketSlack > maxPacket {
			return nil, fmt.Errorf("snapshot row key %v: payload ~%d bytes cannot fit target max_allowed_packet %d; raise max_allowed_packet on the target", r.Key, rb, maxPacket)
		}
		if i > start && (i-start >= maxRows || bytes+rb > budget) {
			out = append(out, [2]int{start, i})
			start, bytes = i, 0
		}
		bytes += rb
	}
	if start < len(rows) {
		out = append(out, [2]int{start, len(rows)})
	}
	return out, nil
}

// waitRoutedVisible runs inside the Barrier, before a MySQL table's bounds are read and its
// ranges registered. Until then the router drops the table's events (beforeRegister),
// trusting that the bounds and the chunks read afterwards see them. The binlog dump
// thread sends a transaction once the binlog is synced, before the InnoDB commit (group
// commit, semi-sync AFTER_SYNC), so a dropped transaction may not be visible yet: its row
// above MAX(key) then fell in the "done" tail and was never read, and a row inside the
// range could be missed by the first chunk (its GTID is in neither low nor the discards).
//   - GTID mode: wait until every GTID the router has handled is executed on the server
//     the bounds are read from; gtid_executed includes a transaction only after its commit.
//   - Binlog position mode: take the table's metadata lock (Pos.Low runs LOCK TABLES READ),
//     which waits for every transaction writing the table to finish committing.
func (s *MySQLSnapshotter) waitRoutedVisible(ctx context.Context, srcDB *sql.DB, table model.TableID) error {
	if s.Pos != nil {
		if _, err := s.Pos.Low(ctx, table); err != nil {
			return fmt.Errorf("snapshot %s: wait for routed transactions to commit: %w", table, err)
		}
		return nil
	}
	if s.SeenGTIDs == nil || srcDB == nil {
		return nil
	}
	seen := s.SeenGTIDs()
	if strings.TrimSpace(seen) == "" {
		return nil
	}
	q := &sqlSourceQuerier{db: srcDB}
	for attempt := 1; ; attempt++ {
		conn, err := q.OpenChunkConn(ctx)
		if err != nil {
			return err
		}
		err = WaitForExecutedGTIDSet(ctx, conn, seen, WaitExecutedGTIDTimeoutSeconds)
		_ = conn.Close()
		if err == nil {
			return nil
		}
		if !isRetryableMySQLError(err) || attempt >= waitGTIDMaxAttempts || ctx.Err() != nil {
			return fmt.Errorf("snapshot %s: wait for routed transactions to commit: %w", table, err)
		}
	}
}
