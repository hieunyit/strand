package writer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"strand/internal/checkpoint"
	"strand/internal/exitcode"
	"strand/internal/model"
)

// spec: 02 §3, §4 quy tắc 3, 6; invariant: CP-1, SG-1

// DeltaRow đại diện cho dữ liệu delta của một worker tại thời điểm commit batch.
// spec: 02 §3
type DeltaRow struct {
	PipelineID string
	WorkerID   int
	Epoch      int64
	BatchNo    int64
	Applied    string

	// Global (chế độ strict, 02 §4 quy tắc 5): không ghi row delta; thay vào đó ghi row toàn cục
	// trong chính transaction commit, có điều kiện epoch. Hàm được gọi SAU khi đến lượt commit
	// (mọi batch có seq nhỏ hơn đã commit), trả chuỗi applied mới của row toàn cục.
	Global func() (string, error)

	// Stats (tùy chọn): writer (PG, MySQL) điền số row đã ghi của batch khi ApplyBatch thành công.
	Stats *ApplyStats

	// OnApplied (strict song song, tùy chọn): gọi khi dữ liệu của batch đã ghi xong, trước khi chờ lượt
	// commit — từ đó batch không xin thêm lock nào, batch sau chạm cùng row chỉ phải chờ nó commit.
	OnApplied func()

	// turn (strict song song, đặt bởi writer PG): ghi nhận lúc ghi dữ liệu (BeginApply/EndApply) và, trừ
	// khi hasTurn, chờ lượt sau khi ghi dữ liệu, trước row toàn cục. hasTurn: lần ghi lại sau khi nhường,
	// batch đã có lượt — vẫn ghi nhận lúc ghi để batch sau giữ lock nó cần biết mà nhường.
	turn    *CommitOrderer
	hasTurn bool
}

// errYieldTurn: batch nhường lượt (strict song song) — transaction đã rollback, ghi lại khi đến lượt.
var errYieldTurn = errors.New("strict commit order: yield the turn and apply again")

// ApplyStats: số liệu một lần ApplyBatch (F11).
type ApplyStats struct {
	Rows int64 // số row nguồn nằm trong câu lệnh đã chạy thành công
	// Statements, Bytes: số câu lệnh dữ liệu và kích thước ước lượng (SQL + tham số) của chúng; không
	// tính row delta và row checkpoint (metric strand_target_statements_total, _write_bytes_total).
	Statements, Bytes int64
	// Commit: thời gian COMMIT của transaction batch (strand_target_commit_duration_seconds).
	Commit time.Duration
}

// RowsNotWrittenError (F11): batch có row đã được định tuyến tới writer nhưng không nằm trong câu lệnh
// nào đã chạy thành công. Trả TRƯỚC commit (transaction rollback cùng row delta): pipeline phải dừng
// thay vì đánh dấu các Txn đã apply — mất row âm thầm tệ hơn dừng.
type RowsNotWrittenError struct {
	Routed, Handed, Written int64
	Seqs                    []uint64
	Positions               []string
}

func (e *RowsNotWrittenError) Error() string {
	return fmt.Sprintf("rows routed but not written: routed %d, handed to writer %d, written %d (txn seqs %v, positions %v)",
		e.Routed, e.Handed, e.Written, e.Seqs, e.Positions)
}

// checkRowsWritten so số row định tuyến (Σ TotalRows của batch), số row writer đã nhận và số row đã ghi.
func checkRowsWritten(batch []*model.Txn, routed, handed, written int64) error {
	if routed == handed && handed == written {
		return nil
	}
	e := &RowsNotWrittenError{Routed: routed, Handed: handed, Written: written}
	for _, t := range batch {
		e.Seqs = append(e.Seqs, t.Seq())
		e.Positions = append(e.Positions, t.SourcePos.String())
	}
	return e
}

// Writer là interface áp dụng các batch transaction vào target database.
// invariant: CP-1, SG-1
type Writer interface {
	// ApplyBatch áp dụng batch transaction cùng row delta trong cùng một transaction ở target (CP-1).
	ApplyBatch(ctx context.Context, batch []*model.Txn, delta DeltaRow) error
}

// -----------------------------------------------------------------------------
// Khóa chính và quote identifier
// -----------------------------------------------------------------------------

// pkRegistry lưu tên các cột khóa chính theo bảng. Writer không đoán khóa chính:
// bảng chưa đăng ký chỉ được chấp nhận khi khóa có đúng 1 cột (mặc định tên "id",
// giữ tương thích cũ); khóa nhiều cột mà chưa đăng ký thì từ chối.
type pkRegistry struct {
	mu      sync.RWMutex
	pks     map[model.TableID][]string
	keyless map[model.TableID]bool
	strCols map[model.TableID]map[string]bool
}

// setKeyless đánh dấu bảng keyless: cột "khóa" là mọi cột; UPDATE/DELETE khớp row theo ảnh đầy đủ (keyless.go).
func (r *pkRegistry) setKeyless(t model.TableID, on bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.keyless == nil {
		r.keyless = make(map[model.TableID]bool)
	}
	r.keyless[t] = on
}

func (r *pkRegistry) setStringCols(t model.TableID, cols []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.strCols == nil {
		r.strCols = make(map[model.TableID]map[string]bool)
	}
	m := make(map[string]bool, len(cols))
	for _, c := range cols {
		m[c] = true
	}
	r.strCols[t] = m
}

func (r *pkRegistry) stringCols(t model.TableID) map[string]bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.strCols[t]
}

func (r *pkRegistry) isKeyless(t model.TableID) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.keyless[t]
}

func (r *pkRegistry) set(t model.TableID, cols []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.pks == nil {
		r.pks = make(map[model.TableID][]string)
	}
	r.pks[t] = append([]string(nil), cols...)
}

// registered trả về khóa chính đã đăng ký (nil nếu chưa).
func (r *pkRegistry) registered(t model.TableID) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.pks[t]
}

func (r *pkRegistry) get(t model.TableID, nKey int) ([]string, error) {
	r.mu.RLock()
	cols, ok := r.pks[t]
	r.mu.RUnlock()
	if ok {
		if nKey != len(cols) {
			return nil, fmt.Errorf("table %s: key has %d values but primary key has %d columns", t, nKey, len(cols))
		}
		return cols, nil
	}
	if nKey <= 1 {
		return []string{"id"}, nil
	}
	return nil, fmt.Errorf("table %s: primary key columns unknown for %d-column key; register with SetPrimaryKey", t, nKey)
}

func quoteMySQL(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func quoteMySQLTable(t model.TableID) string {
	if t.Schema == "" {
		return quoteMySQL(t.Table)
	}
	return quoteMySQL(t.Schema) + "." + quoteMySQL(t.Table)
}

func quotePG(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func quotePGTable(t model.TableID) string {
	if t.Schema == "" {
		return quotePG(t.Table)
	}
	return quotePG(t.Schema) + "." + quotePG(t.Table)
}

func toArgs(vs []model.Value) []any {
	out := make([]any, len(vs))
	for i, v := range vs {
		out[i] = v
	}
	return out
}

func hasUnchanged(rc *model.RowChange) bool {
	for _, c := range rc.Cols {
		if c.Unchanged {
			return true
		}
	}
	return false
}

func keysDiffer(a, b []model.Value) bool {
	if len(a) != len(b) {
		return true
	}
	for i := range a {
		if fmt.Sprint(a[i]) != fmt.Sprint(b[i]) {
			return true
		}
	}
	return false
}

// validateStrictBatch kiểm tra batch ở chế độ strict gồm các seq liên tiếp (CP-5).
func validateStrictBatch(batch []*model.Txn) error {
	for i, t := range batch {
		if t.Seq() == 0 {
			return fmt.Errorf("strict commit order: txn %v has no seq", t.SourcePos)
		}
		if i > 0 && t.Seq() != batch[i-1].Seq()+1 {
			return fmt.Errorf("strict commit order: batch seqs not consecutive (%d then %d)", batch[i-1].Seq(), t.Seq())
		}
	}
	return nil
}

func resolveDelta(delta DeltaRow, pipelineID string, workerID int, epoch int64) (string, int, int64) {
	pid, wid, ep := delta.PipelineID, delta.WorkerID, delta.Epoch
	if pid == "" {
		pid = pipelineID
	}
	if wid == 0 {
		wid = workerID
	}
	if ep == 0 {
		ep = epoch
	}
	return pid, wid, ep
}

// -----------------------------------------------------------------------------
// MySQLWriter
// -----------------------------------------------------------------------------

// MySQLWriter cài đặt Writer cho MySQL target.
type MySQLWriter struct {
	db                  *sql.DB
	pipelineID          string
	workerID            int
	epoch               int64
	orderer             *CommitOrderer
	pk                  pkRegistry
	pipelining          bool
	nativeCascades      bool
	mu                  sync.Mutex
	maxPacket           atomic.Int64 // @@max_allowed_packet của target, 0 = chưa đọc (review N13)
	MultiRowUpsertCount int64
	TotalUpsertRows     int64
}

// NewMySQLWriter khởi tạo MySQLWriter mới.
func NewMySQLWriter(db *sql.DB, pipelineID string, workerID int, epoch int64) *MySQLWriter {
	return &MySQLWriter{
		db:         db,
		pipelineID: pipelineID,
		workerID:   workerID,
		epoch:      epoch,
	}
}

// SetStatementPipelining bật gửi các câu lệnh dữ liệu theo lô multi-statement (DSN phải có
// multiStatements=true và interpolateParams=true).
func (w *MySQLWriter) SetStatementPipelining(on bool) { w.pipelining = on }

// SetNativeCascades selects in-place writes. Its SQL pool must have foreign_key_checks
// and clientFoundRows enabled, and its target must be seeded at the starting checkpoint.
func (w *MySQLWriter) SetNativeCascades(on bool) { w.nativeCascades = on }

// SetPrimaryKey khai báo tên các cột khóa chính của bảng (theo thứ tự của RowChange.Key).
func (w *MySQLWriter) SetPrimaryKey(t model.TableID, cols []string) { w.pk.set(t, cols) }

// SetKeyless bật/tắt chế độ keyless của bảng (tables.keyless=full_row).
// SetKeylessStringCols khai báo các cột chuỗi (CHAR/VARCHAR/TEXT/ENUM/SET) của bảng keyless: khớp thêm theo byte.
func (w *MySQLWriter) SetKeylessStringCols(t model.TableID, cols []string) {
	w.pk.setStringCols(t, cols)
}

func (w *MySQLWriter) SetKeyless(t model.TableID, on bool) { w.pk.setKeyless(t, on) }

// SetCommitOrderer gán CommitOrderer để kiểm soát thứ tự commit (CP-5).
func (w *MySQLWriter) SetCommitOrderer(orderer *CommitOrderer) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.orderer = orderer
}

// GetStats trả về số lượng câu lệnh multi-row upsert và tổng số row đã upsert.
func (w *MySQLWriter) GetStats() (multiRowUpserts, totalUpsertRows int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.MultiRowUpsertCount, w.TotalUpsertRows
}

// EnsureWorkerRow đảm bảo row cho worker_id đã tồn tại trong _strand_worker_delta.
// Không bao giờ hạ epoch: instance có epoch cũ hơn row hiện tại nhận lỗi fenced (SG-1).
func (w *MySQLWriter) EnsureWorkerRow(ctx context.Context) error {
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin worker row transaction: %w", err)
	}
	defer tx.Rollback()
	// Match AdvanceEpoch's pipeline-before-worker lock order. The shared lock
	// remains held until insertion commits, so takeover must then advance this row.
	fenceCtx := checkpoint.WithFence(ctx, checkpoint.Fence{PipelineID: w.pipelineID, Epoch: w.epoch})
	if err := checkpoint.CheckFence(fenceCtx, tx, false); err != nil {
		return err
	}
	query := `INSERT INTO _strand_worker_delta (pipeline_id, worker_id, epoch, batch_no, applied)
	VALUES (?, ?, ?, 1, '')
	ON DUPLICATE KEY UPDATE epoch = GREATEST(epoch, VALUES(epoch))`
	if _, err := tx.ExecContext(ctx, query, w.pipelineID, w.workerID, w.epoch); err != nil {
		return fmt.Errorf("failed to ensure mysql worker row: %w", err)
	}
	var cur int64
	if err := tx.QueryRowContext(ctx,
		"SELECT epoch FROM _strand_worker_delta WHERE pipeline_id = ? AND worker_id = ?",
		w.pipelineID, w.workerID).Scan(&cur); err != nil {
		return fmt.Errorf("failed to read mysql worker row epoch: %w", err)
	}
	if cur != w.epoch {
		return exitcode.New(exitcode.ErrFenced, exitcode.Fenced,
			fmt.Sprintf("worker %d fenced: row epoch %d, instance epoch %d", w.workerID, cur, w.epoch), nil)
	}
	return tx.Commit()
}

// ApplyBatch ghi dữ liệu của batch và cập nhật row delta trong cùng transaction.
// spec: 02 §4 quy tắc 3: nếu số row bị ảnh hưởng khác 1 thì rollback và trả về lỗi fenced.
func (w *MySQLWriter) ApplyBatch(ctx context.Context, batch []*model.Txn, delta DeltaRow) (err error) {
	w.mu.Lock()
	orderer := w.orderer
	w.mu.Unlock()

	strict := orderer != nil && orderer.Mode() == "strict" && len(batch) > 0
	parallel := strict && orderer.Parallel()
	if strict {
		if err := validateStrictBatch(batch); err != nil {
			return err
		}
		if !parallel {
			// Chờ đến lượt TRƯỚC khi mở transaction (CP-5). Nếu thực thi câu lệnh trước rồi mới chờ,
			// batch đang chờ giữ row/gap lock mà batch seq nhỏ hơn cần: seq nhỏ chờ lock, seq lớn chờ
			// lượt — InnoDB không thấy vòng chờ này. Strict song song xử lý vòng chờ đó bằng nhường lượt
			// (CommitOrderer.WaitTurnOrYield).
			if err := orderer.WaitTurn(ctx, batch[0].Seq()); err != nil {
				return err
			}
		}
	}
	// Strict song song: ghi dữ liệu trước, chờ lượt sau. Nhường lượt → rollback, chờ lượt không giữ lock
	// rồi ghi lại (lần sau đã có lượt nên không chờ nữa).
	waitTurn := parallel
	for {
		yielded, err := w.applyBatchOnce(ctx, batch, delta, orderer, strict, parallel, waitTurn)
		if err != nil || !yielded {
			return err
		}
		if err := orderer.WaitTurn(ctx, batch[0].Seq()); err != nil {
			return err
		}
		waitTurn = false
	}
}

// applyBatchOnce: một lần ghi batch trong một transaction. parallel (strict song song): ghi nhận lúc ghi
// dữ liệu (BeginApply/EndApply) — kể cả lần ghi lại sau khi nhường, khi batch đã có lượt: batch sau đang
// giữ lock mà nó cần trong lúc chờ lượt chỉ nhường khi thấy batch đến lượt đang ghi (WaitTurnOrYield);
// không ghi nhận thì hai bên chờ nhau tới innodb_lock_wait_timeout. waitTurn: chờ lượt sau khi ghi dữ
// liệu; yielded = true khi phải nhường (transaction đã rollback, không gì được commit).
func (w *MySQLWriter) applyBatchOnce(ctx context.Context, batch []*model.Txn, delta DeltaRow, orderer *CommitOrderer, strict, parallel, waitTurn bool) (yielded bool, err error) {
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()
	committing := false

	if parallel {
		orderer.BeginApply(batch[0].Seq())
		defer orderer.EndApply(batch[0].Seq())
	}
	// 1. Ghi dữ liệu vào các bảng ứng dụng (kể cả Txn đã tràn đĩa). Upsert liên tiếp cùng bảng,
	// cùng tập cột được gom thành multi-row qua ranh giới các Txn của batch: thứ tự row trong
	// transaction đích giữ nguyên, nhưng số round-trip giảm.
	var cur *mysqlUpsertBatch
	budget, maxPacket, err := w.queueLimits(ctx, tx)
	if err != nil {
		return false, err
	}
	q := &stmtQueue{tx: tx, on: w.pipelining, budget: budget, maxPacket: maxPacket}
	var routed int64
	for _, txn := range batch {
		routed += txn.TotalRows()
		if err := w.applyTxnMySQL(ctx, q, txn, &cur); err != nil {
			return false, fmt.Errorf("failed to apply row changes: %w", err)
		}
	}
	if cur != nil {
		if err := cur.flush(ctx, q); err != nil {
			return false, fmt.Errorf("failed to apply row changes: %w", err)
		}
	}
	if err := q.flush(ctx); err != nil {
		return false, fmt.Errorf("failed to apply row changes: %w", err)
	}
	// F11 (như writer PG): mọi row đã định tuyến phải nằm trong một câu lệnh đã chạy thành công — kiểm
	// TRƯỚC row delta và commit, để batch thiếu row rollback thay vì được đánh dấu đã apply.
	if err := checkRowsWritten(batch, routed, q.handed, q.written); err != nil {
		return false, err
	}
	if delta.Stats != nil {
		delta.Stats.Rows, delta.Stats.Statements, delta.Stats.Bytes = q.written, q.stmts, q.payload
	}

	pid, wid, ep := resolveDelta(delta, w.pipelineID, w.workerID, w.epoch)
	if delta.Global == nil {
		// 2. Ghi row delta có điều kiện epoch trong CÙNG transaction (CP-1)
		query := "UPDATE _strand_worker_delta SET applied = ?, batch_no = batch_no + 1 WHERE pipeline_id = ? AND worker_id = ? AND epoch = ?"
		res, err := tx.ExecContext(ctx, query, delta.Applied, pid, wid, ep)
		if err != nil {
			return false, fmt.Errorf("failed to update worker delta: %w", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return false, fmt.Errorf("failed to get rows affected: %w", err)
		}
		if affected != 1 {
			// spec: 02 §4 quy tắc 3: số row != 1 -> rollback và dừng với mã fenced
			return false, exitcode.New(exitcode.ErrFenced, exitcode.Fenced, fmt.Sprintf("writer fenced: expected 1 row affected, got %d", affected), nil)
		}
	}

	// 3. Strict song song: dữ liệu đã ghi, giờ mới chờ lượt (row toàn cục và commit theo seq).
	if parallel {
		orderer.EndApply(batch[0].Seq())
	}
	if waitTurn {
		if delta.OnApplied != nil {
			delta.OnApplied()
		}
		y, err := orderer.WaitTurnOrYield(ctx, batch[0].Seq())
		if err != nil {
			return false, err
		}
		if y {
			return true, nil // defer rollback: nhả lock cho batch đến lượt
		}
	}
	if strict {
		// Lỗi TRƯỚC commit: batch chưa commit, lượt vẫn thuộc về nó (caller có thể retry cùng seq).
		// Lỗi KHI commit: kết quả không chắc chắn, dừng orderer để không seq nào commit sau nó.
		defer func() {
			if err != nil && committing {
				orderer.Fail(err)
			}
		}()
	}

	// 3b. Strict, quy tắc 5: row toàn cục ghi trong transaction commit của batch, có điều kiện epoch.
	if delta.Global != nil {
		applied, gerr := delta.Global()
		if gerr != nil {
			return false, gerr
		}
		res, gerr := tx.ExecContext(ctx,
			"UPDATE _strand_checkpoint SET applied = ?, updated_at = NOW(6) WHERE pipeline_id = ? AND epoch = ?",
			applied, pid, ep)
		if gerr != nil {
			return false, fmt.Errorf("failed to update global checkpoint: %w", gerr)
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return false, exitcode.New(exitcode.ErrFenced, exitcode.Fenced, fmt.Sprintf("writer fenced: global checkpoint update affected %d rows", n), nil)
		}
	}

	// 4. Commit cả dữ liệu và delta
	committing = true
	commitStart := time.Now()
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("failed to commit batch transaction: %w", err)
	}
	if delta.Stats != nil {
		delta.Stats.Commit = time.Since(commitStart)
	}

	// 5. Thông báo commit xong cho orderer (CP-5)
	if strict {
		orderer.CommitDone(batch[len(batch)-1].Seq())
	}
	return false, nil
}

// stmtQueue gửi các câu lệnh dữ liệu của một batch theo lô nhiều câu trong một round-trip
// (multi-statement, tham số được driver interpolate phía client), đúng thứ tự. Với một kết
// nối (strict), độ trễ round-trip cho từng câu lệnh là trần thông lượng; gửi theo lô bỏ trần này.
// Câu lệnh cần kiểm số row bị ảnh hưởng (row delta, row toàn cục) không đi qua hàng đợi.
type stmtQueue struct {
	tx   *sql.Tx
	on   bool
	sb   strings.Builder
	args []any
	n    int
	// bytes: ước lượng kích thước payload đang chờ = độ dài SQL + kích thước đã mã hóa của tham số
	// (review N13). Chỉ đếm độ dài SQL (có placeholder) thì blob/text lớn trong args không được tính:
	// SQL ngắn vẫn có thể mang payload vượt max_allowed_packet hoặc cấp phát rất lớn khi interpolate.
	bytes int
	// send: gửi một câu (hoặc lô nhiều câu) xuống target; nil = tx.ExecContext. Tách ra để kiểm
	// thử logic chia lô không cần DB.
	send func(ctx context.Context, query string, args ...any) error
	// budget: ngân sách byte của một lần gửi (0 = stmtQueueMaxBytes); maxPacket: @@max_allowed_packet
	// của target (0 = không biết, không kiểm). Xem MySQLWriter.queueLimits.
	budget    int
	maxPacket int64

	// Bộ đếm phát hiện mất row (F11), như pgApplier: handed = số row nguồn applyTxnMySQL đã nhận;
	// written = số row nguồn nằm trong câu lệnh đã chạy KHÔNG lỗi (khối upsert: mọi row của khối;
	// DELETE: 1; DELETE khóa cũ của đổi PK: 0 — row đó được tính ở upsert khóa mới). Không dùng
	// RowsAffected: ON DUPLICATE KEY UPDATE báo 0/1/2 theo row, DELETE row không có ở target báo 0,
	// và lô multi-statement chỉ trả RowsAffected của câu cuối. pending = số row của các câu đang chờ
	// trong lô (pipelining), chỉ cộng vào written khi cả lô gửi xong không lỗi (driver trả lỗi của
	// bất kỳ câu nào trong lô; server dừng ở câu lỗi).
	handed  int64
	written int64
	pending int64
	// stmts, payload: số câu lệnh dữ liệu đã đưa vào hàng đợi và kích thước ước lượng (ApplyStats).
	stmts, payload int64
}

const (
	// stmtQueueMaxBytes: trần ngân sách byte của một lần gửi (SQL + tham số đã mã hóa), review N13.
	// Khi pipelining, ngân sách thực = min(trần này, max_allowed_packet/4) — chừa biên cho escape
	// khi interpolate (tối đa ~2x) và cho target có max_allowed_packet nhỏ (MySQL 5.7: 4 MiB).
	stmtQueueMaxBytes = 16 * 1024 * 1024
	stmtQueueMinBytes = 64 * 1024
	stmtQueueMaxArgs  = 20000
	// stmtPacketSlack: phần dư cho chữ câu lệnh (tên bảng/cột, ON DUPLICATE KEY UPDATE) và header gói.
	stmtPacketSlack = 64 * 1024
)

func (q *stmtQueue) limit() int {
	if q.budget > 0 {
		return q.budget
	}
	return stmtQueueMaxBytes
}

// budgetFor tính ngân sách byte của lô từ max_allowed_packet (0 = không biết → trần mặc định).
func budgetFor(maxPacket int64) int {
	if maxPacket <= 0 {
		return stmtQueueMaxBytes
	}
	b := maxPacket / 4
	if b > stmtQueueMaxBytes {
		b = stmtQueueMaxBytes
	}
	if b < stmtQueueMinBytes {
		b = stmtQueueMinBytes
	}
	return int(b)
}

// argBytes ước lượng kích thước một tham số khi gửi xuống target (MySQL, PG; review N13): chuỗi/byte tính
// theo độ dài thật (+ dấu nháy/tiền tố), số và kiểu khác tính cố định. Chỉ là ước lượng để chia lô;
// escape khi interpolate có thể làm chuỗi dài hơn, ngân sách 16 MiB chừa biên cho việc đó.
func argBytes(v any) int {
	switch x := v.(type) {
	case nil:
		return 4
	case []byte:
		return len(x) + 10
	case string:
		return len(x) + 3
	case fmt.Stringer:
		return len(x.String()) + 3
	default:
		return 16
	}
}

func argsBytes(args []any) int {
	n := 0
	for _, a := range args {
		n += argBytes(a)
	}
	return n
}

func (q *stmtQueue) do(ctx context.Context, query string, args ...any) error {
	if q.send != nil {
		return q.send(ctx, query, args...)
	}
	_, err := q.tx.ExecContext(ctx, query, args...)
	return err
}

// exec gửi (hoặc xếp lô) một câu lệnh không phủ row nguồn nào (rows = 0).
func (q *stmtQueue) exec(ctx context.Context, query string, args ...any) error {
	return q.execRows(ctx, 0, query, args...)
}

// execRows gửi (hoặc xếp lô) một câu lệnh phủ rows row nguồn; rows được cộng vào written khi câu (hoặc
// lô chứa nó) chạy xong không lỗi.
func (q *stmtQueue) execRows(ctx context.Context, rows int64, query string, args ...any) error {
	if !q.on {
		if err := q.do(ctx, query, args...); err != nil {
			return err
		}
		q.written += rows
		q.count(len(query) + argsBytes(args))
		return nil
	}
	size := len(query) + argsBytes(args)
	q.count(size)
	// Câu mới làm lô vượt ngân sách: gửi phần đang chờ trước, để câu lớn đi một mình (review N13).
	if q.n > 0 && q.bytes+size+2 > q.limit() {
		if err := q.flush(ctx); err != nil {
			return err
		}
	}
	if q.n > 0 {
		q.sb.WriteString(";\n")
		q.bytes += 2
	}
	q.sb.WriteString(query)
	q.args = append(q.args, args...)
	q.bytes += size
	q.n++
	q.pending += rows
	if q.bytes >= q.limit() || len(q.args) >= stmtQueueMaxArgs {
		return q.flush(ctx)
	}
	return nil
}

// count ghi nhận một câu lệnh dữ liệu kích thước size (ApplyStats.Statements/Bytes).
func (q *stmtQueue) count(size int) {
	q.stmts++
	q.payload += int64(size)
}

func (q *stmtQueue) flush(ctx context.Context) error {
	if q.n == 0 {
		return nil
	}
	err := q.do(ctx, q.sb.String(), q.args...)
	pending := q.pending
	q.sb.Reset()
	q.args = q.args[:0]
	q.n = 0
	q.bytes = 0
	q.pending = 0
	if err != nil {
		return fmt.Errorf("apply statements: %w", err)
	}
	q.written += pending
	return nil
}

// mysqlUpsertBatch gom các upsert liên tiếp cùng bảng, cùng tập cột thành một câu multi-row.
type mysqlUpsertBatch struct {
	w      *MySQLWriter
	table  model.TableID
	cols   []string
	pkCols []string
	vals   [][]any
	bytes  int // tổng argsBytes của vals (review N13)
}

func (b *mysqlUpsertBatch) flush(ctx context.Context, q *stmtQueue) error {
	if len(b.vals) == 0 {
		return nil
	}
	b.w.mu.Lock()
	if len(b.vals) > 1 {
		b.w.MultiRowUpsertCount++
	}
	b.w.TotalUpsertRows += int64(len(b.vals))
	b.w.mu.Unlock()

	isPK := make(map[string]bool, len(b.pkCols))
	for _, c := range b.pkCols {
		isPK[c] = true
	}
	quoted := make([]string, len(b.cols))
	var updates []string
	for i, c := range b.cols {
		quoted[i] = quoteMySQL(c)
		if !isPK[c] {
			updates = append(updates, fmt.Sprintf("%s=VALUES(%s)", quoted[i], quoted[i]))
		}
	}
	if len(updates) == 0 {
		updates = append(updates, fmt.Sprintf("%s=%s", quoted[0], quoted[0]))
	}
	rowPH := "(" + strings.TrimSuffix(strings.Repeat("?, ", len(b.cols)), ", ") + ")"
	phs := make([]string, len(b.vals))
	args := make([]any, 0, len(b.vals)*len(b.cols))
	for i, v := range b.vals {
		phs[i] = rowPH
		args = append(args, v...)
	}
	stmt := fmt.Sprintf("INSERT INTO %s (%s) VALUES %s ON DUPLICATE KEY UPDATE %s",
		quoteMySQLTable(b.table), strings.Join(quoted, ", "), strings.Join(phs, ", "), strings.Join(updates, ", "))
	if err := q.execRows(ctx, int64(len(b.vals)), stmt, args...); err != nil {
		return fmt.Errorf("multi-row upsert on %s: %w", b.table, err)
	}
	b.vals = nil
	b.bytes = 0
	return nil
}

// deleteByKey: rows = số row nguồn câu DELETE phủ (1 cho DELETE; 0 cho DELETE khóa cũ của đổi PK).
func (w *MySQLWriter) deleteByKey(ctx context.Context, q *stmtQueue, t model.TableID, pkCols []string, key []model.Value, rows int64) error {
	conds := make([]string, len(pkCols))
	for i, c := range pkCols {
		conds[i] = quoteMySQL(c) + " = ?"
	}
	stmt := fmt.Sprintf("DELETE FROM %s WHERE %s", quoteMySQLTable(t), strings.Join(conds, " AND "))
	return q.execRows(ctx, rows, stmt, toArgs(key)...)
}

// applyTxnMySQL áp dụng mọi row của Txn. Với row image FULL (bắt buộc ở source MySQL,
// spec 02 §8), INSERT và UPDATE đều là upsert theo khóa chính, nên UPDATE của row
// chưa có ở target không bị mất im lặng. UPDATE đổi PK = DELETE khóa cũ + upsert khóa mới.
func (w *MySQLWriter) applyTxnMySQL(ctx context.Context, q *stmtQueue, txn *model.Txn, curp **mysqlUpsertBatch) error {
	cur := *curp
	defer func() { *curp = cur }()
	flush := func() error {
		if cur == nil {
			return nil
		}
		err := cur.flush(ctx, q)
		cur = nil
		return err
	}

	err := txn.ForEachRow(func(row *model.RowChange) error {
		q.handed++
		if w.pk.isKeyless(row.Table) {
			if err := flush(); err != nil {
				return err
			}
			return w.applyKeylessMySQL(ctx, q, row)
		}
		if w.nativeCascades {
			return w.applyNativeCascadeRow(ctx, q, row)
		}
		switch row.Op {
		case model.OpInsert, model.OpUpdate:
			// Upsert MySQL dựa trên mọi unique key của bảng; tên cột PK chỉ cần để
			// loại khỏi danh sách UPDATE (nếu đã đăng ký) và cho DELETE khi đổi PK.
			pkCols := w.pk.registered(row.Table)
			if len(row.Cols) == 0 {
				return fmt.Errorf("table %s: %s without column values", row.Table, row.Op)
			}
			if hasUnchanged(row) {
				return fmt.Errorf("table %s: partial row image is not supported on a MySQL target", row.Table)
			}
			if row.Op == model.OpUpdate && len(row.OldKey) > 0 && keysDiffer(row.OldKey, row.Key) {
				if err := flush(); err != nil {
					return err
				}
				delCols, err := w.pk.get(row.Table, len(row.OldKey))
				if err != nil {
					return err
				}
				if err := w.deleteByKey(ctx, q, row.Table, delCols, row.OldKey, 0); err != nil {
					return err
				}
			}
			names := make([]string, len(row.Cols))
			vals := make([]any, len(row.Cols))
			for i, c := range row.Cols {
				names[i] = c.Name
				vals[i] = c.Value
			}
			// Cắt khối theo số row VÀ theo byte payload (review N13): một row lớn hơn ngân sách vẫn đi
			// nguyên một mình (không bao giờ tách giữa row), nhưng phải vừa max_allowed_packet.
			rowBytes := argsBytes(vals)
			if err := checkRowPacket(q, row, rowBytes); err != nil {
				return err
			}
			if cur != nil && (cur.table != row.Table || !sameStringSlice(cur.cols, names) || len(cur.vals) >= 500 ||
				cur.bytes+rowBytes > q.limit()) {
				if err := flush(); err != nil {
					return err
				}
			}
			if cur == nil {
				cur = &mysqlUpsertBatch{w: w, table: row.Table, cols: names, pkCols: pkCols}
			}
			cur.vals = append(cur.vals, vals)
			cur.bytes += rowBytes
			return nil
		case model.OpDelete:
			if err := flush(); err != nil {
				return err
			}
			pkCols, err := w.pk.get(row.Table, len(row.Key))
			if err != nil {
				return err
			}
			return w.deleteByKey(ctx, q, row.Table, pkCols, row.Key, 1)
		default:
			return fmt.Errorf("table %s: unknown op %q", row.Table, row.Op)
		}
	})
	if err != nil {
		return err
	}
	return nil // phần upsert còn dở được gom tiếp với Txn kế trong batch
}

// An UPDATE of a referenced key must remain an UPDATE: DELETE+INSERT triggers
// ON DELETE rather than ON UPDATE. Plain INSERT also avoids updating an unrelated
// row through MySQL's ON DUPLICATE KEY semantics.
func (w *MySQLWriter) applyNativeCascadeRow(ctx context.Context, q *stmtQueue, row *model.RowChange) error {
	if row.Op == model.OpInsert {
		names, vals := colNamesVals(row.Cols, false)
		if len(names) == 0 {
			return fmt.Errorf("table %s: insert without column values", row.Table)
		}
		return q.execRows(ctx, 1, buildKeylessInsertMySQL(row.Table, names), vals...)
	}
	key := row.Key
	if row.Op == model.OpUpdate && len(row.OldKey) != 0 {
		key = row.OldKey
	}
	pk, err := w.pk.get(row.Table, len(key))
	if err != nil {
		return err
	}
	conds := make([]string, len(pk))
	for i, c := range pk {
		conds[i] = quoteMySQL(c) + " = ?"
	}
	table := quoteMySQLTable(row.Table)
	var stmt string
	var args []any
	switch row.Op {
	case model.OpDelete:
		stmt = "DELETE FROM " + table
	case model.OpUpdate:
		if len(row.Cols) == 0 || hasUnchanged(row) {
			return fmt.Errorf("table %s: native cascade update requires a full row image", row.Table)
		}
		set := make([]string, len(row.Cols))
		for i, col := range row.Cols {
			set[i] = quoteMySQL(col.Name) + " = ?"
			args = append(args, col.Value)
		}
		stmt = "UPDATE " + table + " SET " + strings.Join(set, ", ")
	default:
		return fmt.Errorf("table %s: unknown op %q", row.Table, row.Op)
	}
	stmt += " WHERE " + strings.Join(conds, " AND ")
	n, err := q.execAffected(ctx, stmt, append(args, toArgs(key)...)...)
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("table %s: %s matched %d rows during native cascade apply; verify the target at the saved checkpoint", row.Table, row.Op, n)
	}
	q.written++
	return nil
}

// checkRowPacket (review N13): row mà riêng nó đã vượt ngân sách lô vẫn đi nguyên một mình, nhưng
// nếu không thể vừa một gói max_allowed_packet thì từ chối rõ ràng — kèm bảng và khóa — thay vì để
// server cắt kết nối với lỗi khó hiểu. Chỉ áp khi pipelining (interpolateParams): câu lệnh đi dưới dạng
// văn bản nên cả row phải vừa một gói. Không pipelining, driver dùng prepared statement và tách giá trị
// lớn thành long data (mỗi giá trị riêng chịu max_allowed_packet); lỗi server (nếu có) trả nguyên.
func checkRowPacket(q *stmtQueue, row *model.RowChange, rowBytes int) error {
	if !q.on || q.maxPacket <= 0 || rowBytes < q.limit() {
		return nil
	}
	if int64(rowBytes)+stmtPacketSlack > q.maxPacket {
		return fmt.Errorf("table %s key %v: row payload ~%d bytes exceeds target max_allowed_packet %d; raise max_allowed_packet on the target",
			row.Table, row.Key, rowBytes, q.maxPacket)
	}
	return nil
}

// queueLimits trả ngân sách lô và max_allowed_packet cho hàng đợi câu lệnh. Khi pipelining,
// @@max_allowed_packet được đọc MỘT lần cho mỗi writer (giá trị toàn cục, đổi cần SET GLOBAL; phiên
// mới mới thấy) rồi lưu lại; không pipelining thì không truy vấn (review N13).
func (w *MySQLWriter) queueLimits(ctx context.Context, tx *sql.Tx) (int, int64, error) {
	if !w.pipelining {
		return stmtQueueMaxBytes, 0, nil
	}
	mp := w.maxPacket.Load()
	if mp == 0 {
		if err := tx.QueryRowContext(ctx, "SELECT @@max_allowed_packet").Scan(&mp); err != nil {
			return 0, 0, fmt.Errorf("read target max_allowed_packet: %w", err)
		}
		w.maxPacket.Store(mp)
	}
	return budgetFor(mp), mp, nil
}

func sameStringSlice(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// PGWriter được định nghĩa và triển khai tại internal/writer/pg.go (spec: 02 §6 COPY+MERGE, §8 TOAST).
