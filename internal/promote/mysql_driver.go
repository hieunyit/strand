package promote

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"strand/internal/checkpoint"
	"strand/internal/model"
	"strand/internal/mysqlver"
)

// MySQLSourceDriver thực thi các thao tác trên MySQL source.
type MySQLSourceDriver struct {
	db        *sql.DB
	reachable bool

	// Fence FTWRL cho nguồn không có super_read_only (xem mysql_fence.go).
	fenceTimeout time.Duration
	appUsers     []string
	logger       *slog.Logger
	hold         *ftwrlHold
	rename       map[string]string
}

// NewMySQLSourceDriver khởi tạo MySQLSourceDriver.
func NewMySQLSourceDriver(db *sql.DB) *MySQLSourceDriver {
	return &MySQLSourceDriver{db: db, reachable: true}
}

// SetReachable cho phép giả lập ngắt kết nối source khi test.
func (d *MySQLSourceDriver) SetReachable(r bool) {
	d.reachable = r
}

// Fence chặn ghi trên MySQL source bằng super_read_only = ON.
func (d *MySQLSourceDriver) Fence(ctx context.Context) error {
	if !d.reachable || d.db == nil {
		return fmt.Errorf("source db unreachable")
	}
	// super_read_only có từ 5.7.8; bản cũ hơn dùng read_only + FLUSH TABLES WITH READ LOCK (fenceFTWRL).
	if ver, err := mysqlver.Cached(ctx, d.db); err == nil {
		if err := mysqlver.CheckSupported(ver); err != nil {
			return err
		}
		if ChooseFenceMode(ver) == FenceFTWRL {
			return d.fenceFTWRL(ctx)
		}
	}
	_, err := d.db.ExecContext(ctx, "SET GLOBAL super_read_only = ON;")
	return err
}

// UsesFTWRL: the source has no super_read_only, so Fence uses read_only + FLUSH TABLES WITH READ LOCK and
// read_only no longer blocks SUPER users once promote exits. An unknown version counts as FTWRL (the
// warning it triggers is the safe side).
func (d *MySQLSourceDriver) UsesFTWRL(ctx context.Context) bool {
	if d.db == nil {
		return true
	}
	ver, err := mysqlver.Cached(ctx, d.db)
	return err != nil || ChooseFenceMode(ver) == FenceFTWRL
}

// IsReachable kiểm tra kết nối tới source.
func (d *MySQLSourceDriver) IsReachable(ctx context.Context) bool {
	if !d.reachable || d.db == nil {
		return false
	}
	return d.db.PingContext(ctx) == nil
}

// ReadSequenceLastValue: MySQL không có sequence (AUTO_INCREMENT gắn với bảng), nên không có giá trị
// nào để đọc cho một sequence của target PG. Trước đây hàm dựng "SELECT COALESCE(MAX(x), 0) FROM x" với
// cùng một tên cho cột và bảng — SQL sai, khiến mọi sequence độc lập làm promote MySQL→PG dừng exit 10.
// Promoter nhận ra source này qua HasSequences và lấy giá trị từ target (SequenceInfo.Feeds).
func (d *MySQLSourceDriver) ReadSequenceLastValue(ctx context.Context, seqName string) (int64, error) {
	return 0, fmt.Errorf("MySQL source has no sequence %q: values of independent target sequences are derived from the target columns they feed", seqName)
}

// HasSequences luôn false: xem SequencelessSource.
func (d *MySQLSourceDriver) HasSequences() bool { return false }

// MySQLTargetDriver thực thi các thao tác trên MySQL target.
type MySQLTargetDriver struct {
	db *sql.DB

	// Kiểm tra bước 3 (apply nốt log): source đã fence, pipeline trên target.
	source          *sql.DB
	pipelineID      string
	catchUpTimeout  time.Duration
	catchUpInterval time.Duration
	logger          *slog.Logger
}

// WithPipeline gán pipelineID để đọc được checkpoint của pipeline ngay cả khi không cấu hình source.
func (d *MySQLTargetDriver) WithPipeline(id string) *MySQLTargetDriver {
	d.pipelineID = id
	return d
}

// WithCatchUpCheck cấu hình cách bước 3 xác minh target đã apply hết log của source.
func (d *MySQLTargetDriver) WithCatchUpCheck(source *sql.DB, pipelineID string, timeout time.Duration, logger *slog.Logger) *MySQLTargetDriver {
	d.source = source
	d.pipelineID = pipelineID
	d.catchUpTimeout = timeout
	d.catchUpInterval = 500 * time.Millisecond
	if logger == nil {
		logger = slog.Default()
	}
	d.logger = logger
	return d
}

// MissingFromApplied trả về các GTID đã executed trên source nhưng chưa có trong tập đã apply
// của target ("" nghĩa là target đã theo kịp).
func MissingFromApplied(sourceExecuted string, applied checkpoint.AppliedSet) (string, error) {
	if _, isPos := applied.(*checkpoint.MySQLPosAppliedSet); isPos {
		return "", fmt.Errorf("GTID comparison does not apply in binlog position mode (source MySQL without GTID): use the binlog position comparison")
	}
	src, err := checkpoint.ParseMySQLGTIDSet(sourceExecuted)
	if err != nil {
		return "", fmt.Errorf("parse source gtid_executed: %w", err)
	}
	if my, ok := applied.(*checkpoint.MySQLAppliedSet); ok {
		src.Subtract(my)
	} else if applied != nil {
		return "", fmt.Errorf("applied set is not a MySQL GTID set")
	}
	return src.String(), nil
}

// NewMySQLTargetDriver khởi tạo MySQLTargetDriver.
func NewMySQLTargetDriver(db *sql.DB) *MySQLTargetDriver {
	return &MySQLTargetDriver{db: db}
}

// HoldReadOnly (bước 2) chặn ghi của ứng dụng nhưng để Strand vẫn apply được ở bước 3:
// read_only=ON, super_read_only=OFF. User của Strand có CONNECTION_ADMIN nên ghi được;
// super_read_only=ON sẽ chặn cả Strand (design §6.5 rev 90, 03 §2; quyết định P1-17 câu 1).
func (d *MySQLTargetDriver) HoldReadOnly(ctx context.Context) error {
	if _, err := d.db.ExecContext(ctx, "SET GLOBAL super_read_only = OFF"); err != nil {
		return err
	}
	_, err := d.db.ExecContext(ctx, "SET GLOBAL read_only = ON")
	return err
}

// IsReadOnly kiểm tra xem target có đang ở chế độ read-only hay không.
func (d *MySQLTargetDriver) IsReadOnly(ctx context.Context) (bool, error) {
	var val int
	err := d.db.QueryRowContext(ctx, "SELECT @@GLOBAL.read_only").Scan(&val)
	if err != nil {
		return false, err
	}
	return val == 1, nil
}

// ApplyRemaining (bước 3) chờ đến khi mọi GTID đã executed trên source (đã fence) nằm trong
// tập đã apply của pipeline trên target. Không xác minh được thì trả lỗi, để promote
// không bao giờ mở ghi khi target còn thiếu dữ liệu (PR-1).
func (d *MySQLTargetDriver) ApplyRemaining(ctx context.Context) error {
	if d.pipelineID == "" || d.db == nil {
		return fmt.Errorf("apply remaining: cannot verify the target caught up (no target connection / pipeline id configured)")
	}
	if d.source == nil {
		return fmt.Errorf("apply remaining: %w (no source connection configured)", errCatchUpSourceUnavailable)
	}
	if err := d.source.PingContext(ctx); err != nil {
		return fmt.Errorf("apply remaining: %w: %w", errCatchUpSourceUnavailable, err)
	}
	// Chế độ vị trí binlog (nguồn không GTID): so với vị trí binlog đọc sau fence.
	if applied, err := checkpoint.LoadAppliedSnapshotMySQL(ctx, d.db, d.pipelineID, model.EngineMySQL); err == nil {
		if ps, ok := applied.(*checkpoint.MySQLPosAppliedSet); ok {
			return d.applyRemainingPos(ctx, ps)
		}
	}
	var executed string
	if err := d.source.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&executed); err != nil {
		return fmt.Errorf("apply remaining: read source gtid_executed: %w", err)
	}
	if err := requireSourceGTIDs(ctx, d.source, executed); err != nil {
		return err
	}
	deadline := time.Now().Add(d.catchUpTimeout)
	for {
		applied, err := checkpoint.LoadAppliedSnapshotMySQL(ctx, d.db, d.pipelineID, model.EngineMySQL)
		if err != nil {
			return fmt.Errorf("apply remaining: load target applied set: %w", err)
		}
		missing, err := MissingFromApplied(executed, applied)
		if err != nil {
			return err
		}
		if missing == "" {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("apply remaining: target still missing %s after %s", missing, d.catchUpTimeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(d.catchUpInterval):
		}
	}
}

// quoteMySQLIdent bao bọc định danh MySQL (cột, bảng, schema) trong dấu backtick.
// Catalog names are raw identifiers: whitespace and boundary backticks are data.
func quoteMySQLIdent(s string) string {
	return "`" + strings.ReplaceAll(s, "`", "``") + "`"
}

// quoteMySQLQualified quotes raw catalog names in the schema.table representation
// used by SequenceInfo. Components are identifiers, not preformatted SQL.
func quoteMySQLQualified(name string) string {
	if schema, table, ok := strings.Cut(name, "."); ok {
		return quoteMySQLIdent(schema) + "." + quoteMySQLIdent(table)
	}
	return quoteMySQLIdent(name)
}

// FindColumnMax tìm giá trị MAX của cột trong bảng target.
func (d *MySQLTargetDriver) FindColumnMax(ctx context.Context, table, column string) (int64, error) {
	var maxVal sql.NullInt64
	q := fmt.Sprintf("SELECT MAX(%s) FROM %s;", quoteMySQLIdent(column), quoteMySQLQualified(table))
	err := d.db.QueryRowContext(ctx, q).Scan(&maxVal)
	if err != nil {
		return 0, err
	}
	if !maxVal.Valid {
		return 0, nil
	}
	return maxVal.Int64, nil
}

// Setval cập nhật AUTO_INCREMENT cho bảng.
func (d *MySQLTargetDriver) Setval(ctx context.Context, seq SequenceInfo, val int64) error {
	var targetTable string
	if seq.Schema != "" {
		targetTable = quoteMySQLIdent(seq.Schema) + "." + quoteMySQLIdent(seq.Table)
	} else {
		targetTable = quoteMySQLQualified(seq.Table)
	}
	q := fmt.Sprintf("ALTER TABLE %s AUTO_INCREMENT = %d;", targetTable, val)
	_, err := d.db.ExecContext(ctx, q)
	return err
}

// OpenWrites (bước 5) mở quyền ghi cho ứng dụng: tắt cả super_read_only lẫn read_only.
func (d *MySQLTargetDriver) OpenWrites(ctx context.Context) error {
	if _, err := d.db.ExecContext(ctx, "SET GLOBAL super_read_only = OFF"); err != nil {
		return err
	}
	_, err := d.db.ExecContext(ctx, "SET GLOBAL read_only = OFF")
	return err
}

// FailoverSummary đọc tập GTID đã apply và thời điểm cập nhật checkpoint trên target để báo cho
// người vận hành biết mức mất dữ liệu phải chấp nhận khi dừng ở exit 10 (quyết định P1-17, câu 3).
func (d *MySQLTargetDriver) FailoverSummary(ctx context.Context) (string, error) {
	if d.db == nil || d.pipelineID == "" {
		return "", fmt.Errorf("target db or pipeline id not configured")
	}
	applied, err := checkpoint.LoadAppliedSnapshotMySQL(ctx, d.db, d.pipelineID, model.EngineMySQL)
	if err != nil {
		return "", fmt.Errorf("load applied snapshot: %w", err)
	}
	var rawUpdated any
	if err := d.db.QueryRowContext(ctx, "SELECT updated_at FROM _strand_checkpoint WHERE pipeline_id = ?", d.pipelineID).Scan(&rawUpdated); err != nil {
		return "", fmt.Errorf("read checkpoint updated_at: %w", err)
	}
	updatedAt, err := parseCheckpointTime(rawUpdated)
	if err != nil {
		return "", fmt.Errorf("parse checkpoint updated_at: %w", err)
	}
	ageSec := int64(time.Since(updatedAt).Seconds())
	if ageSec < 0 {
		ageSec = 0
	}
	return fmt.Sprintf(
		"target applied up to %s (checkpoint updated %s, %ds ago); transactions committed on the old source after this are LOST if you continue",
		appliedString(applied),
		updatedAt.UTC().Format(time.RFC3339),
		ageSec,
	), nil
}

func parseCheckpointTime(raw any) (time.Time, error) {
	switch v := raw.(type) {
	case time.Time:
		return v, nil
	case []byte:
		return parseCheckpointTimeString(string(v))
	case string:
		return parseCheckpointTimeString(v)
	default:
		return time.Time{}, fmt.Errorf("unsupported updated_at type %T", raw)
	}
}

func parseCheckpointTimeString(s string) (time.Time, error) {
	for _, layout := range []string{"2006-01-02 15:04:05.999999", time.RFC3339Nano} {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot parse timestamp %q", s)
}

func appliedString(a checkpoint.AppliedSet) string {
	if s, ok := a.(fmt.Stringer); ok {
		return s.String()
	}
	return fmt.Sprintf("%v", a)
}

// requireSourceGTIDs: the GTID comparison of step 3 proves nothing on a source that does not assign GTIDs
// (gtid_mode OFF or a permissive mode): its gtid_executed is empty or misses the anonymous transactions,
// so "nothing missing" would pass with data still unapplied. A binlog-position pipeline is compared by
// position instead, but only once it has written a checkpoint; before that it lands here.
func requireSourceGTIDs(ctx context.Context, src *sql.DB, executed string) error {
	var mode string
	err := src.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_mode").Scan(&mode)
	switch {
	case err == nil && !strings.EqualFold(mode, "ON"):
		return fmt.Errorf("apply remaining: the source has gtid_mode=%s and the pipeline has no binlog position checkpoint yet: "+
			"cannot prove the target caught up. Wait until the pipeline has copied its tables and applied a change, then re-run promote", mode)
	case err != nil && strings.TrimSpace(executed) == "":
		return fmt.Errorf("apply remaining: the source reports no executed GTIDs and gtid_mode cannot be read (%v): cannot prove the target caught up", err)
	}
	return nil
}
