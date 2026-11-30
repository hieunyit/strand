// Package pg cung cấp bộ đọc PostgreSQL logical replication (pgoutput) theo spec/02-specs.md §3, §8.
package pg

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"strand/internal/exitcode"
)

// Config chứa cấu hình kết nối và replication của PostgreSQL Reader.
// spec: 02 §3, §8
type Config struct {
	DSN            string
	Slot           string
	Publication    string
	CreateSlot     bool
	Failover       bool /* PG17+ */
	ExportSnapshot bool // tạo slot với SNAPSHOT 'export' và giữ kết nối replication mở tới ReleaseSnapshot/Close; mặc định false = SNAPSHOT 'nothing'
	// ExportOnCreate: như ExportSnapshot nhưng chỉ khi slot được tạo trong New (slot có sẵn thì không
	// lỗi, SnapshotName() rỗng). Pipeline dùng snapshot này làm mốc visibility khi bootstrap logic.
	ExportOnCreate bool
	StatusInterval time.Duration // chu kỳ gửi StandbyStatusUpdate, mặc định 10s
	BufferSize     int           // dung lượng kênh Event, mặc định 1024
	// SpillDir / MaxBufferedBytes (review R08): phần thân Txn streaming / two-phase chờ kết cục được giữ
	// trong RAM tới tổng MaxBufferedBytes (mặc định 64 MiB) cho mọi Txn đang treo; vượt thì Txn lớn nhất
	// được đổ ra file tạm trong SpillDir (mặc định thư mục tạm của hệ thống).
	SpillDir         string
	MaxBufferedBytes int64
	// MaxQueuedBytes > 0: trần byte (ước lượng giá trị row) của event đã phát mà consumer chưa Release.
	// Kênh chỉ giới hạn theo số event (BufferSize), nên với row lớn (bytea/text) hàng nghìn event giữ
	// hàng GB khi phía sau chậm. Consumer PHẢI gọi Event.Release (assemble.Process làm việc này);
	// 0 = không giới hạn.
	MaxQueuedBytes int64

	ownSpillDir bool // SpillDir do bên gọi chỉ định (riêng của reader này): được dọn file cũ khi Start

	// TableSchema trả về metadata cột của bảng pipeline đang có để so với RelationMessage (P3-01b).
	TableSchema func(schema, table string) ([]ColumnMeta, bool)
	// OnReceive (tùy chọn): gọi cho mỗi CopyData nhận trên kết nối replication: events = 1 với
	// XLogData mang dữ liệu (0 với keepalive), bytes = kích thước message (metric
	// strand_source_events_total / strand_source_read_bytes_total).
	OnReceive func(events, bytes int)
}

// ColumnMeta mô tả một cột trong metadata bảng nguồn PG (tên, OID kiểu, typmod, cờ replica identity).
type ColumnMeta struct {
	Name         string
	DataType     uint32
	TypeModifier int32
	Flags        uint8
}

// slotNameRe theo quy tắc tên slot của PostgreSQL (ReplicationSlotValidateName).
var slotNameRe = regexp.MustCompile(`^[a-z0-9_]{1,63}$`)

// validate kiểm tra và chuẩn hóa cấu hình Config.
func (c *Config) validate() error {
	if c.DSN == "" {
		return exitcode.New(
			exitcode.ErrBinlogConfigInvalid,
			exitcode.Rejected,
			"PostgreSQL DSN is required",
			nil,
		)
	}
	if c.Slot == "" {
		return exitcode.New(
			exitcode.ErrBinlogConfigInvalid,
			exitcode.Rejected,
			"PostgreSQL replication slot name is required",
			nil,
		)
	}
	if !slotNameRe.MatchString(c.Slot) {
		return exitcode.New(
			exitcode.ErrBinlogConfigInvalid,
			exitcode.Rejected,
			fmt.Sprintf("tên replication slot %q không hợp lệ (chỉ a-z, 0-9, _; tối đa 63 ký tự)", c.Slot),
			nil,
		)
	}
	// Publication chỉ cần khi stream (Start). Reader dùng riêng để tạo slot + export snapshot
	// (strand export) được phép bỏ trống; Start sẽ từ chối nếu Publication rỗng.
	if c.Publication == "" && !(c.ExportSnapshot && c.CreateSlot) {
		return exitcode.New(
			exitcode.ErrBinlogConfigInvalid,
			exitcode.Rejected,
			"PostgreSQL publication name is required",
			nil,
		)
	}
	if c.StatusInterval <= 0 {
		c.StatusInterval = 10 * time.Second
	}
	if c.BufferSize <= 0 {
		c.BufferSize = 1024
	}
	if c.SpillDir == "" {
		c.SpillDir = filepath.Join(os.TempDir(), "strand-pg-reader")
	} else {
		c.ownSpillDir = true
	}
	if c.MaxBufferedBytes <= 0 {
		c.MaxBufferedBytes = 64 << 20
	}
	return nil
}

func (c Config) String() string {
	return fmt.Sprintf("pg.Config{Slot:%s, Publication:%s, CreateSlot:%v, Failover:%v, ExportSnapshot:%v, StatusInterval:%v}",
		c.Slot, c.Publication, c.CreateSlot, c.Failover, c.ExportSnapshot, c.StatusInterval)
}
