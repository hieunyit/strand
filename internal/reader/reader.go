// Package reader định nghĩa interface chung cho các engine đọc dữ liệu (MySQL binlog, PG logical, archive) theo spec/02-specs.md §3.
package reader

import (
	"context"
	"time"

	"strand/internal/checkpoint"
	"strand/internal/model"
)

// EventType phân loại sự kiện nhận được từ stream CDC.
type EventType string

const (
	EventGTID     EventType = "gtid"
	EventQuery    EventType = "query"
	EventTableMap EventType = "table_map"
	EventRows     EventType = "rows"
	EventXID      EventType = "xid"
	EventRotate   EventType = "rotate"
	EventError    EventType = "error"
)

// Event biểu diễn một sự kiện thô nhận được từ binlog trước khi qua Txn Assembler.
type Event struct {
	Type      EventType `json:"type"`
	Pos       model.Pos `json:"pos"`
	Timestamp time.Time `json:"timestamp"`

	GTID    string `json:"gtid,omitempty"`
	Query   string `json:"query,omitempty"`
	Schema  string `json:"schema,omitempty"`
	Table   string `json:"table,omitempty"`
	TableID uint64 `json:"table_id,omitempty"`
	// Columns/PKColumns lấy từ TABLE_MAP khi binlog_row_metadata=FULL.
	Columns   []string `json:"columns,omitempty"`
	PKColumns []string `json:"pk_columns,omitempty"`
	KeyMode   string   `json:"key_mode,omitempty"` // verified MySQL row identity: pk or unique
	// SchemaChanged báo TABLE_MAP mang schema khác với metadata hiện hành (Relation của PG, P3-01b).
	SchemaChanged bool `json:"schema_changed,omitempty"`
	// PartialRowImage marks missing values that a keyless change needs. A PG
	// unchanged TOAST value in the after-image is allowed when its old value is present.
	PartialRowImage bool     `json:"partial_row_image,omitempty"`
	Op              model.Op `json:"op,omitempty"`
	Rows            [][]any  `json:"rows,omitempty"`
	XID             uint64   `json:"xid,omitempty"`
	Err             error    `json:"error,omitempty"`
	// BinlogFile/BinlogPos: vị trí bắt đầu của event GTID trong file binlog của source (MySQL; rỗng nếu
	// không biết). Dùng để kiểm schema tại vị trí CREATE TABLE mà không phải quét binlog từ đầu file.
	BinlogFile string `json:"binlog_file,omitempty"`
	BinlogPos  uint64 `json:"binlog_pos,omitempty"`
	// Release (có thể nil): consumer gọi đúng một lần khi đã xử lý xong event, để reader có trần byte
	// (MySQL Config.MaxBufferedBytes, PG Config.MaxQueuedBytes) trả lại phần của event.
	Release func() `json:"-"`
}

// RowBytes ước lượng RAM giữ bởi các row của một event (giá trị chuỗi/byte + phần cố định mỗi giá trị).
func RowBytes(rows [][]any) int64 {
	n := int64(64)
	for _, row := range rows {
		n += 24
		for _, v := range row {
			n += 16
			switch v := v.(type) {
			case string:
				n += int64(len(v))
			case []byte:
				n += int64(len(v))
			}
		}
	}
	return n
}

// Reader là hợp đồng giữa tầng Reader và Txn Assembler theo spec/02 §3.
// spec: 02 §3
type Reader interface {
	Start(ctx context.Context, from checkpoint.AppliedSet) (<-chan Event, error)
	Position() model.Pos
	Close() error
}
