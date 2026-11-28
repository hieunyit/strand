package pipeline

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"sort"

	"strand/internal/config"
	"strand/internal/model"
)

// Bảng thêm lúc chạy (`snapshot add`) được ghi cả vào metadata ở target, cạnh checkpoint, không chỉ vào
// pipeline-state.json cục bộ: chuyển pipeline sang máy khác (DR) chỉ với YAML, hoặc mất/hỏng state cục bộ,
// trước đây làm các bảng này lặng lẽ rời pipeline dù bản sao và checkpoint ở target vẫn tính chúng
// (review enterprise). Bảng metadata mới, tạo IF NOT EXISTS: binary cũ bỏ qua nó.
const addedTablesTable = "_strand_added_table"

func ensureTargetAddedTables(ctx context.Context, db *sql.DB, engine model.Engine) error {
	q := `CREATE TABLE IF NOT EXISTS ` + addedTablesTable + ` (
		pipeline_id VARCHAR(64)  NOT NULL,
		table_name  VARCHAR(600) NOT NULL,
		PRIMARY KEY (pipeline_id, table_name)
	) ENGINE=InnoDB`
	if engine == model.EnginePG {
		q = `CREATE TABLE IF NOT EXISTS ` + addedTablesTable + ` (
		pipeline_id text NOT NULL,
		table_name  text NOT NULL,
		PRIMARY KEY (pipeline_id, table_name)
	)`
	}
	_, err := db.ExecContext(ctx, q)
	return err
}

// readTargetAddedTables trả các bảng đã thêm lúc chạy ghi ở target (nil khi bảng metadata chưa có).
func readTargetAddedTables(ctx context.Context, db *sql.DB, engine model.Engine, pipelineID string) ([]string, error) {
	var exists bool
	var err error
	if engine == model.EnginePG {
		err = db.QueryRowContext(ctx, `SELECT to_regclass('`+addedTablesTable+`') IS NOT NULL`).Scan(&exists)
	} else {
		var n int
		err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.tables
			WHERE table_schema = DATABASE() AND table_name = ?`, addedTablesTable).Scan(&n)
		exists = n > 0
	}
	if err != nil || !exists {
		return nil, err
	}
	q := `SELECT table_name FROM ` + addedTablesTable + ` WHERE pipeline_id = ?`
	if engine == model.EnginePG {
		q = `SELECT table_name FROM ` + addedTablesTable + ` WHERE pipeline_id = $1`
	}
	rows, err := db.QueryContext(ctx, q, pipelineID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		out = append(out, name)
	}
	sort.Strings(out)
	return out, rows.Err()
}

func recordTargetAddedTable(ctx context.Context, db *sql.DB, engine model.Engine, pipelineID, name string) error {
	q := `INSERT IGNORE INTO ` + addedTablesTable + ` (pipeline_id, table_name) VALUES (?, ?)`
	if engine == model.EnginePG {
		q = `INSERT INTO ` + addedTablesTable + ` (pipeline_id, table_name) VALUES ($1, $2) ON CONFLICT DO NOTHING`
	}
	_, err := db.ExecContext(ctx, q, pipelineID, name)
	return err
}

func dropTargetAddedTable(ctx context.Context, db *sql.DB, engine model.Engine, pipelineID, name string) error {
	q := `DELETE FROM ` + addedTablesTable + ` WHERE pipeline_id = ? AND table_name = ?`
	if engine == model.EnginePG {
		q = `DELETE FROM ` + addedTablesTable + ` WHERE pipeline_id = $1 AND table_name = $2`
	}
	_, err := db.ExecContext(ctx, q, pipelineID, name)
	return err
}

// EffectiveInclude: tables.include cộng các bảng đã thêm lúc chạy (snapshot add), lấy từ state cục bộ ở
// resources.spool.path VÀ metadata ở target — phạm vi mà pipeline thực sự chạy (tables.exclude vẫn thắng
// khi discover). doctor, validate và verify dùng cùng phạm vi này với runtime. State cục bộ hỏng là lỗi.
func EffectiveInclude(ctx context.Context, cfg *config.Config) ([]string, error) {
	added, err := VerificationAddedTables(cfg.Resources.Spool.Path, cfg.Name)
	if err != nil {
		return cfg.Tables.Include, fmt.Errorf("read tables added during sync: %w", err)
	}
	if onTarget, err := targetAddedTablesOf(ctx, cfg); err != nil {
		return cfg.Tables.Include, fmt.Errorf("read tables added during sync from the target: %w", err)
	} else {
		for _, t := range onTarget {
			if !slices.Contains(added, t) {
				added = append(added, t)
			}
		}
	}
	return append(slices.Clone(cfg.Tables.Include), added...), nil
}

func targetAddedTablesOf(ctx context.Context, cfg *config.Config) ([]string, error) {
	engine := engineOf(cfg.Target.Kind)
	if engine == "" || cfg.Target.DSN == "" {
		return nil, nil
	}
	driver := "mysql"
	if engine == model.EnginePG {
		driver = "pgx"
	}
	db, err := config.OpenSQL(driver, cfg.Target.DSN)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	return readTargetAddedTables(ctx, db, engine, cfg.Name)
}
