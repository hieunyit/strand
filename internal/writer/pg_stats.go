package writer

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// txCount: câu lệnh và byte ước lượng (SQL + tham số, giá trị COPY) mà pgApplier gửi trong một
// transaction batch (ApplyStats.Statements/Bytes).
type txCount struct{ stmts, bytes int64 }

func (c *txCount) add(query string, args []any) {
	c.stmts++
	c.bytes += int64(len(query) + argsBytes(args))
}

// countingTx bọc pgx.Tx để đếm mọi câu lệnh pgApplier chạy, không phải sửa từng chỗ gọi.
type countingTx struct {
	pgx.Tx
	n *txCount
}

func (t countingTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	t.n.add(sql, args)
	return t.Tx.Exec(ctx, sql, args...)
}

func (t countingTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	t.n.add(sql, args)
	return t.Tx.Query(ctx, sql, args...)
}

func (t countingTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	t.n.add(sql, args)
	return t.Tx.QueryRow(ctx, sql, args...)
}

func (t countingTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	for _, q := range b.QueuedQueries {
		t.n.add(q.SQL, q.Arguments)
	}
	return t.Tx.SendBatch(ctx, b)
}

func (t countingTx) CopyFrom(ctx context.Context, table pgx.Identifier, cols []string, src pgx.CopyFromSource) (int64, error) {
	t.n.stmts++
	return t.Tx.CopyFrom(ctx, table, cols, countingSource{CopyFromSource: src, n: t.n})
}

// countingSource cộng kích thước ước lượng của từng row COPY.
type countingSource struct {
	pgx.CopyFromSource
	n *txCount
}

func (s countingSource) Values() ([]any, error) {
	v, err := s.CopyFromSource.Values()
	if err == nil {
		s.n.bytes += int64(argsBytes(v))
	}
	return v, err
}
