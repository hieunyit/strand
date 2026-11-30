package writer

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// MySQL: every data statement of the batch queue is counted with its estimated size, batched
// (pipelining) or sent one by one, and so is a keyless statement run on its own (execAffected).
func TestStmtQueueCountsStatementsAndBytes(t *testing.T) {
	ctx := context.Background()
	for _, on := range []bool{true, false} {
		q, _ := fakeQueue(on, 0, 0)
		if err := q.execRows(ctx, 2, "INSERT INTO t VALUES (?), (?)", "abc", int64(1)); err != nil {
			t.Fatal(err)
		}
		if err := q.exec(ctx, "DELETE FROM t WHERE id = ?", []byte("xyz")); err != nil {
			t.Fatal(err)
		}
		if _, err := q.execAffected(ctx, "DELETE FROM k WHERE a = ? LIMIT 1", "q"); err != nil {
			t.Fatal(err)
		}
		if err := q.flush(ctx); err != nil {
			t.Fatal(err)
		}
		want := int64(len("INSERT INTO t VALUES (?), (?)") + argsBytes([]any{"abc", int64(1)}) +
			len("DELETE FROM t WHERE id = ?") + argsBytes([]any{[]byte("xyz")}) +
			len("DELETE FROM k WHERE a = ? LIMIT 1") + argsBytes([]any{"q"}))
		if q.stmts != 3 || q.payload != want {
			t.Errorf("pipelining=%v: %d statements, %d bytes; want 3, %d", on, q.stmts, q.payload, want)
		}
	}
}

// fakePGTx: pgx.Tx whose statement methods succeed without a server (the other methods are not used).
type fakePGTx struct {
	pgx.Tx
	copied int
}

func (f *fakePGTx) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.NewCommandTag("UPDATE 1"), nil
}
func (f *fakePGTx) Query(context.Context, string, ...any) (pgx.Rows, error) { return nil, nil }
func (f *fakePGTx) QueryRow(context.Context, string, ...any) pgx.Row        { return nil }
func (f *fakePGTx) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults  { return nil }
func (f *fakePGTx) CopyFrom(_ context.Context, _ pgx.Identifier, _ []string, src pgx.CopyFromSource) (int64, error) {
	for src.Next() {
		if _, err := src.Values(); err != nil {
			return 0, err
		}
		f.copied++
	}
	return int64(f.copied), nil
}

// PostgreSQL: the counting transaction sees every statement of the applier — Exec, Query, QueryRow,
// each statement of a pipelined batch, and a COPY (one statement, the size of its rows).
func TestCountingTxCountsEveryStatement(t *testing.T) {
	ctx := context.Background()
	var n txCount
	fake := &fakePGTx{}
	var tx pgx.Tx = countingTx{Tx: fake, n: &n}
	tx.Exec(ctx, "UPDATE a SET v = $1", "abcd")
	tx.Query(ctx, "SELECT 1")
	tx.QueryRow(ctx, "SELECT 2 WHERE x = $1", int64(5))
	b := &pgx.Batch{}
	b.Queue("DELETE FROM a WHERE id = $1", int64(1))
	b.Queue("DELETE FROM a WHERE id = $1", int64(2))
	tx.SendBatch(ctx, b)
	rows := [][]any{{int64(1), "hello"}, {int64(2), []byte("worldwide")}}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"pg_temp", "t"}, []string{"id", "v"}, pgx.CopyFromRows(rows)); err != nil {
		t.Fatal(err)
	}
	if fake.copied != 2 {
		t.Fatalf("COPY rows reached the server: %d", fake.copied)
	}
	want := int64(len("UPDATE a SET v = $1") + argsBytes([]any{"abcd"}) + len("SELECT 1") +
		len("SELECT 2 WHERE x = $1") + argsBytes([]any{int64(5)}) +
		2*len("DELETE FROM a WHERE id = $1") + 2*argsBytes([]any{int64(1)}) +
		argsBytes(rows[0]) + argsBytes(rows[1]))
	if n.stmts != 6 || n.bytes != want {
		t.Errorf("%d statements, %d bytes; want 6, %d", n.stmts, n.bytes, want)
	}
}
