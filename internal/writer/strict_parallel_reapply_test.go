package writer

// invariant: CP-5. Strict song song, batch ghi lại sau khi nhường lượt (đã có lượt, không chờ lượt nữa)
// vẫn phải được ghi nhận là đang ghi dữ liệu (BeginApply). Kịch bản: seq 2 ghi row r, nhường vì seq 1 ghi
// lâu, rollback; seq 3 (sau, cùng row r) ghi r rồi chờ lượt, giữ lock r; seq 1 commit; seq 2 đến lượt ghi
// lại, chờ lock r của seq 3. Nếu seq 2 không có trong applying, seq 3 không bao giờ nhường: seq 2 treo tới
// innodb_lock_wait_timeout. Kiểm thử không DB: driver/pgx.Tx giả mô phỏng row lock (chờ tới khi chủ lock
// commit/rollback, hoặc ctx hết hạn = lock wait timeout).

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"strand/internal/model"
)

// simRowLock: một row lock độc quyền; giữ tới khi chủ commit/rollback.
type simRowLock struct {
	mu    sync.Mutex
	owner any
	freed chan struct{}
}

func newSimRowLock() *simRowLock { return &simRowLock{freed: make(chan struct{})} }

func (l *simRowLock) lock(ctx context.Context, who any) error {
	for {
		l.mu.Lock()
		if l.owner == nil || l.owner == who {
			l.owner = who
			l.mu.Unlock()
			return nil
		}
		ch := l.freed
		l.mu.Unlock()
		select {
		case <-ctx.Done():
			return fmt.Errorf("Error 1205: Lock wait timeout exceeded: %w", ctx.Err())
		case <-ch:
		}
	}
}

func (l *simRowLock) unlock(who any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.owner == who {
		l.owner = nil
		close(l.freed)
		l.freed = make(chan struct{})
	}
}

// Driver MySQL giả: câu lệnh chạm bảng dữ liệu `t` xin row lock; mọi câu khác thành công (RowsAffected 1).
type lockMyDriver struct{ l *simRowLock }

func (d lockMyDriver) Open(string) (driver.Conn, error) { return &lockMyConn{l: d.l}, nil }

type lockMyConn struct{ l *simRowLock }

func (c *lockMyConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare unsupported")
}
func (c *lockMyConn) Close() error              { return nil }
func (c *lockMyConn) Begin() (driver.Tx, error) { return lockMyTx{c}, nil }
func (c *lockMyConn) ExecContext(ctx context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	if strings.Contains(q, "`t`") {
		if err := c.l.lock(ctx, c); err != nil {
			return nil, err
		}
	}
	return driver.RowsAffected(1), nil
}
func (c *lockMyConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &fakeMyRows{v: int64(64 << 20)}, nil
}

type lockMyTx struct{ c *lockMyConn }

func (t lockMyTx) Commit() error   { t.c.l.unlock(t.c); return nil }
func (t lockMyTx) Rollback() error { t.c.l.unlock(t.c); return nil }

// pgx.Tx giả: Exec chạm bảng "d"."t" xin row lock.
type lockPGTx struct {
	pgx.Tx
	l *simRowLock
}

func (x *lockPGTx) Exec(ctx context.Context, q string, _ ...any) (pgconn.CommandTag, error) {
	if strings.Contains(q, `"d"."t"`) {
		if err := x.l.lock(ctx, x); err != nil {
			return pgconn.CommandTag{}, err
		}
	}
	return pgconn.NewCommandTag("UPDATE 1"), nil
}
func (x *lockPGTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	return &lockPGBatch{ctx: ctx, tx: x, q: b.QueuedQueries}
}
func (x *lockPGTx) Commit(context.Context) error   { x.l.unlock(x); return nil }
func (x *lockPGTx) Rollback(context.Context) error { x.l.unlock(x); return nil }

type lockPGBatch struct {
	pgx.BatchResults
	ctx context.Context
	tx  *lockPGTx
	q   []*pgx.QueuedQuery
	err error
}

func (b *lockPGBatch) Exec() (pgconn.CommandTag, error) {
	if b.err != nil {
		return pgconn.CommandTag{}, b.err
	}
	q := b.q[0]
	b.q = b.q[1:]
	tag, err := b.tx.Exec(b.ctx, q.SQL, q.Arguments...)
	b.err = err
	return tag, err
}
func (b *lockPGBatch) Close() error { return b.err }

// runReapplyScenario chạy kịch bản trên với apply(seq, onApplied, global) của một writer.
func runReapplyScenario(t *testing.T, co *CommitOrderer, apply func(ctx context.Context, seq uint64, d DeltaRow) error) {
	t.Helper()
	// ctx = "innodb_lock_wait_timeout": ngắn để mã cũ trượt nhanh thay vì treo.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var mu sync.Mutex
	var order []uint64
	delta := func(seq uint64, applied chan struct{}) DeltaRow {
		var once sync.Once
		return DeltaRow{
			OnApplied: func() { once.Do(func() { close(applied) }) },
			Global: func() (string, error) {
				mu.Lock()
				defer mu.Unlock()
				order = append(order, seq)
				return fmt.Sprint(order), nil
			},
		}
	}
	waitFor := func(what string, cond func() bool) {
		t.Helper()
		for !cond() {
			if ctx.Err() != nil {
				t.Fatalf("timed out waiting for %s", what)
			}
			time.Sleep(time.Millisecond)
		}
	}

	co.BeginApply(1) // seq 1 (một worker khác) đang ghi, lâu
	errs := make(chan error, 2)
	applied2, applied3 := make(chan struct{}), make(chan struct{})
	start := time.Now()
	go func() { errs <- apply(ctx, 2, delta(2, applied2)) }()
	waitFor("seq 2 to yield to the slow seq 1", func() bool { return co.Yields() == 1 })
	co.EndApply(1) // seq 1 ghi xong, chưa commit: seq 3 sẽ chờ lượt mà không nhường
	go func() { errs <- apply(ctx, 3, delta(3, applied3)) }()
	select {
	case <-applied3: // seq 3 giữ lock row và chờ lượt
	case <-ctx.Done():
		t.Fatal("seq 3 never finished writing")
	}
	co.CommitDone(1) // seq 2 đến lượt, ghi lại; cần lock của seq 3
	for i := 0; i < 2; i++ {
		if err := <-errs; err != nil {
			t.Fatalf("after %v: %v (re-applying seq 2 stayed blocked behind seq 3 waiting for its turn)", time.Since(start), err)
		}
	}
	if fmt.Sprint(order) != "[2 3]" {
		t.Fatalf("commit order %v, want [2 3]", order)
	}
	if co.Yields() != 2 || co.NextCommit() != 4 {
		t.Fatalf("yields %d next commit %d; want seq 3 to yield once to the re-applying seq 2, next 4", co.Yields(), co.NextCommit())
	}
}

func TestStrictParallelReapplyAfterYieldMakesLaterBatchYield_MySQL(t *testing.T) {
	l := newSimRowLock()
	fakeMyDriverSeq.Lock()
	fakeMyDriverSeq.n++
	name := fmt.Sprintf("strand-lock-mysql-%d", fakeMyDriverSeq.n)
	fakeMyDriverSeq.Unlock()
	sql.Register(name, lockMyDriver{l})
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	co := NewCommitOrderer("strict", 1)
	co.SetParallel(20 * time.Millisecond)
	runReapplyScenario(t, co, func(ctx context.Context, seq uint64, d DeltaRow) error {
		w := NewMySQLWriter(db, "p", int(seq), 1)
		w.SetPrimaryKey(myT, []string{"id"})
		w.SetCommitOrderer(co)
		tx := &model.Txn{Rows: []model.RowChange{myRow(myT, model.OpUpdate, 1)}}
		tx.SetSeq(seq)
		return w.ApplyBatch(ctx, []*model.Txn{tx}, d)
	})
}

func TestStrictParallelReapplyAfterYieldMakesLaterBatchYield_PG(t *testing.T) {
	l := newSimRowLock()
	co := NewCommitOrderer("strict", 1)
	co.SetParallel(20 * time.Millisecond)
	runReapplyScenario(t, co, func(ctx context.Context, seq uint64, d DeltaRow) error {
		w := NewPGWriter(nil, "p", int(seq), 1)
		w.SetPrimaryKey(myT, []string{"id"})
		w.SetCommitOrderer(co)
		w.ordered = map[model.TableID]bool{myT: false} // bảng không có ràng buộc unique phụ
		w.SetTxBeginner(func(context.Context) (pgx.Tx, error) { return &lockPGTx{l: l}, nil })
		tx := &model.Txn{Rows: []model.RowChange{myRow(myT, model.OpUpdate, 1)}}
		tx.SetSeq(seq)
		return w.ApplyBatch(ctx, []*model.Txn{tx}, d)
	})
}
