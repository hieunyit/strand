package sched

import (
	"context"
	"errors"
	"testing"
	"time"
)

// Review OOM: target kẹt (không writer nào Done) và Txn độc lập trong RAM. Trước đây Txn vừa nhận đã sẵn
// sàng ngay nên ra khỏi trần MaxPendingBytes; Admit nhận tới 2.048 Txn (readyCh + overflow) bất kể kích
// thước: Txn 1 MiB → 2 GiB với trần 512 MiB. Giờ mọi Txn đã nhận mà chưa Done tính vào trần.
func TestAdmitChargesReadyTxnsUntilDone(t *testing.T) {
	for _, serial := range []bool{false, true} {
		cfg := DefaultConfig()
		cfg.Serial = serial
		cfg.MaxPendingBytes = 64 << 20
		s := NewScheduler(cfg)
		admit := func(pk int64) error {
			tx := regTxn("t", pk)
			tx.Bytes = 1 << 20
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			return s.Admit(ctx, tx)
		}
		n := 0
		for ; n < 4096; n++ {
			if err := admit(int64(n + 1)); err != nil {
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("serial=%v: admit %d: %v", serial, n, err)
				}
				break
			}
		}
		if n > 64 {
			t.Fatalf("serial=%v: %d txns of 1 MiB admitted while none is done (budget %d MiB)", serial, n, cfg.MaxPendingBytes>>20)
		}
		if got := s.PendingBytes(); got != int64(n)<<20 {
			t.Fatalf("serial=%v: PendingBytes = %d, want %d", serial, got, int64(n)<<20)
		}
		// Một Txn xong: nhận tiếp được.
		first := <-s.Ready()
		s.Done(first.Seq(), nil)
		if err := admit(int64(n + 1)); err != nil {
			t.Fatalf("serial=%v: admit after a txn is done: %v", serial, err)
		}
	}
}

// Txn lớn hơn trần vẫn được nhận khi không còn Txn nào chưa Done (không tự khóa chết).
func TestAdmitTakesAnOversizedTxnWhenIdle(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxPendingBytes = 1 << 20
	s := NewScheduler(cfg)
	big := regTxn("t", 1)
	big.Bytes = 8 << 20
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Admit(ctx, big); err != nil {
		t.Fatalf("oversized txn on an idle scheduler: %v", err)
	}
	s.Done((<-s.Ready()).Seq(), nil)
	if s.PendingBytes() != 0 {
		t.Fatalf("PendingBytes = %d after every txn is done", s.PendingBytes())
	}
}
