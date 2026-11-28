package pipeline

import (
	"context"
	"testing"
	"time"

	"golang.org/x/sync/semaphore"

	"strand/internal/model"
)

// Review OOM: hàng đợi trước router có trần byte, không chỉ trần số Txn (kênh 128 Txn, mỗi Txn tới 64 MiB).
func TestSendToRouterBoundsQueuedBytes(t *testing.T) {
	p := &Pipeline{preRoute: semaphore.NewWeighted(preRouteBytes)}
	ch := make(chan *model.Txn, 128)
	send := func(b int64) bool {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		return p.sendToRouter(ctx, ch, &model.Txn{Bytes: b})
	}
	for i := 0; i < 4; i++ {
		if !send(preRouteBytes / 4) {
			t.Fatalf("txn %d of %d MiB refused under the %d MiB limit", i, preRouteBytes>>22, preRouteBytes>>20)
		}
	}
	if send(preRouteBytes / 4) {
		t.Fatalf("a fifth txn was queued: %d MiB waiting for the router", 5*(preRouteBytes>>22))
	}
	// Router lấy một Txn: chỗ được trả lại.
	got := <-ch
	p.preRoute.Release(preRouteCharge(got))
	if !send(preRouteBytes / 4) {
		t.Fatal("no room after the router took a txn")
	}
	// Txn lớn hơn trần vẫn đi một mình khi hàng đợi trống.
	for len(ch) > 0 {
		p.preRoute.Release(preRouteCharge(<-ch))
	}
	if !send(4 * preRouteBytes) {
		t.Fatal("an oversized txn cannot pass an empty queue")
	}
}
