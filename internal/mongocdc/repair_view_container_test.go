package mongocdc

import (
	"context"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Repairing a view (or a system collection) wrote a durable re-copy record that could never complete:
// the pipeline stopped on it, and again after every restart. The request must be refused with nothing
// recorded and the pipeline left streaming.
func TestContainer_RepairOfViewIsRefusedWithoutRecord(t *testing.T) {
	p := newPair(t)
	ctx := context.Background()
	db := "repairview"
	seedDocs(t, p.srcC.Database(db), "orders", 50, 1, mixedID)
	cfg := p.cfg(t, "repairview", db)
	obs := NewObserver("repairview")
	cfg.Observer = obs
	r := start(cfg)
	for obs.Snapshot().Phase != PhaseStreaming {
		r.failIfExited(t)
		time.Sleep(50 * time.Millisecond)
	}
	// Created while streaming: a view in scope at start already stops the initial snapshot.
	if err := p.srcC.Database(db).CreateView(ctx, "orders_view", "orders", bson.A{}); err != nil {
		t.Fatal(err)
	}
	for _, coll := range []string{"orders_view", "system.views"} {
		if err := obs.RequestRecopy(ctx, coll); err == nil {
			t.Fatalf("re-copy of %s accepted", coll)
		}
		n, err := p.dstC.Database(stateDatabase).Collection(progressCollection).CountDocuments(ctx,
			bson.D{{Key: "_id", Value: progressID{Pipeline: "repairview", Collection: coll}}})
		if err != nil || n != 0 {
			t.Fatalf("re-copy record for %s: %d (err %v)", coll, n, err)
		}
	}
	time.Sleep(time.Second)
	r.failIfExited(t)
	if obs.Snapshot().Phase != PhaseStreaming {
		t.Fatalf("phase %s after refused repairs, want streaming", obs.Snapshot().Phase)
	}
	r.cancel()
	<-r.done
}
