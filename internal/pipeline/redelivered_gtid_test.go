package pipeline

import (
	"context"
	"testing"
	"time"

	"strand/internal/checkpoint"
	"strand/internal/model"
)

// go-mysql reconnects on its own after a read error and resyncs from a GTID set that lacks the last
// transaction it delivered (it adds a GTID only when the next GTID event arrives). A connection dropped right
// after a transaction's XID therefore delivers that transaction again. The router only skipped transactions
// applied before this run, so the second copy was applied too: a keyless table got the row twice. A
// transaction already routed in this run is now skipped.
func TestRouterSkipsRedeliveredGTIDTransaction(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sim := newCSim(t, 43)
	sim.build(ctx, cancel)
	sim.p.srcEngine = model.EngineMySQL
	sim.p.applied0 = checkpoint.NewMySQLAppliedSet()
	sim.p.seen = sim.p.applied0.Clone()
	sim.p.lsns = nil
	sim.p.xids = nil
	sim.p.laneOn = false
	txn := func() *model.Txn {
		return &model.Txn{SourcePos: model.Pos{Engine: model.EngineMySQL, GTID: "3e11fa47-71ca-11e1-9e33-c80aa9429562:7"}, Rows: []model.RowChange{
			{Table: cItems, Op: model.OpInsert, Key: []model.Value{int64(301)}, Cols: []model.ColValue{{Name: "id", Value: int64(301)}, {Name: "ver", Value: int64(1)}, {Name: "qty", Value: int64(1)}, {Name: "doc", Value: "x"}}},
		}}
	}
	ready := sim.p.sched.Ready()
	if err := sim.p.route(ctx, txn()); err != nil {
		t.Fatal(err)
	}
	select {
	case first := <-ready:
		sim.p.sched.Done(first.Seq(), nil) // applied
	case <-time.After(5 * time.Second):
		t.Fatal("first delivery not routed")
	}
	if err := sim.p.route(ctx, txn()); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-ready:
		t.Fatalf("redelivered transaction routed again: %+v", got.SourcePos)
	case <-time.After(500 * time.Millisecond):
	}
}
