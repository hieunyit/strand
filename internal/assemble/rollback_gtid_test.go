package assemble

import (
	"testing"

	"strand/internal/model"
	"strand/internal/reader"
)

// A transaction that wrote to a non-transactional table and rolled back ends in the binlog with QUERY
// "ROLLBACK" (its non-transactional rows took effect on the source). In GTID mode the assembler ignored that
// ROLLBACK, the transaction stayed open, and the next GTID stopped the pipeline with "events lost". It now
// ends there, as in binlog position mode.
func TestRollbackEndsTransactionInGTIDMode(t *testing.T) {
	a := New()
	g1 := model.Pos{Engine: model.EngineMySQL, GTID: "3e11fa47-71ca-11e1-9e33-c80aa9429562:5"}
	g2 := model.Pos{Engine: model.EngineMySQL, GTID: "3e11fa47-71ca-11e1-9e33-c80aa9429562:6"}
	var txns []*model.Txn
	for _, ev := range []reader.Event{
		{Type: reader.EventGTID, Pos: g1},
		{Type: reader.EventQuery, Pos: g1, Query: "BEGIN"},
		{Type: reader.EventTableMap, Pos: g1, Schema: "app", Table: "m", Columns: []string{"id"}, PKColumns: []string{"id"}},
		{Type: reader.EventRows, Pos: g1, Schema: "app", Table: "m", Op: model.OpInsert, Rows: [][]any{{int64(1)}}},
		{Type: reader.EventQuery, Pos: g1, Query: "ROLLBACK"},
		{Type: reader.EventGTID, Pos: g2},
		{Type: reader.EventQuery, Pos: g2, Query: "BEGIN"},
		{Type: reader.EventXID, Pos: g2, XID: 3},
	} {
		got, err := a.Push(ev)
		if err != nil {
			t.Fatal(err)
		}
		if got != nil {
			txns = append(txns, got)
		}
	}
	if len(txns) != 2 || txns[0].SourcePos.GTID != g1.GTID || txns[0].TotalRows() != 1 || txns[1].SourcePos.GTID != g2.GTID {
		t.Fatalf("txns = %d", len(txns))
	}
}
