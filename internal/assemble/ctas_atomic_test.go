package assemble

import (
	"testing"

	"strand/internal/model"
	"strand/internal/reader"
)

// MySQL 8.0.21+ logs CREATE TABLE ... SELECT as one transaction: GTID; BEGIN; QUERY "CREATE TABLE ... START
// TRANSACTION"; TABLE_MAP; ROWS; XID. The assembler took that QUERY for statement-based DML and stopped the
// pipeline, for any CREATE TABLE ... SELECT on the source, even of a table outside the pipeline (and without
// the BEGIN it would have split the rows into a second transaction with the same GTID). It is now one
// transaction: the DDL, then its rows.
func TestAtomicCreateTableSelectIsOneTransaction(t *testing.T) {
	for _, withBegin := range []bool{true, false} { // MySQL 8.4 writes BEGIN first
		ctasOneTxn(t, withBegin)
	}
}

func ctasOneTxn(t *testing.T, withBegin bool) {
	a := New()
	pos := model.Pos{Engine: model.EngineMySQL, GTID: "3e11fa47-71ca-11e1-9e33-c80aa9429562:5"}
	var txns []*model.Txn
	evs := []reader.Event{{Type: reader.EventGTID, Pos: pos}}
	if withBegin {
		evs = append(evs, reader.Event{Type: reader.EventQuery, Pos: pos, Query: "BEGIN"})
	}
	for _, ev := range append(evs, []reader.Event{
		{Type: reader.EventQuery, Pos: pos, Schema: "app", Query: "CREATE TABLE `app`.`c` (\n  `id` bigint NOT NULL,\n  PRIMARY KEY (`id`)\n) START TRANSACTION"},
		{Type: reader.EventTableMap, Pos: pos, Schema: "app", Table: "c", Columns: []string{"id"}, PKColumns: []string{"id"}},
		{Type: reader.EventRows, Pos: pos, Schema: "app", Table: "c", Op: model.OpInsert, Rows: [][]any{{int64(1)}, {int64(2)}}},
		{Type: reader.EventXID, Pos: pos, XID: 9},
	}...) {
		got, err := a.Push(ev)
		if err != nil {
			t.Fatalf("begin=%v: %v", withBegin, err)
		}
		if got != nil {
			txns = append(txns, got)
		}
	}
	if len(txns) != 1 {
		t.Fatalf("CREATE TABLE ... SELECT became %d transactions", len(txns))
	}
	tx := txns[0]
	if tx.DDL == "" || tx.TotalRows() != 2 || tx.SourcePos.GTID != pos.GTID {
		t.Fatalf("txn: ddl=%q rows=%d gtid=%s", tx.DDL, tx.TotalRows(), tx.SourcePos.GTID)
	}
	if want := "CREATE TABLE `app`.`c` (\n  `id` bigint NOT NULL,\n  PRIMARY KEY (`id`)\n)"; tx.DDL != want {
		t.Fatalf("DDL = %q, want the statement without START TRANSACTION", tx.DDL)
	}
}
