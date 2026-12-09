package assemble

import (
	"testing"

	"strand/internal/model"
	"strand/internal/reader"
)

// MySQL 8.0.21+ logs CREATE TABLE ... SELECT as one transaction: GTID; QUERY "CREATE TABLE ... START
// TRANSACTION"; TABLE_MAP; ROWS; XID, with no BEGIN. The assembler closed a DDL transaction at the QUERY and
// put the rows in a second transaction with the same GTID: a crash between them lost the rows, and a router
// that skips a GTID it already routed would always drop them. It is now one transaction: the DDL and its rows.
func TestAtomicCreateTableSelectIsOneTransaction(t *testing.T) {
	a := New()
	pos := model.Pos{Engine: model.EngineMySQL, GTID: "3e11fa47-71ca-11e1-9e33-c80aa9429562:5"}
	var txns []*model.Txn
	for _, ev := range []reader.Event{
		{Type: reader.EventGTID, Pos: pos},
		{Type: reader.EventQuery, Pos: pos, Schema: "app", Query: "CREATE TABLE `app`.`c` (\n  `id` bigint NOT NULL,\n  PRIMARY KEY (`id`)\n) START TRANSACTION"},
		{Type: reader.EventTableMap, Pos: pos, Schema: "app", Table: "c", Columns: []string{"id"}, PKColumns: []string{"id"}},
		{Type: reader.EventRows, Pos: pos, Schema: "app", Table: "c", Op: model.OpInsert, Rows: [][]any{{int64(1)}, {int64(2)}}},
		{Type: reader.EventXID, Pos: pos, XID: 9},
	} {
		got, err := a.Push(ev)
		if err != nil {
			t.Fatal(err)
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
