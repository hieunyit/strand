package assemble

import (
	"reflect"
	"testing"

	"strand/internal/model"
	"strand/internal/reader"
)

// A table without a primary key replicates by a UNIQUE NOT NULL index the pipeline registers. A full-metadata
// TABLE_MAP carries no primary key, and once the columns changed (ADD COLUMN) the assembler re-registered the
// table with no key: RegisterTable then took column 0 as the key, so UPDATE/DELETE on the target matched the
// rows by the wrong column. The registered key is kept while its columns still exist.
func TestUniqueKeyKeptWhenColumnsChange(t *testing.T) {
	a := New()
	a.registry.RegisterTable("app", "t", []string{"code"}, []string{"id", "code"})
	pos := model.Pos{Engine: model.EngineMySQL, GTID: "u:5"}
	var txn *model.Txn
	for _, ev := range []reader.Event{
		{Type: reader.EventGTID, Pos: pos},
		{Type: reader.EventQuery, Query: "BEGIN", Pos: pos},
		{Type: reader.EventTableMap, Pos: pos, Schema: "app", Table: "t", Columns: []string{"id", "code", "extra"}}, // no PKColumns
		{Type: reader.EventRows, Pos: pos, Schema: "app", Table: "t", Op: model.OpDelete, Rows: [][]any{{int64(7), "ABC", nil}}},
		{Type: reader.EventXID, Pos: pos, XID: 1},
	} {
		got, err := a.Push(ev)
		if err != nil {
			t.Fatal(err)
		}
		if got != nil {
			txn = got
		}
	}
	if txn == nil || len(txn.Rows) != 1 {
		t.Fatalf("txn = %+v", txn)
	}
	if !reflect.DeepEqual(txn.Rows[0].Key, []model.Value{"ABC"}) {
		t.Fatalf("row key = %v, want [ABC] (the unique key column)", txn.Rows[0].Key)
	}
}
