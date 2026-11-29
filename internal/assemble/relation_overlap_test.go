package assemble

import (
	"slices"
	"strings"
	"testing"

	"strand/internal/model"
	"strand/internal/reader"
)

// Review P2: two tables whose names overlap as substrings (orders / order) both change
// schema in one PG transaction. The barrier used to skip the second because its name was
// a substring of the DDL already built, so its schema change was never evolved.
func TestRelationBarrierKeepsTablesWhoseNamesOverlap(t *testing.T) {
	a := New()
	a.Registry().RegisterTable("public", "orders", []string{"id"}, []string{"id"})
	a.Registry().RegisterTable("public", "order", []string{"id"}, []string{"id"})
	pos := model.Pos{Engine: model.EnginePG, LSN: 300}
	events := []reader.Event{{Type: reader.EventQuery, Query: "BEGIN", Pos: pos}}
	for _, table := range []string{"orders", "order", "orders"} {
		events = append(events,
			reader.Event{Type: reader.EventTableMap, Schema: "public", Table: table, Columns: []string{"id", "extra"}, PKColumns: []string{"id"}, SchemaChanged: true, Pos: pos},
			reader.Event{Type: reader.EventRows, Op: model.OpInsert, Schema: "public", Table: table, Pos: pos, Rows: [][]any{{int64(1), int64(2)}}})
	}
	events = append(events, reader.Event{Type: reader.EventQuery, Query: "COMMIT", Pos: pos})
	var txn *model.Txn
	for _, ev := range events {
		got, err := a.Push(ev)
		if err != nil {
			t.Fatal(err)
		}
		if got != nil {
			txn = got
		}
	}
	if txn == nil {
		t.Fatal("no transaction at COMMIT")
	}
	stmts := strings.Split(txn.DDL, "; ")
	for _, want := range []string{"ALTER TABLE public.orders", "ALTER TABLE public.order"} {
		if !slices.Contains(stmts, want) {
			t.Fatalf("barrier DDL %q lacks %q", txn.DDL, want)
		}
	}
	if len(stmts) != 2 {
		t.Fatalf("barrier DDL repeats a table: %q", txn.DDL)
	}
}
