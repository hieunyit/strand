package pipeline

import (
	"context"
	"testing"

	"strand/internal/admin"
)

// Review DBA: tab Tables không cho biết bảng thuộc pipeline vì YAML hay vì đã thêm lúc chạy. Admin Tables
// báo Scope: "added" cho bảng chỉ có nhờ snapshot add (cả bảng thêm trong lần chạy này, chưa vào bộ lọc),
// "config" cho bảng khớp tables.include.
func TestAdminTablesReportsWhyEachTableIsInScope(t *testing.T) {
	p := observeTestPipeline(t)
	f, err := newTableFilter([]string{"app.a", "app.b"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	p.filter = f
	if err := p.state.AddTable("app.c"); err != nil {
		t.Fatal(err)
	}
	tables, err := (&adminHandler{p: p}).Tables(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"app.a": admin.TableScopeConfig, "app.b": admin.TableScopeConfig, "app.c": admin.TableScopeAdded}
	for _, ti := range tables {
		if ti.Scope != want[ti.Table] {
			t.Errorf("%s: scope %q, want %q", ti.Table, ti.Scope, want[ti.Table])
		}
	}
	if len(tables) != 3 {
		t.Fatalf("%d tables", len(tables))
	}
}
