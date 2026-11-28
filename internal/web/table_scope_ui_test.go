package web

import (
	"regexp"
	"strings"
	"testing"

	"strand/internal/admin"
)

// Review DBA: bảng thêm lúc chạy chỉ hiện ở mục riêng của tab Config, nên nhìn YAML tưởng thao tác Add tables
// chưa lưu. Tab Tables có cột "In scope via": YAML hoặc Added at runtime; tab Config liệt kê cả bảng mà process
// lấy lại từ metadata ở target (không có trong state cục bộ của máy này).
func TestTablesTabShowsWhyEachTableIsInScope(t *testing.T) {
	e := newEnv(t, nil)
	e.mock.mockPipeline.tables = []admin.TableInfo{
		{Table: "app.users", State: "done", ProgressPct: 100, Scope: admin.TableScopeConfig},
		{Table: "app.extra", State: "running", ProgressPct: 40, Scope: admin.TableScopeAdded},
	}
	e.sampleNow()
	c, _ := e.loginOK()
	_, body := e.do(c, "GET", "/pipelines/orders/tables", "", nil)
	if !strings.Contains(body, ">In scope via</th>") {
		t.Fatal("Tables tab has no In scope via column")
	}
	row := func(name string) string {
		m := regexp.MustCompile(`(?s)<tr class="trow[^"]*" data-table="` + regexp.QuoteMeta(name) + `".*?</tr>`).FindString(body)
		if m == "" {
			t.Fatalf("no row for %s", name)
		}
		return m
	}
	if r := row("app.extra"); !strings.Contains(r, ">Added at runtime</span>") {
		t.Fatalf("app.extra row does not say it was added at runtime:\n%s", r)
	}
	if r := row("app.users"); !strings.Contains(r, `data-tb="scope">YAML</span>`) || strings.Contains(r, "Added at runtime") {
		t.Fatalf("app.users row does not say YAML:\n%s", r)
	}
	_, body = e.do(c, "GET", "/pipelines/orders/config", "", nil)
	if !strings.Contains(body, "<h3>Tables added during sync</h3>") || !strings.Contains(body, "<li>app.extra</li>") {
		t.Fatal("Config tab does not list app.extra, added at runtime and reported by the running process")
	}
}
