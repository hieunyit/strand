package pipeline

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Review enterprise (P1): pipeline-state.json hỏng được startup coi như rỗng (0 bảng thêm lúc chạy, mọi bảng
// chưa snapshot) trong khi hàm đọc cho verify trả lỗi: restart lặng lẽ bỏ app.extra khỏi CDC ngay trên cùng
// máy. Giờ startup dừng với lỗi, như verify; state của pipeline khác cũng vậy.
func TestOpenLocalStateRefusesAnUnreadableOrForeignFile(t *testing.T) {
	dir := t.TempDir()
	s, err := openLocalState(dir, "p")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AddTable("app.extra"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "pipeline-state.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw[:len(raw)/2], 0o640); err != nil {
		t.Fatal(err)
	}
	if _, verr := VerificationAddedTables(dir, "p"); verr == nil {
		t.Fatal("verify read a truncated state file")
	}
	if s, err := openLocalState(dir, "p"); err == nil || !strings.Contains(err.Error(), "unreadable") {
		var added []string
		if s != nil {
			added = s.AddedTables()
		}
		t.Fatalf("startup opened a truncated state file: err %v, added tables %v (app.extra lost)", err, added)
	}

	if err := os.WriteFile(path, raw, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := openLocalState(dir, "other"); err == nil || !strings.Contains(err.Error(), `belongs to pipeline "p"`) {
		t.Fatalf("startup of pipeline other opened the state of p: %v", err)
	}
	s, err = openLocalState(dir, "p")
	if err != nil || len(s.AddedTables()) != 1 {
		t.Fatalf("intact state: %v %v", s, err)
	}
}
