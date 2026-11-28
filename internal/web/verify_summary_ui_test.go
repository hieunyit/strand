package web

import (
	"html"
	"regexp"
	"strings"
	"testing"
	"time"

	"strand/internal/admin"
)

// Review DBA: thẻ Data path chỉ có badge trạng thái CDC; người chuẩn bị cutover thấy "synced" rồi vẫn phải đi tìm
// bảng nào đã được đối soát. Giờ kết quả đối soát nằm cạnh trạng thái CDC (X/Y bảng), và danh sách bảng còn lại
// kèm lý do mở ra từ đó.
func TestDataPathShowsVerificationNextToCDC(t *testing.T) {
	headRE := regexp.MustCompile(`(?s)<h2>Data path</h2>(.*?)</div>`)
	t.Run("partly verified", func(t *testing.T) {
		e := newEnv(t, nil)
		setTestVerification(&admin.VerificationEvidence{Status: "incomplete", Method: "sample-and-changed-keys",
			CheckedAt: time.Date(2026, 11, 28, 9, 0, 0, 0, time.UTC), Tables: []admin.VerificationTable{
				{Table: "app.users", Status: "checked"},
				{Table: "app.orders", Status: "incomplete", Reason: "source changed while verifying"},
			}})
		defer setTestVerification(nil)
		e.sampleNow()
		c, _ := e.loginOK()
		_, body := e.do(c, "GET", "/pipelines/orders", "", nil)
		head := headRE.FindStringSubmatch(body)
		if head == nil {
			t.Fatal("no Data path card")
		}
		text := html.UnescapeString(regexp.MustCompile(`<[^>]+>`).ReplaceAllString(head[1], ""))
		if !strings.Contains(text, "Verification Partly verified · 1/3 tables") || !strings.Contains(text, "CDC synced") {
			t.Fatalf("Data path head %q: want the verification (1/3 tables) next to the CDC state", text)
		}
		gaps := regexp.MustCompile(`(?s)<details class="advanced verify-gaps" id="verify-gaps"[^>]*>.*?</details>`).FindString(body)
		if !strings.Contains(gaps, "2 tables not verified") || !strings.Contains(gaps, "source changed while verifying") ||
			!strings.Contains(gaps, ">app.codes</a>") || !strings.Contains(gaps, "not checked") || strings.Contains(gaps, ">app.users</a>") {
			t.Fatalf("remaining tables:\n%s", gaps)
		}
	})
	t.Run("never verified", func(t *testing.T) {
		e := newEnv(t, nil)
		e.sampleNow()
		c, _ := e.loginOK()
		_, body := e.do(c, "GET", "/pipelines/orders", "", nil)
		head := headRE.FindStringSubmatch(body)
		text := html.UnescapeString(regexp.MustCompile(`<[^>]+>`).ReplaceAllString(head[1], ""))
		if !strings.Contains(text, "Not verified yet · 0/3 tables") {
			t.Fatalf("Data path head %q", text)
		}
	})
}
