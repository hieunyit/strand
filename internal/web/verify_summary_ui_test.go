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

// While post-seed verification runs the pipeline stays "bootstrapping" and data verification not_checked;
// the page did not say what it was waiting for, nor how to finish without waiting out the window.
func TestDataVerificationShowsPostSeedProgress(t *testing.T) {
	e := newEnv(t, nil)
	ends := time.Now().Add(25 * time.Minute).UTC()
	setTestVerification(&admin.VerificationEvidence{Status: "not_checked", Tables: []admin.VerificationTable{{Table: "app.users", Status: "not_checked"}},
		Progress: &admin.VerificationProgress{Phase: "window", WindowEndsAt: ends, Since: time.Now().Add(-5 * time.Minute)}})
	defer setTestVerification(nil)
	e.sampleNow()
	c, _ := e.loginOK()
	_, body := e.do(c, "GET", "/pipelines/orders", "", nil)
	card := regexp.MustCompile(`(?s)<details class="mb" data-verification-status[^>]*>.*?</details>`).FindString(body)
	text := html.UnescapeString(regexp.MustCompile(`\s+`).ReplaceAllString(regexp.MustCompile(`<[^>]+>`).ReplaceAllString(card, ""), " "))
	for _, want := range []string{"post-seed verification in progress", "step 2 of 3, waiting until", "Verify (Jobs tab) with mode full"} {
		if !strings.Contains(text, want) {
			t.Fatalf("verification card lacks %q:\n%s", want, text)
		}
	}
	if !strings.Contains(card, " open>") || !strings.Contains(card, `href="/pipelines/orders/jobs#verify"`) {
		t.Fatalf("verification card:\n%s", card)
	}

	setTestVerification(&admin.VerificationEvidence{Status: "not_checked", Tables: []admin.VerificationTable{{Table: "app.users", Status: "not_checked"}},
		Progress: &admin.VerificationProgress{Phase: "changed_keys", Table: "app.users", Done: 0, Total: 3, Since: time.Now()}})
	e.sampleNow()
	_, body = e.do(c, "GET", "/pipelines/orders", "", nil)
	card = regexp.MustCompile(`(?s)<details class="mb" data-verification-status[^>]*>.*?</details>`).FindString(body)
	text = html.UnescapeString(regexp.MustCompile(`\s+`).ReplaceAllString(regexp.MustCompile(`<[^>]+>`).ReplaceAllString(card, ""), " "))
	if !strings.Contains(text, "step 3 of 3, checking the rows changed since the seed · table 0/3 (app.users)") || strings.Contains(text, "mode full") {
		t.Fatalf("changed-keys step:\n%s", text)
	}
}
