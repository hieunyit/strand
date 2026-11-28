package web

import (
	"sort"
	"time"

	"strand/internal/admin"
)

// VerifySummary là kết quả đối soát đặt cạnh trạng thái CDC trên thẻ Data path (review DBA: thấy "synced" rồi
// vẫn phải đi tìm bảng nào đã được kiểm khi chuẩn bị cutover).
type VerifySummary struct {
	Known          bool // pipeline báo kết quả đối soát (process đang chạy, có bằng chứng)
	Checked, Total int
	Status         string // checked | incomplete | mismatch (của lần đối soát)
	Class          string // lớp badge
	Label          string
	CheckedAt      time.Time
	Reason         string
	Remaining      []VerifyGap // bảng chưa được kiểm hoặc lệch, cùng lý do
}

type VerifyGap struct{ Table, Status, Reason string }

// verifySummary ghép bằng chứng đối soát của pipeline (top.verification) với danh sách bảng đang chạy: bảng
// có trong pipeline mà không có trong bằng chứng (thêm sau lần đối soát) cũng là "chưa kiểm".
func verifySummary(top *admin.TopInfo, tables []admin.TableInfo) VerifySummary {
	var v VerifySummary
	if top == nil {
		return v
	}
	ev := top.Verification
	seen := map[string]bool{}
	if ev != nil {
		v.Known, v.Status, v.CheckedAt, v.Reason = true, ev.Status, ev.CheckedAt, ev.Reason
		for _, t := range ev.Tables {
			if seen[t.Table] {
				continue
			}
			seen[t.Table] = true
			if t.Status == "checked" {
				v.Checked++
				continue
			}
			reason := t.Reason
			if reason == "" && t.Status == "mismatch" {
				reason = "rows differ between source and target"
				if t.Position != "" {
					reason += " (at " + t.Position + ")"
				}
			}
			v.Remaining = append(v.Remaining, VerifyGap{Table: t.Table, Status: t.Status, Reason: reason})
		}
	}
	for _, t := range tables {
		if seen[t.Table] {
			continue
		}
		seen[t.Table] = true
		v.Remaining = append(v.Remaining, VerifyGap{Table: t.Table, Status: "not_checked", Reason: "no verification result for this table yet"})
	}
	v.Total = len(seen)
	sort.Slice(v.Remaining, func(i, j int) bool {
		ri, rj := gapRank(v.Remaining[i].Status), gapRank(v.Remaining[j].Status)
		if ri != rj {
			return ri < rj
		}
		return v.Remaining[i].Table < v.Remaining[j].Table
	})
	switch {
	case !v.Known:
		v.Class, v.Label = "st-unknown", "Not verified yet"
	case v.Status == "mismatch":
		v.Class, v.Label = "st-failed", "Data mismatch"
	case v.Checked == v.Total && v.Total > 0:
		v.Class, v.Label = "st-synced", "Verified"
	default:
		v.Class, v.Label = "st-warn", "Partly verified"
	}
	return v
}

func gapRank(s string) int {
	switch s {
	case "mismatch":
		return 0
	case "incomplete":
		return 1
	}
	return 2
}
