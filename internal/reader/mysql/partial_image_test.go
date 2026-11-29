package mysql

import (
	"testing"

	"github.com/go-mysql-org/go-mysql/replication"

	"strand/internal/exitcode"
	"strand/internal/reader"
)

// A session with binlog_row_image=NOBLOB or MINIMAL writes row events that omit columns.
// The main pipeline used to apply them with the omitted columns as NULL (review P1).
func TestPartialAfterImageIsRejected(t *testing.T) {
	cases := []struct {
		name    string
		kind    replication.EventType
		rows    [][]any
		skipped [][]int
	}{
		{"insert", replication.WRITE_ROWS_EVENTv2, [][]any{{int64(1), nil}}, [][]int{{1}}},
		{"update after image", replication.UPDATE_ROWS_EVENTv2, [][]any{{int64(1), "a"}, {int64(1), nil}}, [][]int{nil, {1}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := n03Reader(t)
			ev := n03Ev(c.kind, 1, 1, &replication.RowsEvent{TableID: 42, Rows: c.rows, SkippedColumns: c.skipped})
			got, ok := n03Collect(r, ev)
			if ok {
				t.Fatalf("partial row image accepted: %+v", got)
			}
			if len(got) != 1 || got[0].Type != reader.EventError || exitcode.GetExitCode(got[0].Err) != exitcode.Rejected {
				t.Fatalf("want one rejected error event, got %+v", got)
			}
		})
	}
}

// Before images may omit columns: DELETE and UPDATE find the row by its key.
func TestPartialBeforeImageIsAccepted(t *testing.T) {
	cases := []struct {
		name    string
		kind    replication.EventType
		rows    [][]any
		skipped [][]int
	}{
		{"delete", replication.DELETE_ROWS_EVENTv2, [][]any{{int64(1), nil}}, [][]int{{1}}},
		{"update before image", replication.UPDATE_ROWS_EVENTv2, [][]any{{int64(1), nil}, {int64(1), "b"}}, [][]int{{1}, nil}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := n03Reader(t)
			ev := n03Ev(c.kind, 1, 1, &replication.RowsEvent{TableID: 42, Rows: c.rows, SkippedColumns: c.skipped})
			got, ok := n03Collect(r, ev)
			if !ok || len(got) != 1 || got[0].Type != reader.EventRows || !got[0].PartialRowImage {
				t.Fatalf("partial before image should pass through marked partial: ok=%v %+v", ok, got)
			}
		})
	}
}
