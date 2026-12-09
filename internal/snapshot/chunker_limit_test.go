package snapshot_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"strand/internal/model"
	"strand/internal/snapshot"
)

// Đơn vị: chunk khóa tổng quát hết giờ → đọc lại phần đầu với LIMIT giảm dần, kết quả cắt ở khóa cuối đã
// đọc (Truncated), cỡ đọc được chép sang phần đuôi; lỗi khác hết giờ ghi cận thật thay vì "[0, 0]".
func TestChunker_GenericKeyTimeoutRetriesWithRowLimit(t *testing.T) {
	codec := &snapshot.PKCodec{Cols: []snapshot.PKColumn{{Name: "k", Kind: snapshot.PKBytes}}}
	mk := func(i int) []model.Value { return []model.Value{[]byte(fmt.Sprintf("k%04d", i))} }
	lo, _ := codec.BoundOf(mk(0))
	hi, _ := codec.BoundOf(mk(99))
	chunk := snapshot.NewKeyChunkForTest(model.TableID{Schema: "s", Table: "t"}, codec, lo, hi, 100)
	var limits []int64
	query := func(qCtx context.Context, c *snapshot.Chunk, _ int64) ([]*model.RowChange, int64, error) {
		l := c.QueryLimit()
		limits = append(limits, l)
		if l == 0 || l > 20 {
			<-qCtx.Done()
			return nil, 0, qCtx.Err()
		}
		var rows []*model.RowChange
		for i := 0; i < int(l); i++ {
			rows = append(rows, &model.RowChange{Op: model.OpInsert, Key: mk(i)})
		}
		return rows, int64(len(rows)), nil
	}
	read, err := snapshot.NewChunker().ReadChunkAdaptive(context.Background(), chunk,
		snapshot.ChunkOptions{Timeout: 20 * time.Millisecond, MinChunkRows: 1}, query)
	if err != nil {
		t.Fatalf("generic chunk read after timeouts: %v", err)
	}
	if fmt.Sprint(limits) != "[0 50 25 12]" {
		t.Fatalf("query limits %v, want [0 50 25 12]", limits)
	}
	want, _ := codec.BoundOf(mk(11))
	if !read.Truncated || read.Cut.K != want.K || len(read.Rows) != 12 {
		t.Fatalf("read truncated=%v rows=%d cut=%x, want 12 rows cut at k0011", read.Truncated, len(read.Rows), read.Cut.K)
	}
	if got := snapshot.ReadLimitForTest(chunk); got != 24 {
		t.Fatalf("limit carried to the rest of the chunk = %d, want 24 (fast read doubles 12)", got)
	}

	// Lỗi không phải hết giờ: thông báo mang cận thật (không lộ giá trị chuỗi), không phải "[0, 0]".
	failing := func(context.Context, *snapshot.Chunk, int64) ([]*model.RowChange, int64, error) {
		return nil, 0, errors.New("boom")
	}
	_, err = snapshot.NewChunker().ReadChunkAdaptive(context.Background(), chunk, snapshot.ChunkOptions{}, failing)
	if err == nil || strings.Contains(err.Error(), "[0, 0]") || strings.Contains(err.Error(), "k0000") || !strings.Contains(err.Error(), "sha256:") {
		t.Fatalf("error label: %v", err)
	}
}
