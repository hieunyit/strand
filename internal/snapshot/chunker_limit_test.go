package snapshot_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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
	if err == nil || strings.Contains(err.Error(), "[0, 0]") || strings.Contains(err.Error(), "k0000") || !strings.Contains(err.Error(), "<str len=5 id:") {
		t.Fatalf("error label: %v", err)
	}
}

// Review: the chunker timed the whole query call, which on the MySQL watermark path also opens a
// connection and waits for the low watermark (WAIT_FOR_EXECUTED_GTID_SET). A slow wait kept the read size
// small for good (it only grows when the read is fast), and any error after a wait past the chunk timeout
// was taken for a timeout and retried with ever smaller reads. Only the SELECT counts now.
func TestChunker_OnlyTheSelectIsTimed(t *testing.T) {
	codec := &snapshot.PKCodec{Cols: []snapshot.PKColumn{{Name: "k", Kind: snapshot.PKBytes}}}
	mk := func(i int) []model.Value { return []model.Value{[]byte(fmt.Sprintf("k%04d", i))} }
	lo, _ := codec.BoundOf(mk(0))
	hi, _ := codec.BoundOf(mk(99))
	opts := snapshot.ChunkOptions{Timeout: 40 * time.Millisecond, MinChunkRows: 1}

	chunk := snapshot.NewKeyChunkForTest(model.TableID{Schema: "s", Table: "t"}, codec, lo, hi, 100)
	snapshot.SetReadLimitForTest(chunk, 10)
	slowWaitFastSelect := func(qCtx context.Context, c *snapshot.Chunk, _ int64) ([]*model.RowChange, int64, error) {
		time.Sleep(25 * time.Millisecond) // the watermark wait, well over a quarter of the timeout
		start := time.Now()
		var rows []*model.RowChange
		for i := 0; i < int(c.QueryLimit()); i++ {
			rows = append(rows, &model.RowChange{Op: model.OpInsert, Key: mk(i)})
		}
		snapshot.RecordSelect(qCtx, start, context.Background())
		return rows, int64(len(rows)), nil
	}
	if _, err := snapshot.NewChunker().ReadChunkAdaptive(context.Background(), chunk, opts, slowWaitFastSelect); err != nil {
		t.Fatal(err)
	}
	if got := snapshot.ReadLimitForTest(chunk); got != 20 {
		t.Errorf("read limit after a fast SELECT behind a slow wait = %d, want 20 (doubled)", got)
	}

	calls := 0
	dropped := func(qCtx context.Context, c *snapshot.Chunk, _ int64) ([]*model.RowChange, int64, error) {
		calls++
		<-qCtx.Done() // the wait outlives the chunk timeout
		start := time.Now()
		snapshot.RecordSelect(qCtx, start, context.Background())
		return nil, 0, errors.New("Table 's.t' doesn't exist")
	}
	chunk = snapshot.NewKeyChunkForTest(model.TableID{Schema: "s", Table: "t"}, codec, lo, hi, 100)
	_, err := snapshot.NewChunker().ReadChunkAdaptive(context.Background(), chunk, opts, dropped)
	if err == nil || !strings.Contains(err.Error(), "doesn't exist") || calls != 1 {
		t.Errorf("a SELECT error after a long wait: err %v after %d calls, want it reported at once", err, calls)
	}
}

// Review: key labels in logs printed UUIDs as they are (often user or session ids) and string keys with
// 32 bits of their plain sha256, which a dictionary of short values (phone numbers, codes) reverses.
// Both now carry a fingerprint keyed per process.
func TestChunkKeyRangeHidesKeyValues(t *testing.T) {
	uuid := "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	codec := &snapshot.PKCodec{Cols: []snapshot.PKColumn{{Name: "id", Kind: snapshot.PKUUID}, {Name: "phone", Kind: snapshot.PKBytes}}}
	lo, err := codec.BoundOf([]model.Value{uuid, []byte("0912345678")})
	if err != nil {
		t.Fatal(err)
	}
	hi, _ := codec.BoundOf([]model.Value{"ffffffff-71ca-11e1-9e33-c80aa9429562", []byte("0999999999")})
	label := snapshot.NewKeyChunkForTest(model.TableID{Schema: "s", Table: "t"}, codec, lo, hi, 10).KeyRange()
	plain := sha256.Sum256([]byte("0912345678"))
	for _, leak := range []string{uuid, "0912345678", hex.EncodeToString(plain[:4])} {
		if strings.Contains(label, leak) {
			t.Errorf("key label %q leaks %q", label, leak)
		}
	}
	if !strings.Contains(label, "<uuid id:") || !strings.Contains(label, "<str len=10 id:") {
		t.Errorf("key label %q", label)
	}
}
