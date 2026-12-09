package verify

import (
	"database/sql"
	"math"
	"testing"
)

// Full verify reads MIN/MAX of the key, then walks it in chunks. When the rows from some key on were deleted
// on the source during the walk, the walk found nothing there and stopped, and that range was never compared:
// rows the target still held there (a lost delete) were not reported. Every key must stay covered.
func TestChunksFromWalkCoversRowsDeletedDuringTheWalk(t *testing.T) {
	ends := map[int64]sql.NullInt64{1: {Int64: 499, Valid: true}, 500: {}} // rows >= 500 deleted after MIN/MAX
	chunks, err := chunksFromWalk(1, 1000, func(next int64) (sql.NullInt64, error) { return ends[next], nil })
	if err != nil {
		t.Fatal(err)
	}
	covered := func(k int64) bool {
		for _, c := range chunks {
			if c.Start <= k && k <= c.End {
				return true
			}
		}
		return false
	}
	for _, k := range []int64{math.MinInt64, 0, 1, 499, 500, 750, 1000, 1001, math.MaxInt64} {
		if !covered(k) {
			t.Errorf("key %d is in no chunk: %+v", k, chunks)
		}
	}
}
