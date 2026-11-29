package pipeline

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"strand/internal/model"
	"strand/internal/spool"
)

// An applied prefetch spool was removed by deleting its local directory only: transactions it had
// overflowed to the bucket (resources.spool.overflow) stayed there for good.
func TestDiscardPrefetchDeletesBucketObjects(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "prefetch")
	bucket := spool.NewMemoryBucketBackend()
	sp, err := spool.New(dir, spool.WithLocalHardLimit(1), spool.WithBucket(bucket, "p/"))
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		txn := &model.Txn{SourcePos: model.Pos{Engine: model.EngineMySQL, GTID: "3e11fa47-71ca-11e1-9e33-c80aa9429562:" + string(rune('0'+i))},
			Rows: []model.RowChange{{Table: model.TableID{Schema: "a", Table: "t"}, Op: model.OpInsert, Key: []model.Value{int64(i)}}}}
		if err := sp.Append(ctx, txn); err != nil {
			t.Fatal(err)
		}
	}
	if err := sp.Truncate(ctx, nil); err != nil { // flush the open segment to the bucket
		t.Fatal(err)
	}
	if keys, _ := bucket.List(ctx, "p/"); len(keys) == 0 {
		t.Fatal("test setup: nothing overflowed to the bucket")
	}
	if err := discardPrefetch(ctx, sp, dir); err != nil {
		t.Fatal(err)
	}
	if keys, _ := bucket.List(ctx, "p/"); len(keys) != 0 {
		t.Fatalf("bucket objects left after the prefetch spool was removed: %v", keys)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("prefetch directory still there: %v", err)
	}
}
