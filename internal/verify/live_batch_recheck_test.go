package verify_test

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"strand/internal/model"
	"strand/internal/snapshot"
	"strand/internal/testutil"
	"strand/internal/verify"
)

// applyOnWait is an apply waiter whose first Wait "applies" the lagging rows: it copies the source table
// to the target, as the pipeline catching up would.
type applyOnWait struct {
	db    *sql.DB
	sync  string
	waits atomic.Int64
}

func (w *applyOnWait) Mark(context.Context) (verify.ApplyMark, error) { return verify.ApplyMark{}, nil }
func (w *applyOnWait) Wait(ctx context.Context, _ verify.ApplyMark) error {
	if w.waits.Add(1) == 1 {
		for _, q := range strings.Split(w.sync, ";") {
			if _, err := w.db.ExecContext(ctx, q); err != nil {
				return err
			}
		}
	}
	return nil
}

// Post-seed verify of a MySQL→MySQL table took minutes for a few thousand rows when the target was
// behind: every differing row was re-checked on its own, each re-check waiting for the target to apply
// the source's current position. The rows of a range are now re-checked together: one wait per attempt.
func TestLiveVerifyRechecksARangeWithOneWait(t *testing.T) {
	db := testutil.LegacyMySQL(t, "mysql:8.4")
	ctx := context.Background()
	for _, q := range []string{"CREATE DATABASE app", "CREATE DATABASE tgt",
		"CREATE TABLE app.c (id BIGINT PRIMARY KEY, v VARCHAR(20))", "CREATE TABLE tgt.c LIKE app.c",
		"CREATE TABLE app.k (a VARCHAR(10), b INT, v VARCHAR(20), PRIMARY KEY (a, b))", "CREATE TABLE tgt.k LIKE app.k"} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	var vals, kvals []string
	for i := 1; i <= 2000; i++ {
		vals = append(vals, fmt.Sprintf("(%d,'v%d')", i, i))
		kvals = append(kvals, fmt.Sprintf("('k%d',%d,'v%d')", i%7, i, i))
	}
	for _, q := range []string{"INSERT INTO app.c VALUES " + strings.Join(vals, ","), "INSERT INTO tgt.c SELECT * FROM app.c",
		"UPDATE app.c SET v = CONCAT(v, '-new') WHERE id % 5 = 0", // 400 rows the target has not applied yet
		"INSERT INTO app.k VALUES " + strings.Join(kvals, ","), "INSERT INTO tgt.k SELECT * FROM app.k",
		"UPDATE app.k SET v = CONCAT(v, '-new') WHERE b % 5 = 0"} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	target := func(id model.TableID) model.TableID { return model.TableID{Schema: "tgt", Table: id.Table} }

	w := &applyOnWait{db: db, sync: "DELETE FROM tgt.c;INSERT INTO tgt.c SELECT * FROM app.c"}
	v := verify.NewLiveVerifier(verify.LiveConfig{Source: db, Target: db, Meta: db, TargetName: target, Waiter: w})
	rep, err := v.VerifyRanges(ctx, model.TableID{Schema: "app", Table: "c"}, "id", [][2]int64{{1, 1000}, {1001, 2000}})
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Mismatches) != 0 || len(rep.UnverifiableHot) != 0 || rep.RowsChecked != 2000 {
		t.Fatalf("report = %+v", rep)
	}
	if n := w.waits.Load(); n > 2 {
		t.Fatalf("integer key: %d waits for the target to re-check 400 lagging rows in 2 ranges, want at most 2", n)
	}

	codec, err := snapshot.MySQLPKCodec(ctx, db, model.TableID{Schema: "app", Table: "k"}, []string{"a", "b"})
	if err != nil {
		t.Fatal(err)
	}
	w = &applyOnWait{db: db, sync: "DELETE FROM tgt.k;INSERT INTO tgt.k SELECT * FROM app.k"}
	v = verify.NewLiveVerifier(verify.LiveConfig{Source: db, Target: db, Meta: db, TargetName: target, Waiter: w})
	krep, err := v.VerifyKeyRanges(ctx, model.TableID{Schema: "app", Table: "k"}, codec, []verify.KeyRange{{All: true}})
	if err != nil {
		t.Fatal(err)
	}
	if len(krep.Mismatches) != 0 || len(krep.UnverifiableHot) != 0 || krep.RowsChecked != 2000 {
		t.Fatalf("composite key report = %+v", krep)
	}
	if n := w.waits.Load(); n > 1 {
		t.Fatalf("composite key: %d waits for the target to re-check 400 lagging rows in 1 range, want 1", n)
	}

	// A row that really differs is still reported, with its key bound.
	if _, err := db.Exec("UPDATE tgt.k SET v = 'wrong' WHERE a = 'k3' AND b = 10"); err != nil {
		t.Fatal(err)
	}
	krep, err = v.VerifyKeyRanges(ctx, model.TableID{Schema: "app", Table: "k"}, codec, []verify.KeyRange{{All: true}})
	if err != nil || len(krep.Mismatches) != 1 || len(krep.MismatchKeys) != 1 {
		t.Fatalf("real mismatch: %+v, %v", krep, err)
	}
}
