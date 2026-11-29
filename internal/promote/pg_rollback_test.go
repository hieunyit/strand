package promote_test

import (
	"context"
	"strings"
	"testing"

	"strand/internal/promote"
)

// Promote rollback drivers on a real PostgreSQL: write counters (pg_stat_user_tables) see row writes and
// TRUNCATE (relfilenode), ignore Strand's tables; QuiesceWrites ends an application transaction that
// wrote before the hold so it cannot commit afterwards (its attempted rows still count, conservatively);
// the source fence (read-only + NOLOGIN) is lifted.
func TestPGRollbackDrivers(t *testing.T) {
	ctx := context.Background()
	s := targetPG(t)
	db, dsn := newTestDB(t, s)
	role := createAppRole(t, s, "rbapp")
	for _, q := range []string{
		"CREATE TABLE orders (id int PRIMARY KEY, v int)",
		"CREATE TABLE items (id int PRIMARY KEY)",
		"CREATE TABLE _strand_x (id int PRIMARY KEY)",
		"INSERT INTO orders VALUES (1, 1), (2, 2)",
		"INSERT INTO items VALUES (1)",
		"GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON orders, items TO " + role,
	} {
		mustExec(t, db, q)
	}
	app := openAs(t, s, dsn, role)
	tgt := promote.NewPGTargetDriver(db, role).WithSchemas("public").WithPipeline("rb")

	if err := tgt.HoldReadOnly(ctx); err != nil {
		t.Fatal(err)
	}
	base, err := tgt.WriteBaseline(ctx)
	if err != nil || base.Unavailable != "" {
		t.Fatalf("baseline: %+v %v", base, err)
	}
	if _, ok := base.Tables["public.orders"]; !ok {
		t.Fatalf("no counter for public.orders: %v", base.Tables)
	}
	if _, ok := base.Tables["public._strand_x"]; ok {
		t.Fatal("baseline counts Strand's own table")
	}

	// Quiet: Strand's own writes only.
	if err := tgt.OpenWrites(ctx); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, "INSERT INTO _strand_x VALUES (1)")
	if err := tgt.HoldReadOnly(ctx); err != nil {
		t.Fatal(err)
	}
	if r, err := tgt.WritesSince(ctx, base); err != nil || !r.Clean() {
		t.Fatalf("no application write: %+v %v", r, err)
	}

	// An application transaction that wrote before the hold must not commit after it.
	if err := tgt.OpenWrites(ctx); err != nil {
		t.Fatal(err)
	}
	conn, err := app.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "INSERT INTO orders VALUES (50, 50)"); err != nil {
		t.Fatal(err)
	}
	if err := tgt.HoldReadOnly(ctx); err != nil {
		t.Fatal(err)
	}
	if err := tgt.QuiesceWrites(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err == nil {
		t.Fatal("an application transaction committed after QuiesceWrites")
	}
	_ = conn.Close()
	// The aborted insert still counts (n_tup_ins includes rolled-back rows): the check errs on the side of
	// refusing, which the operator can override with --force.
	if r, err := tgt.WritesSince(ctx, base); err != nil || r.Clean() {
		t.Fatalf("after the aborted transaction: %+v %v (want the attempted write reported)", r, err)
	}
	base, err = tgt.WriteBaseline(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Committed application writes: UPDATE and TRUNCATE.
	if err := tgt.OpenWrites(ctx); err != nil {
		t.Fatal(err)
	}
	mustExec(t, app, "UPDATE orders SET v = v + 1 WHERE id = 1")
	mustExec(t, app, "TRUNCATE items")
	if err := tgt.HoldReadOnly(ctx); err != nil {
		t.Fatal(err)
	}
	r, err := tgt.WritesSince(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Summary(); !strings.Contains(got, "public.orders (1 row)") || !strings.Contains(got, "public.items") || strings.Contains(got, "_strand") {
		t.Fatalf("writes: %q", got)
	}

	// Baseline storage on the target.
	st := promote.NewPGStateStore(db)
	if err := st.SaveWriteBaseline(ctx, "rb", base); err != nil {
		t.Fatal(err)
	}
	if b, err := st.LoadWriteBaseline(ctx, "rb"); err != nil || b == nil || b.Created["public.orders"] != base.Created["public.orders"] {
		t.Fatalf("load: %+v %v", b, err)
	}
	if err := st.DeleteWriteBaseline(ctx, "rb"); err != nil {
		t.Fatal(err)
	}
}

func TestPGRollbackUnfence(t *testing.T) {
	ctx := context.Background()
	s := sourcePG(t)
	unfenceOnCleanup(t, s)
	db, dsn := newTestDB(t, s)
	role := createAppRole(t, s, "rbsrc")
	mustExec(t, db, "CREATE TABLE t (id int PRIMARY KEY)")
	mustExec(t, db, "GRANT INSERT ON t TO "+role)
	src := promote.NewPGSourceDriver(db, role)
	if err := src.Fence(ctx); err != nil {
		t.Fatal(err)
	}
	app := openAs(t, s, dsn, role)
	if _, err := app.Exec("INSERT INTO t VALUES (1)"); err == nil {
		t.Fatal("application wrote a fenced source")
	}
	if err := src.Unfence(ctx); err != nil {
		t.Fatal(err)
	}
	app2 := openAs(t, s, dsn, role)
	if _, err := app2.Exec("INSERT INTO t VALUES (2)"); err != nil {
		t.Fatalf("application cannot write after unfence: %v", err)
	}
}
