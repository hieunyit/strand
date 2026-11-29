package promote_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"strand/internal/promote"
	"strand/internal/testutil"
)

// Promote rollback drivers on a real MySQL 8.4: write counters see row writes and TRUNCATE by the
// application, ignore Strand's own tables, survive a quiet period; the source fence is lifted; cutover
// triggers and events are undone; the baseline is stored on the target.
func TestMySQLRollbackDrivers(t *testing.T) {
	db := testutil.LegacyMySQL(t, "mysql:8.4")
	ctx := context.Background()
	for _, q := range []string{
		"CREATE DATABASE app",
		"CREATE TABLE app.orders (id INT PRIMARY KEY, v INT) ENGINE=InnoDB",
		"CREATE TABLE app.items (id INT PRIMARY KEY) ENGINE=InnoDB",
		"CREATE TABLE app._strand_checkpoint_x (id INT PRIMARY KEY) ENGINE=InnoDB",
		"INSERT INTO app.orders VALUES (1, 1), (2, 2)",
		"INSERT INTO app.items VALUES (1)",
		"CREATE USER 'app'@'%' IDENTIFIED BY 'secret'",
		"GRANT SELECT, INSERT, UPDATE, DELETE, DROP ON app.* TO 'app'@'%'",
	} {
		mustExec(t, db, q)
	}
	appDB, err := sql.Open("mysql", "app:secret@tcp("+testutil.LegacyMySQLAddr(db)+")/app")
	if err != nil {
		t.Fatal(err)
	}
	defer appDB.Close()

	tgt := promote.NewMySQLTargetDriver(db)
	if err := tgt.HoldReadOnly(ctx); err != nil {
		t.Fatal(err)
	}
	base, err := tgt.WriteBaseline(ctx)
	if err != nil || base.Unavailable != "" || base.Instance == "" {
		t.Fatalf("baseline: %+v %v", base, err)
	}
	if _, ok := base.Tables["app.orders"]; !ok {
		t.Fatalf("baseline has no counter for app.orders: %v", base.Tables)
	}
	if _, ok := base.Tables["app._strand_checkpoint_x"]; ok {
		t.Fatal("baseline counts Strand's own table")
	}

	// No application write (Strand's own tables do not count).
	if err := tgt.OpenWrites(ctx); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, "INSERT INTO app._strand_checkpoint_x VALUES (1)")
	mustExec(t, appDB, "SELECT * FROM app.orders")
	if err := tgt.HoldReadOnly(ctx); err != nil {
		t.Fatal(err)
	}
	if r, err := tgt.WritesSince(ctx, base); err != nil || !r.Clean() {
		t.Fatalf("no application write: %+v %v", r, err)
	}

	// Application writes: an UPDATE and a TRUNCATE (no row counted).
	if err := tgt.OpenWrites(ctx); err != nil {
		t.Fatal(err)
	}
	mustExec(t, appDB, "UPDATE app.orders SET v = v + 1 WHERE id = 1")
	mustExec(t, appDB, "TRUNCATE TABLE app.items")
	if err := tgt.HoldReadOnly(ctx); err != nil {
		t.Fatal(err)
	}
	r, err := tgt.WritesSince(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Summary(); !strings.Contains(got, "app.orders (1 row)") || !strings.Contains(got, "app.items") || strings.Contains(got, "_strand") {
		t.Fatalf("writes: %q", got)
	}
	// The application cannot write while held.
	if _, err := appDB.Exec("INSERT INTO app.orders VALUES (9, 9)"); err == nil {
		t.Fatal("application wrote a held target")
	}

	// Baseline storage on the target (the promote DSN names a database).
	dbApp, err := sql.Open("mysql", "root:dev@tcp("+testutil.LegacyMySQLAddr(db)+")/app?parseTime=true")
	if err != nil {
		t.Fatal(err)
	}
	defer dbApp.Close()
	st := promote.NewDBStateStore(dbApp)
	if b, err := st.LoadWriteBaseline(ctx, "p1"); err != nil || b != nil {
		t.Fatalf("load before save: %+v %v", b, err)
	}
	base.Triggers = []string{"app.trg"}
	if err := st.SaveWriteBaseline(ctx, "p1", base); err != nil {
		t.Fatal(err)
	}
	if b, err := st.LoadWriteBaseline(ctx, "p1"); err != nil || b == nil || b.Tables["app.orders"] != base.Tables["app.orders"] || b.Triggers[0] != "app.trg" {
		t.Fatalf("load after save: %+v %v", b, err)
	}
	if err := st.DeleteWriteBaseline(ctx, "p1"); err != nil {
		t.Fatal(err)
	}

	// Cutover objects undone.
	mustExec(t, db, "CREATE TRIGGER app.trg_orders_bi BEFORE INSERT ON app.orders FOR EACH ROW SET NEW.v = NEW.v + 100")
	mustExec(t, db, "CREATE EVENT app.ev_tick ON SCHEDULE EVERY 1 HOUR ENABLE DO DELETE FROM app.items WHERE id < 0")
	if err := tgt.UndoCutoverObjects(ctx, []string{"app.trg_orders_bi"}, []string{"app.ev_tick", "app.ev_gone"}); err != nil {
		t.Fatal(err)
	}
	var n int
	_ = db.QueryRow("SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = 'app' AND TRIGGER_NAME = 'trg_orders_bi'").Scan(&n)
	var status string
	_ = db.QueryRow("SELECT STATUS FROM information_schema.EVENTS WHERE EVENT_SCHEMA = 'app' AND EVENT_NAME = 'ev_tick'").Scan(&status)
	if n != 0 || status != "DISABLED" {
		t.Fatalf("after undo: trigger count %d, event %s", n, status)
	}

	// Source fence lifted (same server playing the source).
	src := promote.NewMySQLSourceDriver(db)
	if err := src.Fence(ctx); err != nil {
		t.Fatal(err)
	}
	if err := src.Unfence(ctx); err != nil {
		t.Fatal(err)
	}
	var ro, sro int
	_ = db.QueryRow("SELECT @@GLOBAL.read_only, @@GLOBAL.super_read_only").Scan(&ro, &sro)
	if ro != 0 || sro != 0 {
		t.Fatalf("after unfence: read_only=%d super_read_only=%d", ro, sro)
	}
	if _, err := appDB.Exec("INSERT INTO app.orders VALUES (10, 10)"); err != nil {
		t.Fatalf("application cannot write after unfence: %v", err)
	}
}

// performance_schema off: the counters cannot prove anything, so the baseline says why.
func TestMySQLRollbackBaselineWithoutPerformanceSchema(t *testing.T) {
	db := testutil.LegacyMySQL(t, "mysql:8.4", "--performance-schema=OFF")
	b, err := promote.NewMySQLTargetDriver(db).WriteBaseline(context.Background())
	if err != nil || !strings.Contains(b.Unavailable, "performance_schema is OFF") {
		t.Fatalf("baseline without performance_schema: %+v %v", b, err)
	}
}
