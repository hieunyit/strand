package promote_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"strand/internal/promote"
	"strand/internal/testutil"
)

// A pipeline registered on the target but without a checkpoint yet (snapshot still copying, or nothing
// applied) loads an empty applied set, so step 3 took the GTID branch. On a source with gtid_mode=OFF,
// gtid_executed is '' and "nothing missing from nothing" passed at once: promote opened writes on a target
// that lacked data. Step 3 now refuses a source without GTIDs in that branch, for MySQL and PG targets.
func TestApplyRemainingRefusesSourceWithoutGTIDs(t *testing.T) {
	db := testutil.LegacyMySQL(t, "mysql:8.4")
	ctx := context.Background()
	var mode string
	if err := db.QueryRow("SELECT @@GLOBAL.gtid_mode").Scan(&mode); err != nil || mode != "OFF" {
		t.Fatalf("gtid_mode = %q, %v; this test needs OFF", mode, err)
	}
	for _, q := range []string{
		"CREATE DATABASE tgt",
		"CREATE TABLE tgt._strand_pipeline (pipeline_id VARCHAR(64) PRIMARY KEY, epoch BIGINT NOT NULL)",
		"CREATE TABLE tgt._strand_checkpoint (pipeline_id VARCHAR(64) PRIMARY KEY, applied LONGTEXT NOT NULL)",
		"CREATE TABLE tgt._strand_worker_delta (pipeline_id VARCHAR(64), epoch BIGINT, applied LONGTEXT)",
		"INSERT INTO tgt._strand_pipeline VALUES ('p', 1)",
		"CREATE DATABASE app", "CREATE TABLE app.t (id INT PRIMARY KEY)", "INSERT INTO app.t VALUES (1)",
	} {
		mustExec(t, db, q)
	}
	tgtDB, err := sql.Open("mysql", "root:dev@tcp("+testutil.LegacyMySQLAddr(db)+")/tgt")
	if err != nil {
		t.Fatal(err)
	}
	defer tgtDB.Close()
	d := promote.NewMySQLTargetDriver(tgtDB).WithCatchUpCheck(db, "p", 2*time.Second, nil)
	if err := d.ApplyRemaining(ctx); err == nil || !strings.Contains(err.Error(), "gtid_mode") {
		t.Fatalf("MySQL target: ApplyRemaining on a GTID-less source with no checkpoint = %v, want a refusal", err)
	}
}
