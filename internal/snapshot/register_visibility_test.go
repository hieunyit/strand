package snapshot_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"strand/internal/checkpoint"
	"strand/internal/model"
	"strand/internal/snapshot"
)

// Review P1: the router drops events of a table whose ranges are not registered yet,
// trusting that the bounds and chunks read afterwards see them. The binlog dump thread
// sends a transaction before its InnoDB commit, so the router may already have dropped
// a transaction that the bounds read does not see: a new row above MAX(id) then fell in
// the "done" tail and was lost. Register must wait until every GTID the router handled
// is executed before reading the bounds.
func TestRegisterWaitsForTransactionsTheRouterAlreadyHandled(t *testing.T) {
	srcDSN, dstDSN := getMySQLDSNs(t)
	srcDB, err := sql.Open("mysql", srcDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer srcDB.Close()
	dstDB, err := sql.Open("mysql", dstDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer dstDB.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	table := model.TableID{Table: "register_visibility"}
	ddl := fmt.Sprintf("DROP TABLE IF EXISTS %[1]s; CREATE TABLE %[1]s (id INT PRIMARY KEY, v INT NOT NULL) ENGINE=InnoDB", table.String())
	for _, db := range []*sql.DB{srcDB, dstDB} {
		for _, q := range strings.Split(ddl, "; ") {
			if _, err := db.ExecContext(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
	}
	var rows []string
	for i := 1; i <= 100; i++ {
		rows = append(rows, fmt.Sprintf("(%d, %d)", i, i))
	}
	if _, err := srcDB.ExecContext(ctx, "INSERT INTO "+table.String()+" VALUES "+strings.Join(rows, ",")); err != nil {
		t.Fatal(err)
	}

	// A transaction with a known GTID that has inserted id 101 but not committed yet:
	// to the pipeline it is a transaction the router has already handled (and dropped).
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	uuid := fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
	gtid := uuid + ":1"
	conn, err := srcDB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, q := range []string{"SET SESSION gtid_next='" + gtid + "'", "BEGIN", "INSERT INTO " + table.String() + " VALUES (101, 101)"} {
		if _, err := conn.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	committed := make(chan error, 1)
	go func() {
		time.Sleep(2 * time.Second)
		_, err := conn.ExecContext(ctx, "COMMIT")
		if err == nil {
			_, err = conn.ExecContext(ctx, "SET SESSION gtid_next='AUTOMATIC'")
		}
		committed <- err
	}()

	s := snapshot.NewMySQLSnapshotter(snapshot.ChunkOptions{Timeout: 5 * time.Second, MinChunkRows: 1, DefaultChunkRows: 50})
	s.SeenGTIDs = func() string { return gtid }
	// No stream in this test: the router already dropped the only change.
	noStream := func(context.Context, checkpoint.AppliedSet) error { return nil }
	if err := s.SnapshotAdd(ctx, srcDB, dstDB, table, "id", []string{"id", "v"}, noStream); err != nil {
		t.Fatal(err)
	}
	if err := <-committed; err != nil {
		t.Fatal(err)
	}
	var n int
	if err := dstDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table.String()+" WHERE id = 101").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatal("row 101, written by a transaction the router had already handled, is missing on the target")
	}
}
