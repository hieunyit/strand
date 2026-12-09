package pipeline

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"strand/internal/model"
)

// A FLUSH TABLES WITH READ LOCK that times out behind a long SELECT must not
// keep the global read lock on the source: the driver only closes the socket,
// so auto-seed has to KILL the statement on the server. (Writes to the table
// the long SELECT reads still wait for its flush; that is MySQL behaviour.)
func TestAutoSeedFlushLockTimeoutReleasesSourceWrites(t *testing.T) {
	db, _ := startTestDB(t, "mysql")
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "CREATE TABLE app.t (id INT PRIMARY KEY); INSERT INTO app.t VALUES (1); CREATE TABLE app.other (id INT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	// Long query holding app.t open: FTWRL takes the global read lock, then
	// waits for the table flush.
	long, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer closeAutoSeedConn(long)
	longDone := make(chan struct{})
	go func() {
		defer close(longDone)
		rows, err := long.QueryContext(ctx, "SELECT SLEEP(30) FROM app.t")
		if err == nil {
			for rows.Next() {
			}
			rows.Close()
		}
	}()
	time.Sleep(time.Second)

	p := &Pipeline{src: db, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	conn, _, err := p.openFlushLockSnapshot(ctx, []model.TableID{{Schema: "app", Table: "t"}})
	if err == nil {
		closeAutoSeedConn(conn)
		t.Fatal("FLUSH TABLES WITH READ LOCK succeeded behind a running SELECT")
	}

	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := db.ExecContext(writeCtx, "INSERT INTO app.other VALUES (1)"); err != nil {
		t.Fatalf("source write still blocked after the lock attempt gave up: %v", err)
	}
	select {
	case <-longDone:
		t.Fatal("long SELECT ended before the write check; the test did not exercise the lock")
	default:
	}
}
