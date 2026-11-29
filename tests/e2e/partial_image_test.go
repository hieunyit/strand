package e2e

import (
	"context"
	"strings"
	"testing"
	"time"
)

// A session that writes with binlog_row_image=NOBLOB omits unchanged BLOB columns from the
// after image. The pipeline used to apply such an UPDATE with the BLOB as NULL, overwriting
// the target (review P1). It must stop instead and leave the target and checkpoint alone.
func TestPartialImage_E2E_KeyedUpdateFailsClosed(t *testing.T) {
	src, dst := newPair(t)
	for _, db := range []*mysqlNode{src, dst} {
		db.exec(t, "CREATE TABLE app.docs (id INT PRIMARY KEY, price INT, body BLOB)",
			"INSERT INTO app.docs VALUES (1, 1, X'FF')")
	}
	start := strings.ReplaceAll(src.gtidExecuted(t), "\n", "")
	cfg := strandCfg{Name: "partial-image-keyed", SourceDSN: src.RootDSN, TargetDSN: dst.RootDSN + "strand",
		Include: []string{"app.docs"}, Dir: testDir(t), Bootstrap: "start_at", CommitOrder: "strict"}
	p := startStrand(t, cfg.write(t), "--start-at", start)
	waitSynced(t, &cfg, p, time.Minute)

	conn, err := src.DB.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(t.Context(), "SET SESSION binlog_row_image='NOBLOB'"); err != nil {
		t.Fatal(err)
	}
	defer conn.ExecContext(context.Background(), "SET SESSION binlog_row_image='FULL'")
	if _, err := conn.ExecContext(t.Context(), "UPDATE app.docs SET price=2 WHERE id=1"); err != nil {
		t.Fatal(err)
	}

	select {
	case <-p.done:
	case <-time.After(30 * time.Second):
		p.kill9()
		var body []byte
		_ = dst.DB.QueryRow("SELECT body FROM app.docs WHERE id=1").Scan(&body)
		t.Fatalf("pipeline kept running on a partial row image (target body now %x)\n%s", body, p.tail())
	}
	if p.exitCode() != 3 || !strings.Contains(p.output.String(), "has a partial row image") {
		t.Fatalf("exit %d, want partial row image error\n%s", p.exitCode(), p.tail())
	}
	var price int
	var body []byte
	if err := dst.DB.QueryRow("SELECT price, body FROM app.docs WHERE id=1").Scan(&price, &body); err != nil {
		t.Fatal(err)
	}
	if price != 1 || len(body) != 1 || body[0] != 0xFF {
		t.Fatalf("target changed by a rejected image: price=%d body=%x", price, body)
	}
}
